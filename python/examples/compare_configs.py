# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Compare two configurations of a task on one dataset version, then exit with the CI status.

    SPURDB_WRITE_URL=http://localhost:4318 SPURDB_READ_URL=http://localhost:8080 python compare_configs.py

The task and the judge are stand-ins: replace `answer` and `complete` with calls to your own agent and model.
"""

import asyncio
import operator
import os
import re
import sys
import uuid

import httpx

from spurdb_evals import Score, SpurDBClient, evaluator, run_experiment, setup_tracing

WRITE = os.environ.get("SPURDB_WRITE_URL", "http://localhost:4318")
READ = os.environ.get("SPURDB_READ_URL", "http://localhost:8080")
# A fresh dataset id per run, so the example can run again against the same server.
DATASET = f"arithmetic-{uuid.uuid4().hex[:8]}"

ITEMS = [
    {"item_id": "q1", "input": {"question": "2+2"}, "expected_output": "4"},
    {"item_id": "q2", "input": {"question": "3*3"}, "expected_output": "9"},
    {"item_id": "q3", "input": {"question": "10/0"}, "expected_output": None},
]


def publish_dataset() -> int:
    """The SDK reads datasets; creating one is a few plain API calls."""
    with httpx.Client(base_url=WRITE) as http:
        http.post("/api/v1/datasets", json={"dataset_id": DATASET, "name": DATASET}).raise_for_status()
        http.post(f"/api/v1/datasets/{DATASET}/items", json={"items": ITEMS}).raise_for_status()
        reply = http.post(f"/api/v1/datasets/{DATASET}/versions")
        reply.raise_for_status()
        return reply.json()["version"]


OPS = {"+": operator.add, "*": operator.mul, "/": operator.truediv}


def answer(question: str, precise: bool) -> str:
    """Stand-in for an agent. Raises on 10/0, which records a FAILED result."""
    a, op, b = re.fullmatch(r"(\d+)([+*/])(\d+)", question).groups()
    value = OPS[op](int(a), int(b))
    return str(round(value)) if precise else str(int(value) + (1 if value > 5 else 0))


def baseline(input, ctx):
    """A sync task: the runner calls it on a worker thread, so blocking clients are fine."""
    return answer(input["question"], precise=False)


async def candidate(input, ctx):
    """An async task: it runs on the event loop, so await your client instead of blocking."""
    await asyncio.sleep(0)
    return answer(input["question"], precise=True)


@evaluator(name="exact_match", version="1")
def exact_match(input, output, expected_output, metadata, ctx):
    return Score("correct", output == expected_output)


async def complete(prompt: str) -> str:
    """Stand-in for a model call, e.g. `await client.messages.create(...)`; returns a 1-5 grade."""
    return "5" if prompt.endswith(": correct") else "2"


@evaluator(name="llm_judge", version="1")
async def llm_judge(input, output, expected_output, metadata, ctx):
    verdict = "correct" if output == expected_output else "incorrect"
    grade = int(await complete(f"Grade the answer {output!r} to {input['question']!r}: {verdict}"))
    return [Score("grade", grade, explanation=f"judge said {grade}/5"), Score("label", verdict)]


async def correct_scores(client: SpurDBClient, summary) -> list[bool]:
    # Reads lag writes by a catalog refresh; wait until every succeeded result shows its score.
    for _ in range(60):
        found = [s["boolean_value"] async for r in client.iter_results(summary.run_id)
                 async for s in client.iter_scores(subject_id=r["result_id"], name="correct")]
        if len(found) >= summary.succeeded:
            return found
        await asyncio.sleep(0.5)
    return found


async def main() -> int:
    version = publish_dataset()
    # Spans go to SpurDB's OTLP endpoint; any OTLP exporter works.
    provider = setup_tracing(WRITE)
    code = 0
    async with SpurDBClient(WRITE, READ) as client:
        for name, task, model in (("baseline", baseline, "small"), ("candidate", candidate, "large")):
            summary = await run_experiment(
                client, dataset_id=DATASET, dataset_version=version, name=name, task=task,
                evaluators=[exact_match, llm_judge], configuration={"model": model}, tracer_provider=provider,
            )
            correct = await correct_scores(client, summary)
            print(f"{name}: {summary.status} succeeded={summary.succeeded} failed={summary.failed} "
                  f"correct={sum(correct)}/{len(correct)} run_id={summary.run_id} exit_code={summary.exit_code()}")
            code |= summary.exit_code()
    provider.shutdown()
    print("compare the runs in SQL: SELECT * FROM experiment_run_counts")
    return code


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
