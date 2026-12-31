# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Cancel a run, and resume a run whose process died.

    SPURDB_WRITE_URL=http://localhost:4318 SPURDB_READ_URL=http://localhost:8080 python resume_and_cancel.py

Resume is for a run that was never finalized (the process crashed or was killed); a cancelled run is final.
"""

import asyncio
import os
import signal
import subprocess
import sys
import uuid

import httpx

from spurdb_evals import NotFound, Score, SpurDBClient, evaluator, run_experiment, setup_tracing, start_experiment

WRITE = os.environ.get("SPURDB_WRITE_URL", "http://localhost:4318")
READ = os.environ.get("SPURDB_READ_URL", "http://localhost:8080")
CONFIG = {"model": "slow"}
# A fresh dataset id per run, so the example can run again against the same server.
DATASET = f"slow-{uuid.uuid4().hex[:8]}"
calls = 0
tracer = None
CHILD = False


async def slow_task(input, ctx):
    global calls
    calls += 1
    await asyncio.sleep(0.3)
    if CHILD:
        print("done", input["n"], flush=True)
    return input["n"] * 2


@evaluator(name="exact_match", version="1")
def exact_match(input, output, expected_output, metadata, ctx):
    return Score("correct", output == expected_output)


@evaluator(name="even", version="1")
def even(input, output, expected_output, metadata, ctx):
    return Score("even", output % 2 == 0)


def publish_dataset() -> int:
    items = [{"item_id": f"n{n}", "input": {"n": n}, "expected_output": n * 2} for n in range(12)]
    with httpx.Client(base_url=WRITE) as http:
        http.post("/api/v1/datasets", json={"dataset_id": DATASET, "name": DATASET}).raise_for_status()
        http.post(f"/api/v1/datasets/{DATASET}/items", json={"items": items}).raise_for_status()
        reply = http.post(f"/api/v1/datasets/{DATASET}/versions")
        reply.raise_for_status()
        return reply.json()["version"]


def experiment(version: int, name: str, **kw):
    global tracer
    tracer = tracer or setup_tracing(WRITE)
    return dict(dataset_id=DATASET, dataset_version=version, name=name, task=slow_task, configuration=CONFIG,
                concurrency=2, publish_interval=0.1, tracer_provider=tracer, **kw)


async def cancel_demo(client: SpurDBClient, version: int) -> None:
    handle = start_experiment(client, **experiment(version, "cancelled", evaluators=[exact_match]))
    while calls < 4:
        await asyncio.sleep(0.05)
    await asyncio.sleep(0.5)  # time to publish what finished
    # Stops scheduling, publishes what finished, and finalizes the run CANCELLED; acknowledged results stay.
    handle.cancel()
    summary = await handle.wait()
    print(f"cancel: {summary.status} succeeded={summary.succeeded} exit_code={summary.exit_code()}")


async def child(version: int) -> None:
    """Runs until the parent kills it, like a CI job that dies midway."""
    async with SpurDBClient(WRITE, READ) as client:
        await run_experiment(client, **experiment(version, "resumed", evaluators=[exact_match],
                                                  on_run_created=lambda rid: print(rid, flush=True)))


async def read_run(client: SpurDBClient, run_id: str) -> dict:
    # Reads lag writes by a catalog refresh (1s by default), so a run just created can be not found yet.
    while True:
        try:
            return await client.get_run(run_id)
        except NotFound:
            await asyncio.sleep(0.2)


async def resume_demo(client: SpurDBClient, version: int) -> None:
    global calls
    calls = 0
    proc = subprocess.Popen([sys.executable, __file__, "--child", str(version), DATASET], stdout=subprocess.PIPE,
                            text=True)
    run_id = proc.stdout.readline().strip()
    for _ in range(4):
        proc.stdout.readline()
    await asyncio.sleep(1.0)  # time to publish what finished
    proc.send_signal(signal.SIGKILL)
    proc.wait()
    print(f"killed the process with run {run_id} still {(await read_run(client, run_id))['status']}")

    # Same run_id and configuration. Succeeded items keep their results; only the new evaluator runs on them.
    summary = await run_experiment(client, run_id=run_id, resume=True,
                                   **experiment(version, "resumed", evaluators=[exact_match, even]))
    print(f"resume: {summary.status} succeeded={summary.succeeded} task_calls_this_session={calls} "
          f"exit_code={summary.exit_code()}")


async def main() -> int:
    version = publish_dataset()
    async with SpurDBClient(WRITE, READ) as client:
        await cancel_demo(client, version)
        await resume_demo(client, version)
    return 0


if __name__ == "__main__":
    if sys.argv[1:2] == ["--child"]:
        DATASET, CHILD = sys.argv[3], True
        asyncio.run(child(int(sys.argv[2])))
    else:
        sys.exit(asyncio.run(main()))
