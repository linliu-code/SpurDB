<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# spurdb-evals

Runs your task and evaluators over one published version of a SpurDB dataset. It records each example's result and
scores through the SpurDB APIs, and links them to OpenTelemetry traces. Publication is retry-safe: a retried request
never creates a second run, result or score.

## Install

Python 3.10 or newer. Install from this repository, with the `otlp` extra for trace export:

```
pip install "spurdb-evals[otlp] @ git+https://github.com/onehouseinc/SpurDB#subdirectory=python"
```

The package needs a SpurDB server with the dataset, score and experiment APIs. The examples below assume
`spurdb start-server` on its default ports: writes on `http://localhost:4318`, reads on `http://localhost:8080`.

## Configure the client

```python
from spurdb_evals import SpurDBClient

client = SpurDBClient(
    "http://localhost:4318",            # writer: runs, results, scores
    "http://localhost:8080",            # reads: dataset items, runs, results, scores
    headers={"X-Team": "search"},       # optional, sent on every request
    timeout=30.0,                       # seconds per request
    max_retries=4,                      # writes retry 503 and network errors; reads also any 5xx
)
```

SpurDB has no authentication, so the client sends no credentials. Put an authenticating proxy in front of the server
and pass its headers if you need one.

## Run an experiment

```python
import asyncio
from spurdb_evals import Score, SpurDBClient, evaluator, run_experiment, setup_tracing

def task(input, ctx):                     # sync: runs on a worker thread
    return my_agent(input["question"])

@evaluator(name="exact_match", version="1")
def exact_match(input, output, expected_output, metadata, ctx):
    return Score("correct", output == expected_output)

async def main():
    provider = setup_tracing("http://localhost:4318")
    async with SpurDBClient("http://localhost:4318", "http://localhost:8080") as client:
        summary = await run_experiment(
            client, dataset_id="qa", dataset_version=3, name="baseline", task=task,
            evaluators=[exact_match], configuration={"model": "small"}, tracer_provider=provider,
            concurrency=8, task_timeout=60, evaluator_timeout=30,
        )
    provider.shutdown()
    print(summary)

asyncio.run(main())
```

`run_experiment_sync(client, ...)` takes the same arguments and runs its own event loop.

**Tasks** take `(input, ctx)` and return any JSON value. `ctx` carries the run, dataset, item and attempt ids. A task
never sees `expected_output`. A sync task runs on a worker thread. An async task runs on the event loop, so it must
await its I/O rather than block. A task that raises, or exceeds `task_timeout`, records a FAILED result, and the
other examples keep running.

**Evaluators** take `(input, output, expected_output, metadata, ctx)`, run only on SUCCEEDED results, and return a
`Score`, a dict with `name` and `value`, a list of either, or `None`. A value is numeric, boolean or categorical
(a string). `value_type`, if set, must match the type inferred from the value, or the score is invalid. Name and version identify an
evaluator. Bump the version when you change it, so a resume scores again instead of keeping the old scores. An
evaluator that raises, times out or returns an invalid score is an evaluator failure. It writes no score, leaves the
result SUCCEEDED, and is listed in the run's `metadata.evaluator_failures`.

An LLM judge is just an async evaluator:

```python
@evaluator(name="llm_judge", version="1")
async def llm_judge(input, output, expected_output, metadata, ctx):
    grade = await ask_model(f"Grade 1-5: {input['question']!r} answered {output!r}")
    return Score("grade", int(grade), explanation=f"judge said {grade}/5")
```

## Traces

`setup_tracing(endpoint)` returns an OpenTelemetry `TracerProvider` that exports to SpurDB's OTLP endpoint
(`/v1/traces`); any provider you configure yourself works too. Each task attempt gets its own root span,
`experiment.task`, and each evaluator call its own trace, so judge spans never mix into the task's trace. Both carry
`trace.observation.metadata.dataset.{id, version_id, item.id, item.revision_id, run_id, result_id, attempt}`, which
SpurDB stores in the span's `metadata` column. Spans your task creates with existing instrumentation nest under
`experiment.task`, on sync worker threads too, and concurrent examples never share a trace. Results and scores carry
their `trace_id`.

## Compare configurations

Run the same dataset version once per configuration, each with its own `name` and `configuration`, then compare the
runs in SQL (`experiment_runs`, `experiment_results`, `experiment_run_counts`) or over the read API.
[`examples/compare_configs.py`](examples/compare_configs.py) does this end to end with a sync and an async task and a
deterministic and an LLM-style evaluator.

## Resume

A run whose process died stays RUNNING. Resume it with the same `run_id`, dataset version and `configuration`:

```python
summary = await run_experiment(client, run_id=run_id, resume=True, dataset_id="qa", dataset_version=3,
                               name="baseline", task=task, evaluators=[exact_match, new_evaluator],
                               configuration={"model": "small"})
```

Reads lag writes by a catalog refresh, so resume first writes a run revision and waits (up to `verify_timeout`)
until reads show it; results acknowledged before the crash are then visible. Items with a SUCCEEDED result are not
run again; an evaluator that has no scores on such a result runs on its
recorded output. Items with no result run as attempt 1, and a RUNNING result runs as the next attempt. FAILED and
SKIPPED items are kept unless `retry_failed=True`. Only a PENDING or RUNNING run can be resumed: a COMPLETED or
CANCELLED run is final. [`examples/resume_and_cancel.py`](examples/resume_and_cancel.py) kills a run midway and
resumes it.

## Cancel

```python
handle = start_experiment(client, dataset_id="qa", dataset_version=3, name="baseline", task=task)
...
handle.cancel()                # stop scheduling, publish what finished, finalize CANCELLED
summary = await handle.wait()
```

Cancelling the task that awaits `run_experiment` does the same. With `run_experiment_sync`, the first Ctrl-C
cancels and the second exits at once. In-flight items are dropped. Acknowledged results stay, and publication gets
`cancel_grace` seconds (default 10) to finish.

## Summary and exit status in CI

`run_experiment` returns an `ExperimentSummary` with `run_id`, `status`, `members`, `succeeded`, `failed`, `skipped`,
`missing`, `evaluator_failures`, `publication_failures`, `trace_flush_ok` and `counts_verified`. The counts come from the server when it
confirms them (`counts_verified=True`), otherwise from the runner's own tally. `summary.exit_code()` is a bit set:

| Bit | Meaning |
|---|---|
| 1 | a task failed (only with `exit_code(fail_on_task_failure=True)`) |
| 2 | an evaluator failed |
| 4 | a result or score was not published, or the run did not finalize; resume it |
| 8 | the run was cancelled |

```python
sys.exit(summary.exit_code(fail_on_task_failure=True))
```

## Development

```
cd python
uv run pytest                                          # unit tests; the e2e tests skip
SPURDB_BIN=../target/debug/spurdb uv run pytest        # also the e2e test and the examples
```

The e2e tests need a `spurdb` binary built from this repository
(`cargo build --no-default-features --features duckdb-engine,dashboard,grpc --bin spurdb`); the released wheel does
not have the experiment APIs yet.
