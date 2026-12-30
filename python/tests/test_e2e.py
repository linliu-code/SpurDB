# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import asyncio

import httpx
import pytest
import spurdb_server

from spurdb_evals import Score, SpurDBClient, evaluator, run_experiment, setup_tracing
from spurdb_evals.ids import result_id

pytestmark = pytest.mark.e2e

ITEMS = [{"item_id": f"i{n}", "input": {"q": n}, "expected_output": n * 2} for n in range(5)]


@pytest.fixture
def db():
    server = spurdb_server.start()
    yield server
    spurdb_server.stop(server)


def ok(response: httpx.Response) -> dict:
    assert response.is_success, f"{response.request.method} {response.request.url}: {response.status_code} {response.text}"
    return response.json()


async def eventually(get, timeout: float = 30.0):
    # Reads lag writes by a catalog refresh and the span exporter batches.
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        response = await get()
        if response.status_code == 200:
            return response.json()
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"{response.request.url}: {response.status_code} {response.text}")
        await asyncio.sleep(0.25)


def walk(nodes, parent=None):
    for n in nodes:
        yield n, parent
        yield from walk(n.get("children") or [], n)


async def test_a_run_reads_back_with_results_scores_spans_and_matching_counts(db):
    async with httpx.AsyncClient(timeout=10.0) as http:
        await check_run(db, http)


async def check_run(db, http):
    ok(await http.post(f"{db.writer}/api/v1/datasets", json={"dataset_id": "qa", "name": "golden"}))
    ok(await http.post(f"{db.writer}/api/v1/datasets/qa/items", json={"items": ITEMS}))
    version = ok(await http.post(f"{db.writer}/api/v1/datasets/qa/versions"))["version"]

    provider = setup_tracing(db.writer)
    app = provider.get_tracer("app")

    def task(input, ctx):
        # Existing instrumentation in a sync task, which the runner calls on a worker thread.
        with app.start_as_current_span("llm.call"):
            if input["q"] == 3:
                raise RuntimeError("model refused")
            return input["q"] * 2

    @evaluator(name="exact", version="1")
    def exact(input, output, expected_output, metadata, ctx):
        return Score("correct", output == expected_output)

    @evaluator(name="judge", version="1")
    async def judge(input, output, expected_output, metadata, ctx):
        if ctx.item_id == "i1":
            raise KeyError("judge down")
        return [{"name": "quality", "value": 0.5 + input["q"] / 10}, {"name": "label", "value": "ok"}]

    async with SpurDBClient(db.writer, db.dashboard) as client:
        summary = await run_experiment(
            client, dataset_id="qa", dataset_version=version, name="e2e", task=task, evaluators=[exact, judge],
            configuration={"model": "m1"}, concurrency=2, publish_interval=0.05, tracer_provider=provider,
        )
        assert (summary.status, summary.counts_verified, summary.trace_flush_ok) == ("COMPLETED", True, True), (
            summary, db.logs())
        assert (summary.members, summary.succeeded, summary.failed, summary.skipped, summary.missing) == (5, 4, 1, 0, 0)
        assert (summary.evaluator_failures, summary.publication_failures) == (1, 0)

        server_run = await client.get_run(summary.run_id)
        counts = server_run["counts"]
        assert server_run["status"] == summary.status
        assert {k: counts[k] for k in ("members", "succeeded", "failed", "skipped", "missing")} == {
            "members": summary.members, "succeeded": summary.succeeded, "failed": summary.failed,
            "skipped": summary.skipped, "missing": summary.missing}
        assert server_run["configuration"] == {"model": "m1"}
        assert [f["item_id"] for f in server_run["metadata"]["evaluator_failures"]] == ["i1"]

        results = {r["item_id"]: r async for r in client.iter_results(summary.run_id)}
        assert {i: r["status"] for i, r in results.items()} == {
            "i0": "SUCCEEDED", "i1": "SUCCEEDED", "i2": "SUCCEEDED", "i3": "FAILED", "i4": "SUCCEEDED"}
        assert results["i2"]["actual_output"] == 4
        assert results["i3"]["error"]["type"] == "RuntimeError"
        for item_id, r in results.items():
            assert r["result_id"] == result_id(summary.run_id, item_id, 1)

        rid = {i: r["result_id"] for i, r in results.items()}
        scores = [s for i in sorted(rid) async for s in client.iter_scores(subject_id=rid[i])]
        by_item = {}
        for s in scores:
            by_item.setdefault(s["subject_id"], set()).add((s["evaluator_name"], s["name"]))
        everything = {("exact", "correct"), ("judge", "quality"), ("judge", "label")}
        assert by_item == {rid["i0"]: everything, rid["i1"]: {("exact", "correct")}, rid["i2"]: everything,
                           rid["i4"]: everything}

    # The task span carries the dataset attributes and the app's own span nests under it.
    r = results["i2"]
    span = await eventually(lambda: http.get(f"{db.dashboard}/api/spans/{r['trace_id']}/{r['span_id']}"))
    meta = span["metadata"]
    assert {k: meta.get(f"dataset.{k}") for k in ("id", "version_id", "item.id", "run_id", "result_id", "attempt")} == {
        "id": "qa", "version_id": str(version), "item.id": "i2", "run_id": summary.run_id,
        "result_id": r["result_id"], "attempt": "1"}
    tree = await eventually(lambda: http.get(f"{db.dashboard}/api/traces/{r['trace_id']}"))
    names = {(n["name"], p and p["name"]) for n, p in walk(tree["spans"])}
    assert names == {("experiment.task", None), ("llm.call", "experiment.task")}

    # Each evaluator call is its own trace, apart from the task's.
    judged = next(s for s in scores if s["subject_id"] == r["result_id"] and s["evaluator_name"] == "judge")
    assert judged["trace_id"] != r["trace_id"]
    judge_tree = await eventually(lambda: http.get(f"{db.dashboard}/api/traces/{judged['trace_id']}"))
    assert [n["name"] for n, _ in walk(judge_tree["spans"])] == ["experiment.evaluator"]
    provider.shutdown()


async def test_resume_sees_results_acknowledged_after_the_last_read_refresh():
    db = spurdb_server.start(read_refresh_ms=3000)
    try:
        async with httpx.AsyncClient() as http, SpurDBClient(db.writer, db.dashboard) as client:
            ok(await http.post(f"{db.writer}/api/v1/datasets", json={"dataset_id": "lag", "name": "lag"}))
            ok(await http.post(f"{db.writer}/api/v1/datasets/lag/items", json={"items": ITEMS}))
            version = ok(await http.post(f"{db.writer}/api/v1/datasets/lag/versions"))["version"]
            now = "2026-12-30T10:00:00.000001Z"
            await client.create_run({"run_id": "lag-run", "dataset_id": "lag", "dataset_version": version,
                                     "status": "RUNNING", "name": "lag", "started_at": now})
            # Polled every 0.25s, so a read refresh happened just now and the next is ~3s away.
            await eventually(lambda: http.get(f"{db.dashboard}/api/v1/experiments/runs/lag-run"))
            items = [i async for i in client.iter_version_items("lag", version)]
            await client.write_results("lag-run", [
                {"item_id": i["item_id"], "attempt": 1, "item_revision": i["item_revision"],
                 "item_revision_id": i["item_revision_id"], "status": "SUCCEEDED", "actual_output": 0,
                 "started_at": now, "finished_at": now}
                for i in items[:3]
            ])
            calls = []
            summary = await run_experiment(client, dataset_id="lag", dataset_version=version, name="lag",
                                           task=lambda input, ctx: calls.append(ctx.item_id) or 0,
                                           run_id="lag-run", resume=True)
    finally:
        spurdb_server.stop(db)
    assert sorted(calls) == sorted(i["item_id"] for i in items[3:])
    assert (summary.status, summary.publication_failures, summary.succeeded) == ("COMPLETED", 0, 5)
