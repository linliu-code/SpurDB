# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import threading
import time

import pytest
from fake_server import FakeServer

from spurdb_evals import Score, evaluator
from spurdb_evals.client import SpurDBClient
from spurdb_evals.ids import result_id, score_id
from spurdb_evals.runner import run_experiment, run_experiment_sync

ITEMS = [{"item_id": f"i{n}", "input": {"q": n}, "expected_output": n * 2} for n in range(5)]


async def _nosleep(_):
    pass


def client_for(server: FakeServer) -> SpurDBClient:
    return SpurDBClient("http://w", "http://r", transport=server.transport(), sleep=_nosleep)


async def run(server, **kw):
    kw.setdefault("dataset_id", "qa")
    kw.setdefault("dataset_version", 3)
    kw.setdefault("name", "exp")
    kw.setdefault("publish_interval", 0.01)
    kw.setdefault("verify_timeout", 1.0)
    async with client_for(server) as c:
        return await run_experiment(c, **kw)


def double(input, ctx):
    return input["q"] * 2


async def adouble(input, ctx):
    await asyncio.sleep(0)
    return input["q"] * 2


@pytest.mark.parametrize("task", [double, adouble], ids=["sync", "async"])
async def test_every_item_gets_a_result_and_the_run_completes(task):
    server = FakeServer(ITEMS)
    seen = []
    summary = await run(server, task=task, on_run_created=seen.append)
    run_id = summary.run_id
    assert seen == [run_id] and len(run_id) == 32
    assert (summary.status, summary.members, summary.succeeded, summary.counts_verified) == ("COMPLETED", 5, 5, True)
    assert summary.exit_code() == 0
    by_item = {r["item_id"]: r for r in server.results.values()}
    assert {i: r["actual_output"] for i, r in by_item.items()} == {f"i{n}": n * 2 for n in range(5)}
    r = by_item["i1"]
    assert r["result_id"] == result_id(run_id, "i1", 1) and "result_id" not in server_result_bodies(server)[0]
    assert (r["attempt"], r["status"], r["item_revision"], r["item_revision_id"]) == (1, "SUCCEEDED", 1, "rev-i1")
    assert r["started_at"].endswith("Z") and r["finished_at"] >= r["started_at"]
    assert server.runs[run_id]["status"] == "COMPLETED"


def server_result_bodies(server):
    return [e for m, p, b in server.requests if m == "POST" and p.endswith("/results") for e in b["results"]]


async def test_run_create_is_one_request_with_status_running_and_finalize_resends_fields():
    server = FakeServer(ITEMS[:1])
    summary = await run(server, task=double, description="d", configuration={"model": "m"}, metadata={"team": "x"})
    creates = [b for m, p, b in server.requests if m == "POST" and p.endswith("/runs")]
    patches = [b for m, p, b in server.requests if m == "PATCH"]
    assert len(creates) == 1 and creates[0]["status"] == "RUNNING" and creates[0]["run_id"] == summary.run_id
    assert creates[0]["configuration"] == {"model": "m"} and "started_at" in creates[0]
    (p,) = patches
    assert (p["status"], p["if_revision"], p["name"], p["description"]) == ("COMPLETED", 1, "exp", "d")
    assert p["metadata"]["team"] == "x" and p["started_at"] == creates[0]["started_at"] and "finished_at" in p


async def test_the_task_never_sees_expected_output_and_gets_its_context():
    server = FakeServer(ITEMS[:2])
    got = []

    def task(input, ctx):
        got.append((input, ctx))
        return 0

    summary = await run(server, task=task)
    (inp, ctx), _ = sorted(got, key=lambda g: g[1].item_id)
    assert inp == {"q": 0}
    assert (ctx.run_id, ctx.dataset_id, ctx.dataset_version, ctx.item_id, ctx.attempt) == (summary.run_id, "qa", 3, "i0", 1)
    assert ctx.result_id == result_id(summary.run_id, "i0", 1) and ctx.item_revision_id == "rev-i0"


async def test_a_failing_task_is_recorded_and_does_not_stop_the_others():
    server = FakeServer(ITEMS)

    def task(input, ctx):
        if input["q"] == 2:
            raise ValueError("boom")
        return 1

    summary = await run(server, task=task)
    (failed,) = [r for r in server.results.values() if r["status"] == "FAILED"]
    assert failed["item_id"] == "i2" and failed["error"]["type"] == "ValueError" and failed["error"]["message"] == "boom"
    assert "Traceback" in failed["error"]["traceback"] and "actual_output" not in failed
    assert (summary.status, summary.succeeded, summary.failed) == ("COMPLETED", 4, 1)
    assert summary.exit_code() == 0 and summary.exit_code(fail_on_task_failure=True) == 1


async def test_output_that_is_not_json_fails_the_item():
    server = FakeServer(ITEMS[:1])
    summary = await run(server, task=lambda i, c: {1, 2})
    (r,) = server.results.values()
    assert (r["status"], r["error"]["type"], summary.failed) == ("FAILED", "OutputNotSerializable", 1)


async def test_concurrency_is_bounded():
    server = FakeServer([{"item_id": f"i{n}"} for n in range(12)])
    active, peak = 0, 0

    async def task(input, ctx):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1

    await run(server, task=task, concurrency=3)
    assert peak == 3


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_task_timeout_fails_the_item(kind):
    server = FakeServer(ITEMS[:2])

    async def aslow(input, ctx):
        if ctx.item_id == "i0":
            await asyncio.sleep(5)
        return 1

    def slow(input, ctx):
        if ctx.item_id == "i0":
            time.sleep(0.5)
        return 1

    started = time.monotonic()
    summary = await run(server, task=aslow if kind == "async" else slow, task_timeout=0.05)
    assert time.monotonic() - started < 0.45
    r = next(r for r in server.results.values() if r["item_id"] == "i0")
    assert (r["status"], r["error"]["type"], summary.succeeded) == ("FAILED", "TimeoutError", 1)


async def test_sync_tasks_run_off_the_event_loop_thread():
    server = FakeServer(ITEMS[:2])
    threads = []
    await run(server, task=lambda i, c: threads.append(threading.get_ident()))
    assert threading.get_ident() not in threads


@evaluator(name="exact", version="1")
def exact(input, output, expected_output, metadata, ctx):
    return Score("correct", output == expected_output, explanation="cmp")


@evaluator(name="multi", version="2")
async def multi(input, output, expected_output, metadata, ctx):
    return [{"name": "len", "value": len(str(output))}, {"name": "kind", "value": "num"}]


async def test_evaluators_write_deterministic_scores_on_the_result():
    server = FakeServer(ITEMS[:2])
    summary = await run(server, task=double, evaluators=[exact, multi])
    assert len(server.scores) == 6
    sid = score_id(summary.run_id, "i1", 1, "exact", "1", "correct")
    s = server.scores[sid]
    assert (s["subject_type"], s["subject_id"], s["source"]) == ("EXPERIMENT_RESULT", result_id(summary.run_id, "i1", 1), "EVALUATOR")
    assert (s["evaluator_name"], s["evaluator_version"], s["value_type"], s["boolean_value"]) == ("exact", "1", "BOOLEAN", True)
    assert s["name"] == "correct" and s["explanation"] == "cmp"
    assert summary.evaluator_failures == 0


async def test_evaluators_skip_failed_results():
    server = FakeServer(ITEMS[:2])

    def task(input, ctx):
        if ctx.item_id == "i0":
            raise RuntimeError("x")
        return 2

    await run(server, task=task, evaluators=[exact])
    assert [s["subject_id"] for s in server.scores.values()] == [next(r["result_id"] for r in server.results.values() if r["item_id"] == "i1")]


@evaluator(name="broken", version="1")
def broken(input, output, expected_output, metadata, ctx):
    if ctx.item_id == "i0":
        raise KeyError("judge down")
    if ctx.item_id == "i1":
        return Score("bad", float("nan"))
    if ctx.item_id == "i2":
        return Score("ok", True)
    return True


async def test_evaluator_failure_writes_no_score_and_keeps_the_result():
    server = FakeServer(ITEMS[:3])
    summary = await run(server, task=double, evaluators=[broken, exact])
    assert all(r["status"] == "SUCCEEDED" for r in server.results.values())
    broken_scores = [s for s in server.scores.values() if s["evaluator_name"] == "broken"]
    assert len(broken_scores) == 1 and len(server.scores) == 4
    assert summary.evaluator_failures == 2 and summary.exit_code() == 2
    failures = server.runs[summary.run_id]["metadata"]["evaluator_failures"]
    assert sorted((f["item_id"], f["evaluator_name"], f["type"]) for f in failures) == [
        ("i0", "broken", "KeyError"),
        ("i1", "broken", "InvalidScore"),
    ]


async def test_a_bare_value_from_an_evaluator_is_not_accepted():
    server = FakeServer(ITEMS[3:4])
    summary = await run(server, task=double, evaluators=[broken])
    assert summary.evaluator_failures == 1 and not server.scores


async def test_evaluator_timeout_is_an_evaluator_failure():
    @evaluator(name="slow", version="1")
    async def slow(input, output, expected_output, metadata, ctx):
        await asyncio.sleep(5)

    server = FakeServer(ITEMS[:1])
    summary = await run(server, task=double, evaluators=[slow], evaluator_timeout=0.05)
    assert summary.evaluator_failures == 1 and summary.status == "COMPLETED"


async def test_publication_retries_do_not_duplicate():
    server = FakeServer(ITEMS)
    server.fail("POST", "/results", 503, times=2)
    server.fail("POST", "/scores", 503, times=1)
    summary = await run(server, task=double, evaluators=[exact])
    assert len(server.results) == 5 and len(server.scores) == 5
    assert (summary.status, summary.publication_failures, summary.exit_code()) == ("COMPLETED", 0, 0)


async def test_results_are_batched():
    server = FakeServer([{"item_id": f"i{n}", "input": {"q": n}} for n in range(7)])
    await run(server, task=double, publish_batch=3, publish_interval=0.3)
    sizes = [len(b["results"]) for m, p, b in server.requests if m == "POST" and p.endswith("/results")]
    assert sum(sizes) == 7 and max(sizes) <= 3 and len(sizes) == 3


async def test_counts_come_from_the_server():
    server = FakeServer(ITEMS)
    summary = await run(server, task=double)
    assert (summary.members, summary.succeeded, summary.missing, summary.counts_verified) == (5, 5, 0, True)


def test_run_experiment_sync():
    server = FakeServer(ITEMS[:2])
    summary = run_experiment_sync(
        client_for(server), dataset_id="qa", dataset_version=3, name="exp", task=double, publish_interval=0.01
    )
    assert summary.status == "COMPLETED" and summary.succeeded == 2


async def test_a_result_id_the_client_did_not_predict_is_a_publication_failure():
    server = FakeServer(ITEMS[:2])
    server.derive = lambda run_id, item_id, attempt: f"other-{item_id}"
    summary = await run(server, task=double)
    assert summary.publication_failures == 2 and summary.exit_code() == 4


async def test_verify_waits_out_lagging_reads():
    server = FakeServer(ITEMS)
    server.stale_run_reads = 2
    summary = await run(server, task=double, verify_timeout=5.0)
    assert (summary.counts_verified, summary.succeeded, summary.missing) == (True, 5, 0)


async def test_verify_gives_up_and_says_so():
    server = FakeServer(ITEMS)
    server.stale_run_reads = 1000
    summary = await run(server, task=double, verify_timeout=0)
    assert summary.counts_verified is False and summary.exit_code() == 0


async def test_a_partial_batch_waits_for_more_rows_instead_of_going_early():
    server = FakeServer([{"item_id": f"i{n}", "input": {"q": n}} for n in range(6)])

    async def task(input, ctx):
        if input["q"] >= 4:
            await asyncio.sleep(0.1)
        return 0

    await run(server, task=task, publish_batch=3, publish_interval=2.0)
    sizes = [len(b["results"]) for m, p, b in server.requests if m == "POST" and p.endswith("/results")]
    assert sizes == [3, 3]


async def test_a_version_published_just_now_is_waited_for_until_reads_show_it():
    server = FakeServer(ITEMS)
    server.unseen_version_reads = 2
    summary = await run(server, task=lambda input, ctx: input["q"] * 2)
    assert (summary.status, summary.succeeded) == ("COMPLETED", 5)
