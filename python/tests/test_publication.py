# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import json

import pytest
from fake_server import FakeServer
from test_runner import ITEMS, double, run

from spurdb_evals import ApiError, Score, evaluator


@evaluator(name="two", version="1")
def two(input, output, expected_output, metadata, ctx):
    return [Score("a", True), Score("b", True)]


def posts(server, suffix):
    return [b for m, p, b in server.requests if m == "POST" and p.endswith(suffix)]


async def test_one_evaluator_call_is_published_in_one_batch_so_resume_reruns_it_whole():
    server = FakeServer(ITEMS[:1])
    # A write's 500 is not retried: the batch it hit is lost.
    server.fail("POST", "/scores", 500, times=1)
    first = await run(server, task=double, evaluators=[two], run_id="r", publish_batch=1)
    assert [[s["name"] for s in b["scores"]] for b in posts(server, "/scores")] == [["a", "b"]]
    assert (first.status, first.publication_failures, len(server.scores)) == ("RUNNING", 2, 0)

    again = await run(server, task=double, evaluators=[two], run_id="r", resume=True, publish_batch=1)
    assert sorted(s["name"] for s in server.scores.values()) == ["a", "b"]
    assert (again.status, again.publication_failures) == ("COMPLETED", 0)


async def test_a_rejected_batch_is_resent_row_by_row_so_one_bad_row_fails_alone():
    server = FakeServer(ITEMS)
    server.seed_run("r")
    server.seed_result("r", "i0", 1, "FAILED")
    server.hide_results = True
    summary = await run(server, task=double, run_id="r", resume=True, publish_batch=100, publish_interval=0.05)
    published = {r["item_id"] for r in server.results.values() if r["status"] == "SUCCEEDED"}
    assert published == {"i1", "i2", "i3", "i4"}
    assert (summary.status, summary.publication_failures) == ("RUNNING", 1)


async def test_a_batch_that_fails_again_row_by_row_fails_every_row():
    server = FakeServer(ITEMS[:2])
    server.fail("POST", "/results", 409, times=3)
    summary = await run(server, task=double, publish_batch=10)
    assert [len(b["results"]) for b in posts(server, "/results")] == [2, 1, 1]
    assert (summary.status, summary.publication_failures, summary.exit_code()) == ("RUNNING", 2, 4)
    assert server.runs[summary.run_id]["status"] == "RUNNING"


async def test_batches_stay_under_the_byte_budget():
    big = "x" * 300_000
    server = FakeServer([{"item_id": f"i{n}", "input": {"q": n}} for n in range(30)])
    summary = await run(server, task=lambda input, ctx: big, publish_batch=100, publish_interval=0.05,
                        publish_max_bytes=1_000_000)
    sizes = [len(json.dumps(b).encode()) for b in posts(server, "/results")]
    assert summary.status == "COMPLETED" and len(server.results) == 30
    assert max(sizes) <= 1_000_000 and len(sizes) >= 10


async def test_a_row_over_the_byte_budget_is_sent_alone():
    server = FakeServer([{"item_id": f"i{n}", "input": {"q": n}} for n in range(3)])
    summary = await run(server, task=lambda input, ctx: "x" * (2_000 if input["q"] == 1 else 10),
                        publish_batch=100, publish_interval=0.3, publish_max_bytes=1_000)
    assert summary.status == "COMPLETED"
    assert any([r["item_id"] for r in b["results"]] == ["i1"] for b in posts(server, "/results"))


async def test_a_worker_error_cancels_the_other_workers_and_raises():
    server = FakeServer(ITEMS)
    server.seed_run("r")
    server.seed_result("r", "i0", 1, "SUCCEEDED", 0)
    # The resumed i0 looks up its scores; every read fails, retries run out, and the worker raises.
    server.fail("GET", "/scores", 500, times=100)

    @evaluator(name="slow", version="1")
    async def slow(input, output, expected_output, metadata, ctx):
        await asyncio.sleep(0.2)
        return Score("s", True)

    async def task(input, ctx):
        await asyncio.sleep(0.2)
        return input["q"]

    with pytest.raises(ApiError):
        await asyncio.wait_for(run(server, task=task, evaluators=[slow], run_id="r", resume=True), 5)
    await asyncio.sleep(0.5)
    others = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    assert others == []
    assert server.runs["r"]["status"] == "RUNNING"


async def test_an_unverified_summary_reports_the_runners_own_tallies():
    server = FakeServer(ITEMS)
    server.stale_run_reads = 1000
    summary = await run(server, task=double, verify_timeout=0)
    assert summary.counts_verified is False
    assert (summary.members, summary.succeeded, summary.failed, summary.missing) == (5, 5, 0, 0)


async def test_an_unserializable_score_is_an_evaluator_failure_and_the_run_completes():
    from datetime import date

    @evaluator(name="dated", version="1")
    def dated(input, output, expected_output, metadata, ctx):
        return Score("s", True, metadata={"at": date(2026, 1, 1)} if ctx.item_id == "i0" else None)

    server = FakeServer(ITEMS)
    summary = await run(server, task=double, evaluators=[dated])
    assert (summary.status, summary.evaluator_failures, summary.publication_failures) == ("COMPLETED", 1, 0)
    assert len(server.scores) == 4


async def test_output_that_cannot_be_encoded_fails_the_item_and_the_run_completes():
    server = FakeServer(ITEMS)
    summary = await run(server, task=lambda input, ctx: "\ud800" if input["q"] == 0 else input["q"])
    assert (summary.status, summary.failed, summary.publication_failures) == ("COMPLETED", 1, 0)
    failed = [r for r in server.results.values() if r["status"] == "FAILED"]
    assert [r["error"]["type"] for r in failed] == ["OutputNotSerializable"]


async def test_an_evaluator_call_over_the_server_batch_limit_is_an_evaluator_failure():
    @evaluator(name="many", version="1")
    def many(input, output, expected_output, metadata, ctx):
        return [Score(f"s{n}", n) for n in range(1001)]

    server = FakeServer(ITEMS[:1])
    summary = await run(server, task=double, evaluators=[many])
    assert (summary.status, summary.evaluator_failures, summary.publication_failures) == ("COMPLETED", 1, 0)
    assert server.scores == {}


def _publisher(send, max_bytes=10**9):
    from spurdb_evals.runner import _Publisher
    return _Publisher(send, 100, 0.01, max_bytes)


async def test_a_row_the_client_cannot_encode_fails_alone_and_is_never_sent():
    sent = []

    async def send(rows):
        sent.append(len(rows))
        return [{} for _ in rows]

    p = _publisher(send)
    futs = [p.submit({"n": n, "v": float("nan") if n == 1 else 0.0}) for n in range(3)]
    await p.close()
    assert [f.exception() is None for f in futs] == [True, False, True] and sent == [2]


async def test_a_non_json_reply_is_not_resent_per_group():
    sent = []

    async def send(rows):
        sent.append(len(rows))
        raise ValueError("Expecting value: line 1 column 1 (char 0)")

    p = _publisher(send)
    futs = [p.submit({"n": n}) for n in range(3)]
    await p.close()
    assert sent == [3] and all(isinstance(f.exception(), ValueError) for f in futs)


@pytest.mark.parametrize("reply", [[{}], {"oops": 1}])
async def test_a_reply_that_does_not_match_the_rows_fails_every_row(reply):
    async def send(rows):
        return reply

    p = _publisher(send)
    futs = [p.submit({"n": n}) for n in range(3)]
    await asyncio.wait_for(p.close(), 2)
    assert all(f.done() and f.exception() is not None for f in futs)


async def test_an_exception_message_that_cannot_be_encoded_still_fails_the_item():
    def task(input, ctx):
        if input["q"] == 0:
            raise RuntimeError("bad file \udcff")
        return input["q"]

    server = FakeServer(ITEMS)
    summary = await run(server, task=task)
    assert (summary.status, summary.failed, summary.publication_failures) == ("COMPLETED", 1, 0)
    failed = [r for r in server.results.values() if r["status"] == "FAILED"]
    assert failed[0]["error"]["message"] == "bad file \\udcff"


async def test_publish_max_bytes_is_capped_at_the_server_body_limit():
    @evaluator(name="huge", version="1")
    def huge(input, output, expected_output, metadata, ctx):
        return Score("s", True, explanation="x" * (9 << 20))

    server = FakeServer(ITEMS[:1])
    summary = await run(server, task=double, evaluators=[huge], publish_max_bytes=64 << 20)
    assert (summary.status, summary.evaluator_failures, len(server.scores)) == ("COMPLETED", 1, 0)


async def test_a_cancel_during_a_resend_settles_every_row():
    async def send(rows):
        if len(rows) > 1:
            raise ApiError("POST", "/x", 400, "bad")
        await asyncio.sleep(10)
        return [{}]

    p = _publisher(send)
    futs = [p.submit({"n": n}) for n in range(3)]
    await asyncio.sleep(0.05)
    await p.close(grace=0.05)
    assert all(f.done() for f in futs)


async def test_the_real_request_body_stays_within_the_byte_budget():
    # Many small rows, so a per-row undercount outgrows the envelope allowance.
    rows = [{"n": n} for n in range(200)]
    budget = len(json.dumps({"scores": rows[:60]}, ensure_ascii=False).encode())
    sent = []

    async def send(batch):
        sent.append(len(json.dumps({"scores": batch}, ensure_ascii=False).encode()))
        return [{} for _ in batch]

    p = _publisher(send, max_bytes=budget)
    for r in rows:
        p.submit(r)
    await p.close()
    assert max(sent) <= budget and len(sent) >= 4


async def test_a_row_that_cannot_be_encoded_fails_alone_instead_of_raising():
    from datetime import date

    async def send(rows):
        return [{} for _ in rows]

    p = _publisher(send)
    bad, good = p.submit({"at": date(2026, 1, 1)}), p.submit({"n": 1})
    await p.close()
    assert isinstance(bad.exception(), TypeError) and good.result() == {}
