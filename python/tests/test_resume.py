# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import pytest
from fake_server import FakeServer
from test_runner import ITEMS, exact, multi, run

from spurdb_evals import evaluator
from spurdb_evals.ids import result_id
from spurdb_evals.runner import ResumeRejected

RUN = "run-resumed"


def calls_recorder():
    calls = []

    def task(input, ctx):
        calls.append((ctx.item_id, ctx.attempt))
        return input["q"] * 2

    return task, calls


def seeded(**run_kw):
    server = FakeServer(ITEMS)
    server.seed_run(RUN, **run_kw)
    server.seed_result(RUN, "i0", 1, "SUCCEEDED", 0)
    server.seed_result(RUN, "i1", 1, "FAILED")
    server.seed_result(RUN, "i2", 1, "SKIPPED")
    server.seed_result(RUN, "i3", 1, "FAILED")
    server.seed_result(RUN, "i3", 2, "SUCCEEDED", 6)
    return server


async def test_resume_runs_only_absent_items_and_completes():
    server = seeded()
    task, calls = calls_recorder()
    summary = await run(server, task=task, run_id=RUN, resume=True)
    assert calls == [("i4", 1)]
    assert not [b for m, p, b in server.requests if m == "POST" and p.endswith("/runs")]
    assert (summary.run_id, summary.status, summary.counts_verified) == (RUN, "COMPLETED", True)
    assert (summary.succeeded, summary.failed, summary.skipped, summary.missing) == (3, 1, 1, 0)


async def test_resume_waits_for_reads_to_show_results_acknowledged_before_it():
    server = FakeServer(ITEMS)
    server.seed_run(RUN)
    server.lag(refresh_every=3)
    for n in range(4):
        server.seed_result(RUN, f"i{n}", 1, "SUCCEEDED", n * 2)
    task, calls = calls_recorder()
    summary = await run(server, task=task, run_id=RUN, resume=True)
    assert calls == [("i4", 1)]
    assert (summary.status, summary.publication_failures, summary.succeeded) == ("COMPLETED", 0, 5)


async def test_resume_retries_its_barrier_when_reads_show_an_older_revision():
    server = FakeServer(ITEMS[:2])
    server.seed_run(RUN)
    server.lag(refresh_every=3)
    server.runs[RUN].update(revision=2, metadata={"team": "b"})
    task, calls = calls_recorder()
    summary = await run(server, task=task, run_id=RUN, resume=True)
    patches = [b for m, p, b in server.requests if m == "PATCH"]
    assert [b["if_revision"] for b in patches] == [1, 2, 3]
    assert patches[1]["metadata"] == {"team": "b"}
    assert (summary.status, sorted(calls)) == ("COMPLETED", [("i0", 1), ("i1", 1)])


async def test_retry_failed_reruns_failed_and_skipped_items_as_a_new_attempt():
    server = seeded()
    task, calls = calls_recorder()
    summary = await run(server, task=task, run_id=RUN, resume=True, retry_failed=True)
    assert sorted(calls) == [("i1", 2), ("i2", 2), ("i4", 1)]
    assert server.results[result_id(RUN, "i1", 1)]["status"] == "FAILED"
    assert server.results[result_id(RUN, "i1", 2)]["status"] == "SUCCEEDED"
    assert (summary.succeeded, summary.failed, summary.skipped) == (5, 0, 0)


async def test_a_running_result_is_rerun_as_the_next_attempt():
    server = FakeServer(ITEMS[:1])
    server.seed_run(RUN)
    server.seed_result(RUN, "i0", 1, "RUNNING")
    task, calls = calls_recorder()
    summary = await run(server, task=task, run_id=RUN, resume=True)
    assert calls == [("i0", 2)] and summary.status == "COMPLETED"


async def test_evaluators_with_scores_are_not_rerun_and_others_use_the_recorded_output():
    server = FakeServer(ITEMS[:1])
    server.seed_run(RUN)
    rid = server.seed_result(RUN, "i0", 1, "SUCCEEDED", 0)
    server.seed_score(rid, "exact", "1")
    seen = []

    @evaluator(name="spy", version="7")
    def spy(input, output, expected_output, metadata, ctx):
        seen.append((input, output, expected_output, ctx.result_id, ctx.attempt))
        return None

    task, calls = calls_recorder()
    await run(server, task=task, evaluators=[exact, multi, spy], run_id=RUN, resume=True)
    assert calls == []
    assert seen == [({"q": 0}, 0, 0, rid, 1)]
    names = sorted((s["evaluator_name"], s["name"]) for s in server.scores.values())
    assert names == [("exact", "s"), ("multi", "kind"), ("multi", "len")]


async def test_a_new_evaluator_version_is_rerun():
    server = FakeServer(ITEMS[:1])
    server.seed_run(RUN)
    rid = server.seed_result(RUN, "i0", 1, "SUCCEEDED", 0)
    server.seed_score(rid, "exact", "0")
    await run(server, task=lambda i, c: 0, evaluators=[exact], run_id=RUN, resume=True)
    assert sorted(s["evaluator_version"] for s in server.scores.values()) == ["0", "1"]


async def test_finalize_keeps_the_original_start_and_merges_evaluator_failures():
    old = [{"item_id": "i9", "evaluator_name": "x", "type": "KeyError"}]
    server = FakeServer(ITEMS[:2])
    server.seed_run(RUN, metadata={"team": "a", "evaluator_failures": old}, started_at="2026-12-30T10:00:00.000001Z")
    server.seed_result(RUN, "i0", 1, "SUCCEEDED", 0)

    @evaluator(name="boom", version="1")
    def boom(*a):
        raise KeyError("k")

    summary = await run(server, task=lambda i, c: 1, evaluators=[boom], run_id=RUN, resume=True)
    barrier, patch = [b for m, p, b in server.requests if m == "PATCH"]
    assert (barrier["status"], barrier["if_revision"], barrier["metadata"]["evaluator_failures"]) == ("RUNNING", 1, old)
    assert patch["started_at"] == "2026-12-30T10:00:00.000001Z" and patch["if_revision"] == 2
    assert patch["metadata"]["team"] == "a"
    got = [(f["item_id"], f["evaluator_name"]) for f in patch["metadata"]["evaluator_failures"]]
    assert sorted(got) == [("i0", "boom"), ("i1", "boom"), ("i9", "x")]
    assert summary.evaluator_failures == 2


@pytest.mark.parametrize(
    "seed,kw,match",
    [
        ({}, {"dataset_version": 4}, "dataset"),
        ({}, {"dataset_id": "other"}, "dataset"),
        ({"configuration": {"model": "a"}}, {"configuration": {"model": "b"}}, "configuration"),
        ({"status": "CANCELLED"}, {}, "CANCELLED"),
        ({"status": "COMPLETED"}, {}, "COMPLETED"),
    ],
)
async def test_resume_rejects_a_run_that_does_not_match(seed, kw, match):
    server = FakeServer(ITEMS[:1])
    server.seed_run(RUN, **seed)
    with pytest.raises(ResumeRejected, match=match):
        await run(server, task=lambda i, c: 1, run_id=RUN, resume=True, **kw)
    assert not [r for r in server.requests if r[0] in ("POST", "PATCH")]


async def test_configuration_compares_as_parsed_json():
    server = FakeServer(ITEMS[:1])
    server.seed_run(RUN, configuration={"b": 1, "a": [1, 2]})
    summary = await run(server, task=lambda i, c: 1, run_id=RUN, resume=True, configuration={"a": [1, 2], "b": 1})
    assert summary.status == "COMPLETED"


async def test_resume_needs_a_run_id():
    with pytest.raises(ValueError, match="run_id"):
        await run(FakeServer(ITEMS[:1]), task=lambda i, c: 1, resume=True)


async def test_a_pending_run_moves_to_running_before_it_completes():
    server = FakeServer(ITEMS[:1])
    server.seed_run(RUN, status="PENDING")
    summary = await run(server, task=lambda i, c: 1, run_id=RUN, resume=True)
    patches = [(b["status"], b["if_revision"]) for m, p, b in server.requests if m == "PATCH"]
    assert patches == [("RUNNING", 1), ("COMPLETED", 2)] and summary.status == "COMPLETED"
