# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import json

import httpx
import pytest

from spurdb_evals.client import SpurDBClient
from spurdb_evals.errors import Conflict, Rejected

WRITE = "http://writer:4318"
READ = "http://reader:8080"


class Recorder:
    """A scripted transport: each request pops the next reply (a Response or an exception)."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.requests: list[httpx.Request] = []
        self.sleeps: list[float] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        reply = self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]
        if isinstance(reply, Exception):
            raise reply
        return reply

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)

    def client(self, **kw) -> SpurDBClient:
        kw.setdefault("read_url", READ)
        return SpurDBClient(WRITE, transport=httpx.MockTransport(self), sleep=self.sleep, **kw)


def ok(body) -> httpx.Response:
    return httpx.Response(200, json=body)


def err(status, body=None, headers=None) -> httpx.Response:
    return httpx.Response(status, json=body or {"error": "e"}, headers=headers)


async def test_writes_go_to_the_writer_and_reads_to_the_reader():
    rec = Recorder(ok({"run_id": "r1", "revision": 1}), ok({"run_id": "r1", "status": "RUNNING"}))
    async with rec.client(headers={"X-Proxy": "p"}) as c:
        assert await c.create_run({"run_id": "r1"}) == {"run_id": "r1", "revision": 1}
        assert (await c.get_run("r1"))["status"] == "RUNNING"
    post, get = rec.requests
    assert (post.method, str(post.url)) == ("POST", f"{WRITE}/api/v1/experiments/runs")
    assert json.loads(post.content) == {"run_id": "r1"}
    assert (get.method, str(get.url)) == ("GET", f"{READ}/api/v1/experiments/runs/r1")
    assert post.headers["X-Proxy"] == "p" and get.headers["X-Proxy"] == "p"


async def test_read_url_defaults_to_write_url():
    rec = Recorder(ok({"run_id": "r1"}))
    async with SpurDBClient(WRITE, transport=httpx.MockTransport(rec)) as c:
        await c.get_run("r1")
    assert str(rec.requests[0].url) == f"{WRITE}/api/v1/experiments/runs/r1"


async def test_write_paths_and_reply_unwrapping():
    rec = Recorder(
        ok({"results": [{"result_id": "x", "item_id": "a", "attempt": 1, "revision": 1}]}),
        ok({"scores": [{"score_id": "s-1", "revision": 1}]}),
        ok({"run_id": "r1", "revision": 2}),
    )
    async with rec.client() as c:
        assert (await c.write_results("r1", [{"item_id": "a"}]))[0]["result_id"] == "x"
        assert await c.write_scores([{"name": "n"}]) == [{"score_id": "s-1", "revision": 1}]
        await c.update_run("r1", {"status": "COMPLETED"})
    a, b, p = rec.requests
    assert (a.method, a.url.path, json.loads(a.content)) == (
        "POST",
        "/api/v1/experiments/runs/r1/results",
        {"results": [{"item_id": "a"}]},
    )
    assert (b.url.path, json.loads(b.content)) == ("/api/v1/scores", {"scores": [{"name": "n"}]})
    assert (p.method, p.url.path) == ("PATCH", "/api/v1/experiments/runs/r1")


async def test_503_is_retried_after_retry_after_with_the_same_bytes():
    rec = Recorder(err(503, headers={"Retry-After": "1"}), err(503, headers={"Retry-After": "1"}), ok({"run_id": "r"}))
    async with rec.client() as c:
        await c.create_run({"run_id": "r", "name": "é"})
    assert len(rec.requests) == 3
    assert len({r.content for r in rec.requests}) == 1
    assert rec.sleeps == [1.0, 1.0]


async def test_409_is_not_retried_and_carries_current_revision():
    rec = Recorder(err(409, {"error": "stale", "current_revision": 4}))
    async with rec.client() as c:
        with pytest.raises(Conflict) as e:
            await c.update_run("r1", {"if_revision": 3})
    assert len(rec.requests) == 1 and e.value.current_revision == 4 and e.value.path == "/api/v1/experiments/runs/r1"


async def test_a_write_500_is_not_retried_but_a_read_500_is():
    rec = Recorder(err(500))
    async with rec.client() as c:
        with pytest.raises(Rejected):
            await c.write_scores([{}])
    assert len(rec.requests) == 1

    rec = Recorder(err(500), ok({"run_id": "r1"}))
    async with rec.client() as c:
        await c.get_run("r1")
    assert len(rec.requests) == 2


async def test_connection_errors_retry_with_capped_backoff_then_raise():
    rec = Recorder(httpx.ConnectError("refused"))
    async with rec.client(max_retries=6) as c:
        with pytest.raises(httpx.ConnectError):
            await c.create_run({"run_id": "r"})
    assert len(rec.requests) == 7
    assert rec.sleeps == [0.5, 1.0, 2.0, 4.0, 8.0, 8.0]


async def test_a_reply_lost_after_the_commit_is_retried_without_a_duplicate():
    committed: list[bytes] = []

    def server(request: httpx.Request) -> httpx.Response:
        if request.content not in committed:
            committed.append(request.content)
            raise httpx.ReadTimeout("reply lost after commit")
        return ok({"results": [{"result_id": "x", "item_id": "a", "attempt": 1, "revision": 1}]})

    async def no_sleep(_):
        pass

    async with SpurDBClient(WRITE, transport=httpx.MockTransport(server), sleep=no_sleep) as c:
        out = await c.write_results("r1", [{"item_id": "a", "attempt": 1}])
    assert out[0]["result_id"] == "x" and len(committed) == 1


async def test_paging_follows_next_cursor_with_limit_50():
    rec = Recorder(
        ok({"rows": [{"item_id": "a"}, {"item_id": "b"}], "next_cursor": "c1"}),
        ok({"rows": [{"item_id": "c"}], "next_cursor": None}),
    )
    async with rec.client() as c:
        items = [r["item_id"] async for r in c.iter_version_items("qa", 3)]
    assert items == ["a", "b", "c"]
    first, second = rec.requests
    assert first.url.path == "/api/v1/datasets/qa/versions/3/items"
    assert dict(first.url.params) == {"limit": "50"}
    assert dict(second.url.params) == {"limit": "50", "cursor": "c1"}
    assert first.url.host == "reader"


async def test_iter_results_and_scores_pass_filters():
    rec = Recorder(ok({"rows": [{"result_id": "x"}], "next_cursor": None}))
    async with rec.client() as c:
        assert [r async for r in c.iter_results("r1", item_id="a")] == [{"result_id": "x"}]
        assert [r async for r in c.iter_scores(subject_id="x", evaluator_name="j")] == [{"result_id": "x"}]
    a, b = rec.requests
    assert (a.url.path, dict(a.url.params)) == ("/api/v1/experiments/runs/r1/results", {"limit": "50", "item_id": "a"})
    assert (b.url.path, dict(b.url.params)) == (
        "/api/v1/scores",
        {"limit": "50", "subject_id": "x", "evaluator_name": "j"},
    )


async def test_path_segments_are_escaped():
    rec = Recorder(ok({"run_id": "a/b c"}))
    async with rec.client() as c:
        await c.get_run("a/b c")
    assert rec.requests[0].url.raw_path == b"/api/v1/experiments/runs/a%2Fb%20c"
