# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import httpx
import pytest
from fake_server import FakeServer
from test_runner import _nosleep, client_for

from spurdb_evals.client import SpurDBClient
from spurdb_evals.runner import run_experiment, start_experiment

ITEMS = [{"item_id": f"i{n:02}", "input": {"q": n}} for n in range(20)]
KW = dict(dataset_id="qa", dataset_version=3, name="exp", publish_interval=0.01, verify_timeout=1.0, concurrency=2)


def gated():
    """A task where items i00 and i01 finish at once and every other item blocks until released."""
    gate = asyncio.Event()
    calls = []

    async def task(input, ctx):
        calls.append(ctx.item_id)
        if input["q"] >= 2:
            await gate.wait()
        return input["q"]

    return task, calls, gate


async def until(cond, timeout=2.0):
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, "condition not reached"
        await asyncio.sleep(0.005)


async def test_handle_cancel_stops_scheduling_and_finalizes_cancelled():
    server = FakeServer(ITEMS)
    task, calls, gate = gated()
    async with client_for(server) as c:
        handle = start_experiment(c, task=task, **KW)
        await until(lambda: len(server.results) == 2 and len(calls) == 4)
        assert handle.run_id is not None
        handle.cancel()
        summary = await handle.wait()
        gate.set()
        await asyncio.sleep(0.1)
        left = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        assert left == []
    assert (summary.run_id, summary.status, summary.exit_code()) == (handle.run_id, "CANCELLED", 8)
    assert server.runs[summary.run_id]["status"] == "CANCELLED"
    assert "finished_at" in server.runs[summary.run_id]
    assert len(calls) == 4 and sorted(r["item_id"] for r in server.results.values()) == ["i00", "i01"]
    assert (summary.succeeded, summary.missing, summary.counts_verified) == (2, 18, True)


async def test_cancelling_the_calling_task_still_finalizes():
    server = FakeServer(ITEMS)
    task, calls, _ = gated()
    async with client_for(server) as c:
        t = asyncio.create_task(run_experiment(c, task=task, **KW))
        await until(lambda: len(server.results) == 2 and len(calls) == 4)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t
    (run,) = server.runs.values()
    assert run["status"] == "CANCELLED"


async def test_a_result_already_handed_to_the_publisher_is_still_written_on_cancel():
    server = FakeServer(ITEMS[:2])
    task, _, _ = gated()
    async with client_for(server) as c:
        handle = start_experiment(c, task=task, **{**KW, "publish_interval": 0.3})
        await asyncio.sleep(0.05)
        handle.cancel()
        summary = await handle.wait()
    assert len(server.results) == 2 and summary.succeeded == 2 and summary.status == "CANCELLED"
    assert summary.counts_verified and summary.publication_failures == 0


async def test_cancel_grace_bounds_a_stuck_publisher():
    server = FakeServer(ITEMS)
    task, calls, _ = gated()

    async def handler(request):
        if request.method == "POST" and request.url.path.endswith("/results"):
            await asyncio.sleep(30)
        return server.handle(request)

    c = SpurDBClient("http://w", "http://r", transport=httpx.MockTransport(handler), sleep=_nosleep)
    async with c:
        handle = start_experiment(c, task=task, cancel_grace=0.1, **KW)
        await until(lambda: len(calls) == 2)
        await asyncio.sleep(0.05)
        started = time.monotonic()
        handle.cancel()
        summary = await handle.wait()
    assert time.monotonic() - started < 2.5
    assert summary.status == "CANCELLED" and not server.results


def test_run_experiment_sync_ctrl_c_cancels_and_a_second_exits_at_once(tmp_path):
    script = tmp_path / "run.py"
    script.write_text(textwrap.dedent('''
        import asyncio, sys, time
        import httpx
        from fake_server import FakeServer
        from spurdb_evals.client import SpurDBClient
        from spurdb_evals.runner import run_experiment_sync

        server = FakeServer([{"item_id": f"i{n:02}", "input": {"q": n}} for n in range(50)])
        slow_patch = sys.argv[1] == "slow"

        async def handler(request):
            if slow_patch and request.method == "PATCH":
                await asyncio.sleep(60)
            return server.handle(request)

        def task(input, ctx):
            print("item", flush=True)
            time.sleep(0.2)
            return 1

        c = SpurDBClient("http://w", transport=httpx.MockTransport(handler))
        s = run_experiment_sync(c, dataset_id="qa", dataset_version=3, name="x", task=task,
                                concurrency=2, publish_interval=0.01, verify_timeout=1.0)
        (run,) = server.runs.values()
        print("SUMMARY", s.status, run["status"], s.exit_code(), flush=True)
    '''))
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).parent)}

    p = subprocess.Popen([sys.executable, str(script), "fast"], stdout=subprocess.PIPE, text=True, env=env)
    p.stdout.readline()
    time.sleep(0.3)
    p.send_signal(signal.SIGINT)
    out, _ = p.communicate(timeout=20)
    assert p.returncode == 0 and "SUMMARY CANCELLED CANCELLED 8" in out

    p = subprocess.Popen([sys.executable, str(script), "slow"], stdout=subprocess.PIPE, text=True, env=env)
    p.stdout.readline()
    time.sleep(0.3)
    p.send_signal(signal.SIGINT)
    time.sleep(0.5)
    started = time.monotonic()
    p.send_signal(signal.SIGINT)
    p.communicate(timeout=20)
    assert p.returncode == 130 and time.monotonic() - started < 3


async def test_a_second_cancel_of_the_caller_does_not_stop_finalization():
    server = FakeServer(ITEMS)
    task, calls, _ = gated()
    async with client_for(server) as c:
        t = asyncio.create_task(run_experiment(c, task=task, **KW))
        await until(lambda: len(server.results) == 2 and len(calls) == 4)
        t.cancel()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t
        await until(lambda: next(iter(server.runs.values()))["status"] == "CANCELLED")
