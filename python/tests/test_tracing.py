# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import http.server
import json
import logging
import subprocess
import sys
import threading

import pytest
from fake_server import FakeServer
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from test_runner import ITEMS, exact, run

from spurdb_evals import Score, evaluator
from spurdb_evals.ids import result_id
from spurdb_evals.tracing import META, setup_tracing


def provider():
    exporter = InMemorySpanExporter()
    p = TracerProvider()
    p.add_span_processor(SimpleSpanProcessor(exporter))
    return p, exporter


def spans(exporter, name):
    return [s for s in exporter.get_finished_spans() if s.name == name]


def hexid(n, width):
    return format(n, f"0{width}x")


def double(input, ctx):
    return input["q"] * 2


async def test_each_task_attempt_is_a_root_span_linked_from_its_result():
    p, exp = provider()
    server = FakeServer(ITEMS[:3])
    summary = await run(server, task=double, tracer_provider=p)
    tasks = spans(exp, "experiment.task")
    assert len(tasks) == 3 and all(s.parent is None for s in tasks)
    assert len({s.context.trace_id for s in tasks}) == 3
    by_item = {s.attributes[META + "dataset.item.id"]: s for s in tasks}
    for r in server.results.values():
        s = by_item[r["item_id"]]
        assert (r["trace_id"], r["span_id"]) == (hexid(s.context.trace_id, 32), hexid(s.context.span_id, 16))
    a = by_item["i1"].attributes
    assert {k[len(META):]: v for k, v in a.items() if k.startswith(META)} == {
        "dataset.id": "qa",
        "dataset.version_id": "3",
        "dataset.item.id": "i1",
        "dataset.item.revision_id": "rev-i1",
        "dataset.run_id": summary.run_id,
        "dataset.result_id": result_id(summary.run_id, "i1", 1),
        "dataset.attempt": 1,
    }
    assert json.loads(a["trace.observation.input"]) == {"q": 1} and json.loads(a["trace.observation.output"]) == 2
    assert summary.trace_flush_ok is True


async def test_an_ambient_span_does_not_adopt_task_spans():
    p, exp = provider()
    with p.get_tracer("caller").start_as_current_span("ci-job"):
        await run(FakeServer(ITEMS[:2]), task=double, tracer_provider=p)
    tasks = spans(exp, "experiment.task")
    assert len(tasks) == 2 and all(s.parent is None for s in tasks)


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_spans_made_inside_the_task_nest_under_it(kind):
    p, exp = provider()
    tracer = p.get_tracer("app")

    def sync_task(input, ctx):
        with tracer.start_as_current_span("llm.call"):
            return 1

    async def async_task(input, ctx):
        with tracer.start_as_current_span("llm.call"):
            await asyncio.sleep(0)
            return 1

    await run(FakeServer(ITEMS[:3]), task=sync_task if kind == "sync" else async_task, tracer_provider=p)
    parents = {s.context.span_id: s for s in spans(exp, "experiment.task")}
    calls = spans(exp, "llm.call")
    assert len(calls) == 3 and all(c.parent is not None and c.parent.span_id in parents for c in calls)
    assert len({c.parent.span_id for c in calls}) == 3


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_spans_made_inside_an_evaluator_nest_under_its_evaluator_span(kind):
    p, exp = provider()
    tracer = p.get_tracer("app")

    @evaluator(name="judge", version="1")
    def sync_judge(input, output, expected_output, metadata, ctx):
        with tracer.start_as_current_span("llm.call"):
            return Score("ok", True)

    @evaluator(name="judge", version="1")
    async def async_judge(input, output, expected_output, metadata, ctx):
        with tracer.start_as_current_span("llm.call"):
            await asyncio.sleep(0)
            return Score("ok", True)

    await run(FakeServer(ITEMS[:3]), task=double, evaluators=[sync_judge if kind == "sync" else async_judge],
              tracer_provider=p)
    parents = {s.context.span_id: s for s in spans(exp, "experiment.evaluator")}
    calls = spans(exp, "llm.call")
    assert len(calls) == 3 and all(c.parent is not None and c.parent.span_id in parents for c in calls)
    assert len({c.parent.span_id for c in calls}) == 3


async def test_a_failed_task_span_is_an_error():
    p, exp = provider()

    def task(input, ctx):
        raise ValueError("boom")

    await run(FakeServer(ITEMS[:1]), task=task, tracer_provider=p)
    (s,) = spans(exp, "experiment.task")
    assert s.status.status_code == StatusCode.ERROR and [e.name for e in s.events] == ["exception"]


async def test_output_that_is_not_json_marks_the_task_span_an_error():
    p, exp = provider()
    await run(FakeServer(ITEMS[:1]), task=lambda i, c: {1}, tracer_provider=p)
    (s,) = spans(exp, "experiment.task")
    assert s.status.status_code == StatusCode.ERROR and [e.name for e in s.events] == ["exception"]


@evaluator(name="fails", version="1")
def fails(input, output, expected_output, metadata, ctx):
    raise RuntimeError("judge down")


async def test_each_evaluator_call_is_its_own_trace_referenced_by_its_scores():
    p, exp = provider()
    server = FakeServer(ITEMS[:2])
    await run(server, task=double, evaluators=[exact, fails], tracer_provider=p)
    evs = spans(exp, "experiment.evaluator")
    assert len(evs) == 4 and all(s.parent is None for s in evs)
    tasks = {s.context.trace_id for s in spans(exp, "experiment.task")}
    assert not tasks & {s.context.trace_id for s in evs}
    ok = {hexid(s.context.trace_id, 32) for s in evs if s.attributes[META + "evaluator.name"] == "exact"}
    assert {s["trace_id"] for s in server.scores.values()} == ok and len(ok) == 2
    bad = [s for s in evs if s.attributes[META + "evaluator.name"] == "fails"]
    assert all(s.status.status_code == StatusCode.ERROR and [e.name for e in s.events] == ["exception"] for s in bad)
    assert all(s.attributes[META + "evaluator.version"] == "1" for s in bad)
    assert all(s.attributes[META + "dataset.item.id"] in ("i0", "i1") for s in evs)


async def test_without_a_provider_results_carry_no_trace_and_one_warning(caplog):
    server = FakeServer(ITEMS[:3])
    with caplog.at_level(logging.WARNING, logger="spurdb_evals"):
        summary = await run(server, task=double)
    assert all("trace_id" not in r and "span_id" not in r for r in server.results.values())
    assert len([r for r in caplog.records if "tracer provider" in r.getMessage()]) == 1
    assert summary.trace_flush_ok is True


async def test_a_failed_flush_is_reported():
    p, _ = provider()
    p.force_flush = lambda *a, **k: False
    summary = await run(FakeServer(ITEMS[:1]), task=double, tracer_provider=p)
    assert summary.trace_flush_ok is False


def test_importing_the_package_sets_no_global_provider():
    code = "import spurdb_evals, spurdb_evals.runner, spurdb_evals.tracing; from opentelemetry import trace; print(type(trace.get_tracer_provider()).__name__)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout.strip()
    assert out == "ProxyTracerProvider"


def test_setup_tracing_exports_otlp_http_to_v1_traces_without_touching_the_global():
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            seen.append((self.path, self.headers.get("x-k"), self.headers.get("Content-Type")))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *a):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    before = trace.get_tracer_provider()
    try:
        p = setup_tracing(f"http://127.0.0.1:{srv.server_port}/", headers={"x-k": "v"}, service_name="svc")
        assert isinstance(p, TracerProvider) and trace.get_tracer_provider() is before
        assert p.resource.attributes["service.name"] == "svc"
        p.get_tracer("t").start_span("s").end()
        assert p.force_flush() is True
        p.shutdown()
    finally:
        srv.shutdown()
    assert seen == [("/v1/traces", "v", "application/x-protobuf")]
