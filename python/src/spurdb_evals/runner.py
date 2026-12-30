# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import asyncio
import contextvars
import inspect
import json
import logging
import os
import signal
import threading
import time
import traceback
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Sequence

from opentelemetry import trace

from spurdb_evals.client import SpurDBClient
from spurdb_evals.errors import ApiError, Conflict, NotFound
from spurdb_evals.evaluators import Evaluator, Score, normalize_scores
from spurdb_evals.ids import canonical_json
from spurdb_evals.ids import result_id as derive_result_id
from spurdb_evals.ids import score_id as derive_score_id
from spurdb_evals.summary import ExperimentSummary
from spurdb_evals.tracing import INPUT, META, OUTPUT, Tracing, as_json, dataset_attributes

log = logging.getLogger("spurdb_evals")

TRACEBACK_LIMIT = 16 * 1024
EVALUATOR_FAILURES_KEPT = 100
_VERIFY_POLL = 0.5
# The writer's per-request limits for results and scores (src/writer/evals).
SERVER_BATCH_ROWS = 1000
SERVER_BODY_BYTES = 8 << 20
# `{"scores": []}` around the rows, with room to spare.
_ENVELOPE_BYTES = 32


@dataclass(frozen=True)
class TaskContext:
    run_id: str
    dataset_id: str
    dataset_version: int
    item_id: str
    item_revision: int
    item_revision_id: str
    attempt: int
    result_id: str
    metadata: Any


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _text(s: str) -> str:
    # Exception text may hold lone surrogates (e.g. undecodable file names), which cannot be sent as UTF-8.
    return s.encode("utf-8", "backslashreplace").decode("utf-8")


def _error(e: BaseException, type_name: str | None = None) -> dict[str, str]:
    tb = "".join(traceback.format_exception(type(e), e, e.__traceback__))
    return {"type": type_name or type(e).__name__, "message": _text(str(e)), "traceback": _text(tb[:TRACEBACK_LIMIT])}


def _is_async(fn: Callable[..., Any]) -> bool:
    return inspect.iscoroutinefunction(fn) or inspect.iscoroutinefunction(getattr(fn, "__call__", None))


async def _call(fn: Callable[..., Any], args: tuple, timeout: float | None) -> Any:
    if _is_async(fn):
        return await asyncio.wait_for(fn(*args), timeout)
    loop = asyncio.get_running_loop()
    fut: asyncio.Future = loop.create_future()

    def settle(ok: bool, value: Any) -> None:
        if not fut.done():
            fut.set_result(value) if ok else fut.set_exception(value)

    def work() -> None:
        try:
            value, ok = fn(*args), True
        except BaseException as e:  # noqa: BLE001 - re-raised on the loop
            value, ok = e, False
        try:
            loop.call_soon_threadsafe(settle, ok, value)
        except RuntimeError:
            pass

    # A thread per call, not a pool: a call that outlives its timeout cannot hold a slot later calls need.
    # copy_context().run carries the caller's contextvars (the current span) into the thread.
    ctx = contextvars.copy_context()
    threading.Thread(target=ctx.run, args=(work,), daemon=True).start()
    return await asyncio.wait_for(fut, timeout)


class ResumeRejected(ValueError):
    pass


class _Publisher:
    """Sends groups of rows in batches of at most `batch` rows and `max_bytes`, or what is pending every `interval`."""

    def __init__(self, send: Callable[[list[dict]], Awaitable[list[dict]]], batch: int, interval: float,
                 max_bytes: int) -> None:
        self._send, self._batch, self._interval, self.max_bytes = send, batch, interval, max_bytes
        # A group never splits: a batch lands all or none, so a resume can read any score as "that evaluator ran".
        self._pending: list[tuple[list[dict], list[asyncio.Future], int]] = []
        self._rows = 0
        self._wake = asyncio.Event()
        self._closing = False
        self._task = asyncio.create_task(self._loop())

    def submit(self, row: dict) -> asyncio.Future:
        return self.submit_group([row])[0]

    def submit_group(self, rows: list[dict]) -> list[asyncio.Future]:
        loop = asyncio.get_running_loop()
        futs = [loop.create_future() for _ in rows]
        try:
            size = sum(len(json.dumps(r, ensure_ascii=False, allow_nan=False).encode()) + 2 for r in rows)
        except (TypeError, ValueError) as e:
            for fut in futs:
                fut.set_exception(e)
            return futs
        self._pending.append((rows, futs, size))
        self._rows += len(rows)
        if self._rows >= self._batch:
            self._wake.set()
        return futs

    async def close(self, grace: float | None = None) -> None:
        self._closing = True
        self._wake.set()
        try:
            await asyncio.wait_for(asyncio.shield(self._task), grace)
        except asyncio.TimeoutError:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            for _, futs, _ in self._pending:
                for fut in futs:
                    if not fut.done():
                        fut.set_exception(TimeoutError("not published within cancel_grace"))

    def _take(self) -> list[tuple[list[dict], list[asyncio.Future], int]]:
        taken, rows, size = [], 0, 0
        while self._pending:
            g = self._pending[0]
            if taken and (rows + len(g[0]) > self._batch or size + g[2] + _ENVELOPE_BYTES > self.max_bytes):
                break
            taken.append(self._pending.pop(0))
            rows, size = rows + len(g[0]), size + g[2]
        self._rows -= rows
        return taken

    async def _loop(self) -> None:
        while True:
            try:
                await asyncio.wait_for(self._wake.wait(), self._interval)
                timed_out = False
            except asyncio.TimeoutError:
                timed_out = True
            self._wake.clear()
            flush_all = timed_out or self._closing
            while self._pending and (flush_all or self._rows >= self._batch):
                await self._flush(self._take())
            if self._closing and not self._pending:
                return

    async def _flush(self, groups: list[tuple[list[dict], list[asyncio.Future], int]]) -> None:
        try:
            replies = await self._send([row for rows, _, _ in groups for row in rows])
        except BaseException as e:  # noqa: BLE001 - each row's owner sees the failure
            # Only a server rejection is resent: submit_group already refused rows the client cannot encode.
            if isinstance(e, ApiError) and 400 <= e.status < 500 and len(groups) > 1:
                # One bad row rejects the whole batch; alone, every other group still lands.
                try:
                    for g in groups:
                        await self._flush([g])
                except BaseException:
                    self._fail(groups, ConnectionAbortedError("publication cancelled"))
                    raise
                return
            self._fail(groups, e if isinstance(e, Exception) else ConnectionAbortedError("publication cancelled"))
            if not isinstance(e, Exception):
                raise
            return
        futs = [f for _, fs, _ in groups for f in fs]
        if not isinstance(replies, list) or len(replies) != len(futs):
            self._fail(groups, RuntimeError(f"reply does not match the {len(futs)} rows sent"))
            return
        for fut, reply in zip(futs, replies):
            if not fut.done():
                fut.set_result(reply)

    @staticmethod
    def _fail(groups: list[tuple[list[dict], list[asyncio.Future], int]], failure: BaseException) -> None:
        for _, futs, _ in groups:
            for fut in futs:
                if not fut.done():
                    fut.set_exception(failure)


class _Run:
    def __init__(self, client: SpurDBClient, run_id: str, dataset_id: str, dataset_version: int, task, evaluators,
                 task_timeout, evaluator_timeout, results: _Publisher, scores: _Publisher, tracing: Tracing) -> None:
        self.client, self.run_id = client, run_id
        self.dataset_id, self.dataset_version = dataset_id, dataset_version
        self.task, self.evaluators = task, list(evaluators)
        self.task_timeout, self.evaluator_timeout = task_timeout, evaluator_timeout
        self.results, self.scores = results, scores
        self.tracing = tracing
        self.acked = {"SUCCEEDED": 0, "FAILED": 0, "SKIPPED": 0}
        self.publication_failures = 0
        self.evaluator_failures: list[dict] = []

    async def item(self, item: dict, attempt: int = 1) -> None:
        rid = derive_result_id(self.run_id, item["item_id"], attempt)
        ctx = TaskContext(self.run_id, self.dataset_id, self.dataset_version, item["item_id"],
                          item["item_revision"], item["item_revision_id"], attempt, rid, item.get("metadata"))
        row: dict[str, Any] = {"item_id": ctx.item_id, "attempt": attempt, "item_revision": ctx.item_revision,
                               "item_revision_id": ctx.item_revision_id, "started_at": _now()}
        span = self.tracing.start("experiment.task", {**dataset_attributes(ctx), INPUT: as_json(item.get("input"))})
        row.update(self.tracing.ids(span))
        output = None
        try:
            with trace.use_span(span, end_on_exit=False):
                output = await _call(self.task, (item.get("input"), ctx), self.task_timeout)
        except Exception as e:  # noqa: BLE001 - a task failure is experiment data
            row.update(status="FAILED", error=_error(e))
        else:
            try:
                encoded = json.dumps(output, ensure_ascii=False, allow_nan=False)
                encoded.encode()
                span.set_attribute(OUTPUT, encoded)
                row.update(status="SUCCEEDED", actual_output=output)
            except (TypeError, ValueError) as e:
                row.update(status="FAILED", error=_error(e, "OutputNotSerializable"))
                self.tracing.fail(span, e)
        finally:
            span.end()
        row["finished_at"] = _now()
        ack = self.results.submit(row)
        # Tallied when the publisher settles the row, so a row written after its worker was cancelled still counts.
        ack.add_done_callback(lambda f: self._on_result(f, rid, row["status"]))
        pending_scores: list[list[dict]] = []
        if row["status"] == "SUCCEEDED":
            pending_scores = await self._evaluate(item, output, ctx)
        try:
            reply = await asyncio.shield(ack)
        except Exception:  # noqa: BLE001 - counted in _on_result; the run stays resumable
            return
        if reply["result_id"] == rid:
            await self._publish_scores(pending_scores)

    def _on_result(self, fut: asyncio.Future, rid: str, status: str) -> None:
        if fut.cancelled() or fut.exception() is not None or fut.result()["result_id"] != rid:
            self.publication_failures += 1
        else:
            self.acked[status] += 1

    async def _publish_scores(self, groups: list[list[dict]]) -> None:
        for a in [f for g in groups if g for f in self.scores.submit_group(g)]:
            try:
                await a
            except Exception:  # noqa: BLE001
                self.publication_failures += 1

    async def rescore(self, item: dict, prior: dict) -> None:
        """A SUCCEEDED result from an earlier session: run only the evaluators that left no scores on it."""
        rid = prior["result_id"]
        ctx = TaskContext(self.run_id, self.dataset_id, self.dataset_version, item["item_id"], prior["item_revision"],
                          prior["item_revision_id"], prior["attempt"], rid, item.get("metadata"))
        todo = []
        for ev in self.evaluators:
            # A repeated score_id silently keeps the first write, so an evaluator that already scored is skipped.
            scored = self.client.iter_scores(subject_id=rid, evaluator_name=ev.name, evaluator_version=ev.version)
            async for _ in scored:
                await scored.aclose()
                break
            else:
                todo.append(ev)
        await self._publish_scores(await self._evaluate(item, prior.get("actual_output"), ctx, todo))

    async def _evaluate(self, item: dict, output: Any, ctx: TaskContext, evaluators=None) -> list[list[dict]]:
        groups = []
        for ev in self.evaluators if evaluators is None else evaluators:
            args = (item.get("input"), output, item.get("expected_output"), item.get("metadata"), ctx)
            attrs = {**dataset_attributes(ctx), META + "evaluator.name": ev.name, META + "evaluator.version": ev.version}
            span = self.tracing.start("experiment.evaluator", attrs)
            trace_id = self.tracing.ids(span).get("trace_id")
            try:
                with trace.use_span(span, end_on_exit=False):
                    scores = normalize_scores(await _call(ev.fn, args, self.evaluator_timeout))
                group = [self._score_row(ev, ctx, s, trace_id) for s in scores]
                _check_publishable(group, self.scores.max_bytes)
                groups.append(group)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 - an evaluator failure never changes the result
                self.evaluator_failures.append({
                    "item_id": ctx.item_id, "attempt": ctx.attempt, "result_id": ctx.result_id,
                    "evaluator_name": ev.name, "evaluator_version": ev.version,
                    "type": type(e).__name__, "message": str(e),
                })
            finally:
                span.end()
        return groups

    def _score_row(self, ev: Evaluator, ctx: TaskContext, s: Score, trace_id: str | None) -> dict:
        row = {
            "score_id": derive_score_id(ctx.run_id, ctx.item_id, ctx.attempt, ev.name, ev.version, s.name),
            "name": s.name, **s.value_fields(),
            "subject_type": "EXPERIMENT_RESULT", "subject_id": ctx.result_id, "source": "EVALUATOR",
            "evaluator_name": ev.name, "evaluator_version": ev.version,
        }
        if trace_id is not None:
            row["trace_id"] = trace_id
        if s.explanation is not None:
            row["explanation"] = s.explanation
        if s.metadata is not None:
            row["metadata"] = s.metadata
        return row


def _check_publishable(group: list[dict], max_bytes: int) -> None:
    # One evaluator call is one request (see _Publisher), so it has to fit in one.
    if len(group) > SERVER_BATCH_ROWS:
        raise ValueError(f"an evaluator call returned {len(group)} scores, more than {SERVER_BATCH_ROWS}")
    size = len(json.dumps(group, ensure_ascii=False, allow_nan=False).encode())
    if size + _ENVELOPE_BYTES > max_bytes:
        raise ValueError(f"an evaluator call's scores are {size} bytes, over publish_max_bytes={max_bytes}")


def _check_resumable(run: dict, dataset_id: str, dataset_version: int, configuration: Any) -> None:
    rid = run.get("run_id")
    if (run.get("dataset_id"), run.get("dataset_version")) != (dataset_id, dataset_version):
        raise ResumeRejected(
            f"run {rid} is over dataset {run.get('dataset_id')} version {run.get('dataset_version')}, "
            f"not {dataset_id} version {dataset_version}"
        )
    if canonical_json(run.get("configuration")) != canonical_json(configuration):
        raise ResumeRejected(f"run {rid} has a different configuration: {run.get('configuration')!r}")
    if run.get("status") not in ("PENDING", "RUNNING"):
        raise ResumeRejected(f"run {rid} is {run.get('status')}; only a PENDING or RUNNING run can be resumed")


def _check_evaluators(evaluators: Sequence[Evaluator]) -> None:
    keys = [(e.name, e.version) for e in evaluators]
    if any(not isinstance(e, Evaluator) for e in evaluators):
        raise TypeError("evaluators must be Evaluator instances (use @evaluator(name=..., version=...))")
    if len(set(keys)) != len(keys):
        raise ValueError(f"evaluator name/version pairs repeat: {keys}")


async def run_experiment(
    client: SpurDBClient,
    *,
    dataset_id: str,
    dataset_version: int,
    name: str,
    task: Callable[..., Any],
    evaluators: Sequence[Evaluator] = (),
    description: str | None = None,
    configuration: Any = None,
    metadata: dict[str, Any] | None = None,
    concurrency: int = 8,
    task_timeout: float | None = None,
    evaluator_timeout: float | None = None,
    run_id: str | None = None,
    on_run_created: Callable[[str], Any] | None = None,
    publish_batch: int = 100,
    publish_interval: float = 1.0,
    publish_max_bytes: int = 4 << 20,
    verify_timeout: float = 30.0,
    tracer_provider: Any = None,
    resume: bool = False,
    retry_failed: bool = False,
    cancel_grace: float = 10.0,
    _cancel: asyncio.Event | None = None,
) -> ExperimentSummary:
    if concurrency < 1:
        raise ValueError("concurrency must be at least 1")
    _check_evaluators(evaluators)
    prior: dict[str, dict] = {}
    prior_failures: list[dict] = []
    if resume:
        if not run_id:
            raise ValueError("resume=True needs the run_id of the run to resume")
        # Reads lag writes. Writing a run revision and reading it back is a barrier: the run and its
        # results share one table, so a read at that revision holds every result acknowledged before it.
        existing = await _await_revision(client, run_id, 1, verify_timeout)
        while True:
            _check_resumable(existing, dataset_id, dataset_version, configuration)
            fixed = {"name": name, "started_at": existing.get("started_at") or _now()}
            if (description if description is not None else existing.get("description")) is not None:
                fixed["description"] = description if description is not None else existing["description"]
            old_meta = existing.get("metadata") or {}
            body = {"if_revision": existing["revision"], "status": "RUNNING", **fixed}
            if old_meta:
                body["metadata"] = old_meta
            try:
                revision = (await client.update_run(run_id, body))["revision"]
            except Conflict as e:
                if e.current_revision is None or e.current_revision <= existing["revision"]:
                    raise
                existing = await _await_revision(client, run_id, e.current_revision, verify_timeout)
                continue
            existing = await _await_revision(client, run_id, revision, verify_timeout)
            break
        prior_failures = list(old_meta.get("evaluator_failures") or [])
        if metadata is None:
            metadata = {k: v for k, v in old_meta.items() if k != "evaluator_failures"} or None
        async for r in client.iter_results(run_id):
            if r["item_id"] not in prior or r["attempt"] > prior[r["item_id"]]["attempt"]:
                prior[r["item_id"]] = r
    else:
        run_id = run_id or uuid.uuid4().hex
        fixed = {"name": name, "started_at": _now()}
        if description is not None:
            fixed["description"] = description
        create = {"run_id": run_id, "dataset_id": dataset_id, "dataset_version": dataset_version, "status": "RUNNING",
                  **fixed}
        if configuration is not None:
            create["configuration"] = configuration
        if metadata is not None:
            create["metadata"] = metadata
        revision = (await client.create_run(create))["revision"]
    if on_run_created is not None:
        on_run_created(run_id)
    # The write side accepted the version, so a 404 here is a read that has not caught up yet.
    await _await_version(client, dataset_id, dataset_version, verify_timeout)

    publish_max_bytes = min(publish_max_bytes, SERVER_BODY_BYTES)
    results = _Publisher(lambda rows: client.write_results(run_id, rows), publish_batch, publish_interval,
                         publish_max_bytes)
    scores = _Publisher(client.write_scores, publish_batch, publish_interval, publish_max_bytes)
    run = _Run(client, run_id, dataset_id, dataset_version, task, evaluators, task_timeout, evaluator_timeout,
               results, scores, Tracing(tracer_provider))
    slots = asyncio.Semaphore(concurrency)
    workers: set[asyncio.Task] = set()
    members = 0

    async def one(item: dict) -> None:
        try:
            p = prior.get(item["item_id"])
            if p is None:
                await run.item(item)
            elif p["status"] == "SUCCEEDED":
                run.acked["SUCCEEDED"] += 1
                await run.rescore(item, p)
            elif p["status"] in ("FAILED", "SKIPPED") and not retry_failed:
                run.acked[p["status"]] += 1
            else:
                await run.item(item, attempt=p["attempt"] + 1)
        finally:
            slots.release()

    async def produce() -> None:
        nonlocal members
        try:
            async for item in client.iter_version_items(dataset_id, dataset_version):
                members += 1
                await slots.acquire()
                workers.add(asyncio.create_task(one(item)))
            await asyncio.gather(*workers)
        except BaseException:
            # A failed worker or item listing must not leave the others running past finalize.
            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise

    async def finish(cancelled: bool) -> ExperimentSummary:
        if cancelled:
            producer.cancel()
            await asyncio.gather(producer, return_exceptions=True)
        grace = cancel_grace if cancelled else None
        await results.close(grace)
        await scores.close(grace)
        if not cancelled:
            producer.result()
        acked = sum(run.acked.values())
        status = "RUNNING"
        target = "CANCELLED" if cancelled else "COMPLETED"
        if cancelled or (run.publication_failures == 0 and acked == members):
            final_meta = dict(metadata or {})
            failures = prior_failures + run.evaluator_failures
            if failures:
                final_meta["evaluator_failures"] = failures[:EVALUATOR_FAILURES_KEPT]
            patch = {"if_revision": revision, "status": target, "finished_at": _now(), **fixed}
            if final_meta:
                patch["metadata"] = final_meta
            try:
                await client.update_run(run_id, patch)
                status = target
            except ApiError:
                run.publication_failures += 1

        flush_ok = await asyncio.to_thread(run.tracing.flush)
        expected = {"succeeded": run.acked["SUCCEEDED"], "failed": run.acked["FAILED"], "skipped": run.acked["SKIPPED"]}
        if not cancelled:
            # A cancelled run never listed all its members, so only the written results can be compared.
            expected.update(members=members, missing=members - acked)
        server_run, verified = await _verify(client, run_id, status, expected, verify_timeout)
        # Unverified server counts may be a lagging read; the runner's own tally is the better report then.
        counts = server_run.get("counts", {}) if verified else {}
        return ExperimentSummary(
            run_id=run_id,
            status=server_run["status"] if verified else status,
            members=counts.get("members", members),
            succeeded=counts.get("succeeded", expected["succeeded"]),
            failed=counts.get("failed", expected["failed"]),
            skipped=counts.get("skipped", expected["skipped"]),
            missing=counts.get("missing", members - acked),
            evaluator_failures=len(run.evaluator_failures),
            publication_failures=run.publication_failures,
            trace_flush_ok=flush_ok,
            counts_verified=verified,
        )

    cancel = _cancel if _cancel is not None else asyncio.Event()
    producer = asyncio.create_task(produce())
    stop = asyncio.create_task(cancel.wait())
    outer_cancel = False
    try:
        await asyncio.wait({producer, stop}, return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
        outer_cancel = True
    stop.cancel()
    # Shielded, so a caller that is cancelled (again) still leaves the run finalized and its rows published.
    finishing = asyncio.ensure_future(finish(outer_cancel or not producer.done()))
    if outer_cancel:
        await asyncio.shield(finishing)
        raise asyncio.CancelledError
    return await asyncio.shield(finishing)


async def _await_version(client: SpurDBClient, dataset_id: str, version: int, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            async for _ in client.iter_version_items(dataset_id, version):
                break
            return
        except NotFound:
            if time.monotonic() >= deadline:
                raise
        await asyncio.sleep(_VERIFY_POLL)


async def _await_revision(client: SpurDBClient, run_id: str, revision: int, timeout: float) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        try:
            run = await client.get_run(run_id)
            if run.get("revision", 0) >= revision:
                return run
        except NotFound:
            pass
        if time.monotonic() >= deadline:
            raise ResumeRejected(f"run {run_id} was not readable at revision {revision} within {timeout}s")
        await asyncio.sleep(_VERIFY_POLL)


async def _verify(client: SpurDBClient, run_id: str, status: str, expected: dict, timeout: float):
    # Reads lag writes by a catalog refresh, so poll until the server agrees or time runs out.
    deadline = time.monotonic() + timeout
    last = None
    while True:
        try:
            last = await client.get_run(run_id)
            counts = last.get("counts", {})
            if last.get("status") == status and all(counts.get(k) == v for k, v in expected.items()):
                return last, True
        except ApiError:
            pass
        if time.monotonic() >= deadline:
            return last, False
        await asyncio.sleep(_VERIFY_POLL)


class ExperimentHandle:
    def __init__(self, task: "asyncio.Future[ExperimentSummary]", cancel: asyncio.Event, ids: list[str]) -> None:
        self._task, self._cancel, self._ids = task, cancel, ids

    @property
    def run_id(self) -> str | None:
        return self._ids[0] if self._ids else None

    def cancel(self) -> None:
        """Stop scheduling, drop in-flight items, publish what is finished, and finalize the run CANCELLED."""
        self._cancel.set()

    def done(self) -> bool:
        return self._task.done()

    async def wait(self) -> ExperimentSummary:
        return await self._task


def start_experiment(client: SpurDBClient, **kwargs: Any) -> ExperimentHandle:
    cancel, ids = asyncio.Event(), []
    user_callback = kwargs.pop("on_run_created", None)

    def created(run_id: str) -> None:
        ids.append(run_id)
        if user_callback is not None:
            user_callback(run_id)

    task = asyncio.ensure_future(run_experiment(client, on_run_created=created, _cancel=cancel, **kwargs))
    return ExperimentHandle(task, cancel, ids)


def run_experiment_sync(client: SpurDBClient, **kwargs: Any) -> ExperimentSummary:
    """Runs in a new event loop. The first Ctrl-C cancels the run; a second exits at once."""

    async def main() -> ExperimentSummary:
        handle = start_experiment(client, **kwargs)
        loop = asyncio.get_running_loop()
        presses = 0

        def interrupted() -> None:
            nonlocal presses
            presses += 1
            if presses > 1:
                os._exit(130)
            log.warning("cancelling the run; press Ctrl-C again to exit at once")
            handle.cancel()

        try:
            loop.add_signal_handler(signal.SIGINT, interrupted)
            installed = True
        except (NotImplementedError, RuntimeError, ValueError):
            installed = False
        try:
            return await handle.wait()
        finally:
            if installed:
                loop.remove_signal_handler(signal.SIGINT)

    return asyncio.run(main())
