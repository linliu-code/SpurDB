# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

"""An in-memory stand-in for the eval routes, following the server's idempotency rules.

Run create: same run_id and content returns the same run, other content is 409. Result write:
the id is derived from (run_id, item_id, attempt); same content is the same revision, other
content over a final result is 409. Score create: a repeated score_id keeps the first write.
COMPLETED needs every member's highest attempt to be final.
"""

from __future__ import annotations

import base64
import copy
import json
import threading
from urllib.parse import parse_qs, unquote

import httpx

from spurdb_evals.ids import canonical_json, result_id

FINAL = {"SUCCEEDED", "FAILED", "SKIPPED"}
TERMINAL = {"COMPLETED", "FAILED", "CANCELLED"}


def _reply(status: int, body: object) -> httpx.Response:
    return httpx.Response(status, json=body)


class FakeServer:
    def __init__(self, items: list[dict], dataset_id: str = "qa", version: int = 3) -> None:
        self.dataset_id, self.version = dataset_id, version
        self.items = [
            {
                "dataset_id": dataset_id,
                "version": version,
                "item_id": it["item_id"],
                "item_revision": it.get("item_revision", 1),
                "item_revision_id": it.get("item_revision_id", f"rev-{it['item_id']}"),
                "input": it.get("input"),
                "expected_output": it.get("expected_output"),
                "metadata": it.get("metadata"),
            }
            for it in items
        ]
        self.runs: dict[str, dict] = {}
        self.results: dict[str, dict] = {}
        self.scores: dict[str, dict] = {}
        self.requests: list[tuple[str, str, object]] = []
        self.faults: list[tuple[str, str, int]] = []
        self.stale_run_reads = 0
        # Version item reads answer 404 this many times, as a version published just now does.
        self.unseen_version_reads = 0
        # A read that misses committed results, as a resume right after a crash can see before a catalog refresh.
        self.hide_results = False
        self.derive = result_id
        self._lock = threading.Lock()
        self._snapshot: tuple[dict, dict] | None = None
        self._refresh_every = 0
        self._reads = 0

    def lag(self, refresh_every: int) -> None:
        # Run and result reads serve a copy of the state, refreshed every `refresh_every` such reads.
        self._refresh_every, self._reads = refresh_every, 0
        self._snapshot = (copy.deepcopy(self.runs), copy.deepcopy(self.results))

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def fail(self, method: str, path_suffix: str, status: int = 503, times: int = 1) -> None:
        self.faults.extend([(method, path_suffix, status)] * times)

    def handle(self, request: httpx.Request) -> httpx.Response:
        with self._lock:
            path = unquote(request.url.raw_path.decode().split("?")[0])
            body = json.loads(request.content) if request.content else None
            self.requests.append((request.method, path, body))
            for f in self.faults:
                if f[0] == request.method and path.endswith(f[1]):
                    self.faults.remove(f)
                    return _reply(f[2], {"error": "injected"})
            query = {k: v[0] for k, v in parse_qs(request.url.query.decode()).items()}
            parts = path.strip("/").split("/")[2:]
            if request.method == "GET" and parts[:2] == ["experiments", "runs"] and self._snapshot is not None:
                self._reads += 1
                if self._reads % self._refresh_every == 0:
                    self._snapshot = (copy.deepcopy(self.runs), copy.deepcopy(self.results))
                live = self.runs, self.results
                self.runs, self.results = self._snapshot
                try:
                    return self._route(request.method, parts, body, query)
                finally:
                    self.runs, self.results = live
            return self._route(request.method, parts, body, query)

    def _route(self, method: str, p: list[str], body, q) -> httpx.Response:
        if p[:1] == ["datasets"] and method == "GET":
            if self.unseen_version_reads:
                self.unseen_version_reads -= 1
                return _reply(404, {"error": "not found"})
            return self._page(self.items, q)
        if p[:2] == ["experiments", "runs"]:
            if len(p) == 2 and method == "POST":
                return self._create_run(body)
            if len(p) == 3 and method == "PATCH":
                return self._update_run(p[2], body)
            if len(p) == 3 and method == "GET":
                return self._get_run(p[2])
            if len(p) == 4 and method == "POST":
                return self._write_results(p[2], body["results"])
            if len(p) == 4 and method == "GET":
                if self.hide_results:
                    return self._page([], q)
                items = {i["item_id"]: i for i in self.items}
                rows = [
                    {**r, "input": items[r["item_id"]]["input"], "expected_output": items[r["item_id"]]["expected_output"]}
                    for r in self.results.values()
                    if r["run_id"] == p[2]
                ]
                rows = [r for r in rows if all(str(r.get(k)) == v for k, v in q.items() if k not in ("limit", "cursor"))]
                return self._page(rows, q)
        if p == ["scores"] and method == "POST":
            out = []
            for s in body["scores"]:
                sid = s.get("score_id") or f"server-{len(self.scores)}"
                self.scores.setdefault(sid, {**s, "score_id": sid})
                out.append({"score_id": sid, "revision": 1})
            return _reply(200, {"scores": out})
        if p == ["scores"] and method == "GET":
            rows = [s for s in self.scores.values() if all(str(s.get(k)) == v for k, v in q.items() if k not in ("limit", "cursor"))]
            return self._page(rows, q)
        return _reply(404, {"error": f"no route {method} {p}"})

    def _page(self, rows: list[dict], q: dict) -> httpx.Response:
        limit = int(q.get("limit", 50))
        start = int(json.loads(base64.b64decode(q["cursor"]))) if "cursor" in q else 0
        page = rows[start : start + limit]
        nxt = base64.b64encode(json.dumps(start + limit).encode()).decode() if start + limit < len(rows) else None
        return _reply(200, {"rows": page, "next_cursor": nxt})

    def _create_run(self, body: dict) -> httpx.Response:
        run_id = body.get("run_id") or f"server-run-{len(self.runs)}"
        content = {k: v for k, v in body.items() if k != "run_id"}
        if run_id in self.runs:
            if canonical_json(self.runs[run_id]["_created"]) == canonical_json(content):
                return _reply(200, {"run_id": run_id, "revision": 1})
            return _reply(409, {"error": "different content", "current_revision": self.runs[run_id]["revision"]})
        self.runs[run_id] = {**content, "run_id": run_id, "revision": 1, "status": content.get("status", "PENDING"), "_created": content}
        return _reply(200, {"run_id": run_id, "revision": 1})

    def _update_run(self, run_id: str, body: dict) -> httpx.Response:
        run = self.runs.get(run_id)
        if run is None:
            return _reply(404, {"error": "no run"})
        if body["if_revision"] != run["revision"]:
            return _reply(409, {"error": "stale revision", "current_revision": run["revision"]})
        if run["status"] in TERMINAL:
            return _reply(409, {"error": "terminal", "current_revision": run["revision"]})
        if body["status"] == "COMPLETED":
            unfinished = [i["item_id"] for i in self.items if self._latest(run_id, i["item_id"]) not in FINAL]
            if unfinished:
                return _reply(409, {"error": f"unfinished: {unfinished}", "current_revision": run["revision"]})
        kept = {k: run[k] for k in ("run_id", "dataset_id", "dataset_version", "configuration", "_created") if k in run}
        run.clear()
        run.update({**{k: v for k, v in body.items() if k != "if_revision"}, **kept})
        run["revision"] = body["if_revision"] + 1
        return _reply(200, {"run_id": run_id, "revision": run["revision"]})

    def _latest(self, run_id: str, item_id: str) -> str | None:
        mine = [r for r in self.results.values() if r["run_id"] == run_id and r["item_id"] == item_id]
        return max(mine, key=lambda r: r["attempt"])["status"] if mine else None

    def _write_results(self, run_id: str, entries: list[dict]) -> httpx.Response:
        if self.runs.get(run_id, {}).get("status") in TERMINAL:
            return _reply(409, {"error": "run is terminal"})
        staged, out = {}, []
        for e in entries:
            rid = e.get("result_id") or self.derive(run_id, e["item_id"], e["attempt"])
            row = {**e, "run_id": run_id, "result_id": rid}
            old = self.results.get(rid)
            if old is not None:
                if canonical_json({**old, "revision": None}) != canonical_json({**row, "revision": None}):
                    return _reply(409, {"error": f"write attempt {e['attempt'] + 1}", "current_revision": old["revision"]})
                out.append({"result_id": rid, "item_id": e["item_id"], "attempt": e["attempt"], "revision": old["revision"]})
                continue
            staged[rid] = {**row, "revision": 1}
            out.append({"result_id": rid, "item_id": e["item_id"], "attempt": e["attempt"], "revision": 1})
        self.results.update(staged)
        return _reply(200, {"results": out})

    def _get_run(self, run_id: str) -> httpx.Response:
        run = self.runs.get(run_id)
        if run is None:
            return _reply(404, {"error": "no run"})
        if self.stale_run_reads:
            self.stale_run_reads -= 1
            stale = {"members": len(self.items), "succeeded": 0, "failed": 0, "skipped": 0, "running": 0}
            return _reply(200, {"run_id": run_id, "status": "RUNNING", "counts": {**stale, "missing": len(self.items)}})
        counts = {"members": len(self.items), "succeeded": 0, "failed": 0, "skipped": 0, "running": 0, "missing": 0}
        for i in self.items:
            s = self._latest(run_id, i["item_id"])
            counts[{"SUCCEEDED": "succeeded", "FAILED": "failed", "SKIPPED": "skipped", "RUNNING": "running", None: "missing"}[s]] += 1
        return _reply(200, {**{k: v for k, v in run.items() if not k.startswith("_")}, "counts": counts})

    def seed_run(self, run_id: str, *, status: str = "RUNNING", configuration=None, metadata=None,
                 started_at: str = "2026-12-30T10:00:00.000001Z", name: str = "exp", revision: int = 1) -> None:
        body = {"name": name, "dataset_id": self.dataset_id, "dataset_version": self.version, "status": status,
                "started_at": started_at}
        if configuration is not None:
            body["configuration"] = configuration
        if metadata is not None:
            body["metadata"] = metadata
        self.runs[run_id] = {**body, "run_id": run_id, "revision": revision, "_created": body}

    def seed_result(self, run_id: str, item_id: str, attempt: int, status: str, output=None) -> str:
        rid = result_id(run_id, item_id, attempt)
        row = {"run_id": run_id, "result_id": rid, "item_id": item_id, "attempt": attempt, "status": status,
               "item_revision": 1, "item_revision_id": f"rev-{item_id}", "revision": 1}
        if status == "SUCCEEDED":
            row["actual_output"] = output
        elif status == "FAILED":
            row["error"] = {"type": "X", "message": "seeded"}
        elif status == "SKIPPED":
            row["skip_reason"] = "seeded"
        self.results[rid] = row
        return rid

    def seed_score(self, subject_id: str, evaluator_name: str, evaluator_version: str, name: str = "s") -> None:
        sid = f"seed-{len(self.scores)}"
        self.scores[sid] = {"score_id": sid, "subject_type": "EXPERIMENT_RESULT", "subject_id": subject_id,
                            "source": "EVALUATOR", "evaluator_name": evaluator_name,
                            "evaluator_version": evaluator_version, "name": name, "value_type": "BOOLEAN",
                            "boolean_value": True}
