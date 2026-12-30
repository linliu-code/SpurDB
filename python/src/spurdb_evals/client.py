# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncIterator, Awaitable, Callable, Mapping
from urllib.parse import quote, urlencode

import httpx

from spurdb_evals.errors import from_response, retryable

PAGE_LIMIT = 50
_BACKOFF_FIRST = 0.5
_BACKOFF_CAP = 8.0


def _seg(value: object) -> str:
    return quote(str(value), safe="")


def _retry_after(response: httpx.Response) -> float | None:
    try:
        return float(response.headers["Retry-After"])
    except (KeyError, ValueError):
        return None


class SpurDBClient:
    def __init__(
        self,
        write_url: str,
        read_url: str | None = None,
        *,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
        max_retries: int = 4,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._write_url = write_url.rstrip("/")
        self._read_url = (read_url or write_url).rstrip("/")
        self._max_retries = max_retries
        self._sleep = sleep
        self._http = httpx.AsyncClient(headers=dict(headers or {}), timeout=timeout, transport=transport)

    async def __aenter__(self) -> SpurDBClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _request(
        self, method: str, base: str, path: str, *, body: Any = None, params: dict[str, str] | None = None
    ) -> Any:
        # Encoded once, so every retry resends identical bytes; the server's idempotency compares content.
        content = None if body is None else json.dumps(body, ensure_ascii=False, allow_nan=False).encode()
        headers = {"Content-Type": "application/json"} if content is not None else None
        # httpx would decode %2F in a str URL; a raw path keeps it escaped.
        raw = path + ("?" + urlencode(params) if params else "")
        url = httpx.URL(base).copy_with(raw_path=raw.encode("ascii"))
        delay = _BACKOFF_FIRST
        for attempt in range(self._max_retries + 1):
            last = attempt == self._max_retries
            try:
                response = await self._http.request(method, url, content=content, headers=headers)
            except httpx.TransportError:
                if last:
                    raise
                wait = None
            else:
                if response.status_code < 400:
                    return response.json()
                if last or not retryable(response.status_code, method):
                    raise from_response(method, path, response.status_code, response.content)
                wait = _retry_after(response)
            await self._sleep(wait if wait is not None else delay)
            delay = min(delay * 2, _BACKOFF_CAP)
        raise AssertionError("unreachable")

    async def create_run(self, body: dict[str, Any]) -> dict[str, Any]:
        return await self._request("POST", self._write_url, "/api/v1/experiments/runs", body=body)

    async def update_run(self, run_id: str, body: dict[str, Any]) -> dict[str, Any]:
        return await self._request("PATCH", self._write_url, f"/api/v1/experiments/runs/{_seg(run_id)}", body=body)

    async def write_results(self, run_id: str, results: list[dict[str, Any]]) -> list[dict[str, Any]]:
        path = f"/api/v1/experiments/runs/{_seg(run_id)}/results"
        return (await self._request("POST", self._write_url, path, body={"results": results}))["results"]

    async def write_scores(self, scores: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return (await self._request("POST", self._write_url, "/api/v1/scores", body={"scores": scores}))["scores"]

    async def get_run(self, run_id: str) -> dict[str, Any]:
        return await self._request("GET", self._read_url, f"/api/v1/experiments/runs/{_seg(run_id)}")

    async def _pages(self, path: str, filters: Mapping[str, str]) -> AsyncIterator[dict[str, Any]]:
        params = {"limit": str(PAGE_LIMIT), **filters}
        while True:
            page = await self._request("GET", self._read_url, path, params=params)
            for row in page["rows"]:
                yield row
            if not page.get("next_cursor"):
                return
            params = {**params, "cursor": page["next_cursor"]}

    def iter_version_items(self, dataset_id: str, version: int) -> AsyncIterator[dict[str, Any]]:
        return self._pages(f"/api/v1/datasets/{_seg(dataset_id)}/versions/{int(version)}/items", {})

    def iter_results(self, run_id: str, **filters: str) -> AsyncIterator[dict[str, Any]]:
        return self._pages(f"/api/v1/experiments/runs/{_seg(run_id)}/results", filters)

    def iter_scores(self, **filters: str) -> AsyncIterator[dict[str, Any]]:
        return self._pages("/api/v1/scores", filters)
