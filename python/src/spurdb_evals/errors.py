# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json


class ApiError(Exception):
    def __init__(
        self,
        method: str,
        path: str,
        status: int,
        error: str | None = None,
        current_revision: int | None = None,
    ) -> None:
        super().__init__(f"{method} {path}: {status} {error or ''}".rstrip())
        self.method = method
        self.path = path
        self.status = status
        self.error = error
        self.current_revision = current_revision


class Conflict(ApiError):
    pass


class NotFound(ApiError):
    pass


class Unavailable(ApiError):
    pass


class Rejected(ApiError):
    pass


def from_response(method: str, path: str, status: int, body: bytes) -> ApiError:
    text = body.decode("utf-8", errors="replace")
    error: str | None = text or None
    current_revision = None
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict):
        if isinstance(parsed.get("error"), str):
            error = parsed["error"]
        if isinstance(parsed.get("current_revision"), int):
            current_revision = parsed["current_revision"]
    cls = {409: Conflict, 404: NotFound, 503: Unavailable}.get(status, Rejected)
    return cls(method, path, status, error, current_revision)


def retryable(status: int, method: str) -> bool:
    # Only 503 means "not committed, try again"; a write's 500 may follow a commit, a read's never does.
    return status == 503 or (method == "GET" and status >= 500)
