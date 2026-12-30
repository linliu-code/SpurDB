# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import pytest

from spurdb_evals.errors import Conflict, NotFound, Rejected, Unavailable, from_response, retryable


def test_conflict_carries_error_text_and_current_revision():
    e = from_response("PATCH", "/v1/runs/r1", 409, b'{"error":"stale revision","current_revision":2}')
    assert isinstance(e, Conflict)
    assert (e.method, e.path, e.status, e.error, e.current_revision) == (
        "PATCH",
        "/v1/runs/r1",
        409,
        "stale revision",
        2,
    )


@pytest.mark.parametrize(
    "status,cls",
    [(404, NotFound), (503, Unavailable), (400, Rejected), (413, Rejected), (500, Rejected), (501, Rejected)],
)
def test_status_maps_to_class(status, cls):
    e = from_response("POST", "/x", status, b'{"error":"m"}')
    assert type(e) is cls and e.error == "m"


def test_non_json_body_is_kept_as_text():
    e = from_response("GET", "/x", 502, b"<html>bad gateway</html>")
    assert e.error == "<html>bad gateway</html>" and e.current_revision is None


@pytest.mark.parametrize(
    "status,method,expected",
    [
        (503, "POST", True),
        (503, "PATCH", True),
        (409, "POST", False),
        (400, "POST", False),
        (500, "POST", False),
        (500, "GET", True),
        (502, "GET", True),
        (404, "GET", False),
    ],
)
def test_retry_policy(status, method, expected):
    assert retryable(status, method) is expected
