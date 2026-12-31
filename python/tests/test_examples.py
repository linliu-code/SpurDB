# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
import spurdb_server

pytestmark = pytest.mark.e2e

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


@pytest.fixture
def db():
    # The server default, as a user runs it: reads refresh every 1s, so the examples see lagging reads.
    server = spurdb_server.start(read_refresh_ms=1000)
    yield server
    spurdb_server.stop(server)


def run_example(db, name: str) -> str:
    env = {**os.environ, "SPURDB_WRITE_URL": db.writer, "SPURDB_READ_URL": db.dashboard}
    p = subprocess.run([sys.executable, str(EXAMPLES / name)], env=env, capture_output=True, text=True, timeout=180)
    out = p.stdout + p.stderr
    assert p.returncode == 0, out
    return out


def test_compare_configs_runs_two_configurations_and_shows_the_difference(db):
    out = run_example(db, "compare_configs.py")
    assert re.search(r"^baseline: COMPLETED succeeded=2 failed=1 correct=1/2 .* exit_code=0$", out, re.M), out
    assert re.search(r"^candidate: COMPLETED succeeded=2 failed=1 correct=2/2 .* exit_code=0$", out, re.M), out


def test_resume_and_cancel_resumes_without_rerunning_succeeded_items():
    # A 5s refresh hides the results acknowledged in the second before the kill, unless resume waits for them.
    db = spurdb_server.start(read_refresh_ms=5000)
    try:
        out = run_example(db, "resume_and_cancel.py")
    finally:
        spurdb_server.stop(db)
    assert re.search(r"^cancel: CANCELLED succeeded=[1-9]\d* exit_code=8$", out, re.M), out
    assert re.search(r"still RUNNING$", out, re.M), out
    m = re.search(r"^resume: COMPLETED succeeded=12 task_calls_this_session=(\d+) exit_code=0$", out, re.M)
    assert m and int(m.group(1)) <= 9, out
