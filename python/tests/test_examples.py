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
    server = spurdb_server.start()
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


def test_resume_and_cancel_resumes_without_rerunning_succeeded_items(db):
    out = run_example(db, "resume_and_cancel.py")
    assert re.search(r"^cancel: CANCELLED succeeded=\d+ exit_code=8$", out, re.M), out
    assert re.search(r"still RUNNING$", out, re.M), out
    m = re.search(r"^resume: COMPLETED succeeded=12 task_calls_this_session=(\d+) exit_code=0$", out, re.M)
    assert m and int(m.group(1)) <= 9, out
