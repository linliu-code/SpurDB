# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

"""One `spurdb start-server` process on free local ports, as tests/support/process.rs starts it."""

import os
import shutil
import socket
import subprocess
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest

ENV_BIN = "SPURDB_BIN"
# Set in CI so a missing binary fails the job instead of skipping the e2e tests.
ENV_REQUIRED = "SPURDB_E2E_REQUIRED"


@dataclass
class Spurdb:
    process: subprocess.Popen
    dir: Path
    writer: str
    dashboard: str

    def logs(self) -> str:
        try:
            return (self.dir / "spurdb.log").read_text(errors="replace")
        except OSError:
            return ""


def _free_ports(n: int) -> list[str]:
    socks = [socket.socket() for _ in range(n)]
    try:
        for s in socks:
            s.bind(("127.0.0.1", 0))
        return [f"127.0.0.1:{s.getsockname()[1]}" for s in socks]
    finally:
        for s in socks:
            s.close()


def _wait_healthy(db: Spurdb, addr: str) -> None:
    for _ in range(300):
        if db.process.poll() is not None:
            raise RuntimeError(f"spurdb exited {db.process.returncode}:\n{db.logs()}")
        try:
            if httpx.get(f"http://{addr}/health", timeout=1.0).is_success:
                return
        except httpx.TransportError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"spurdb not ready:\n{db.logs()}")


def binary() -> str:
    path = os.environ.get(ENV_BIN)
    if not path:
        if os.environ.get(ENV_REQUIRED):
            pytest.fail(f"{ENV_REQUIRED} is set but {ENV_BIN} is not")
        pytest.skip(f"{ENV_BIN} not set")
    if not os.access(path, os.X_OK):
        pytest.fail(f"{ENV_BIN}={path} is not an executable")
    return path


def start(read_refresh_ms: int = 0) -> Spurdb:
    exe = binary()
    d = Path(tempfile.mkdtemp(prefix="spurdb-evals-e2e-"))
    addr = _free_ports(6)
    env = {k: v for k, v in os.environ.items() if k != "SPURDB_TABLE_FORMAT"}
    env.update({
        "SPURDB_WRITER_HOST": addr[0],
        "SPURDB_QUERY_HOST": addr[1],
        "SPURDB_QUERY_METRICS_HOST": addr[2],
        "SPURDB_DASHBOARD_HOST": addr[3],
        "SPURDB_DASHBOARD_METRICS_ADDR": addr[4],
        "SPURDB_GRPC_ADDR": addr[5],
        "SPURDB_QUERY_CACHE_DIR": str(d / "cache"),
        "SPURDB_ICEBERG_COMMIT_INTERVAL_MS": "0",
        "SPURDB_QUERY_CATALOG_PRE_FETCH_MS": str(read_refresh_ms),
        "SPURDB_TRACE_TABLE_NAME": "traces_table",
    })
    log = open(d / "spurdb.log", "ab")  # noqa: SIM115 - the child owns it for its lifetime
    proc = subprocess.Popen(
        [exe, "start-server", "--storage-path", str(d / "iceberg")],
        cwd=d, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    log.close()
    db = Spurdb(proc, d, writer=f"http://{addr[0]}", dashboard=f"http://{addr[3]}")
    try:
        for health in (addr[0], addr[2], addr[4]):
            _wait_healthy(db, health)
    except BaseException:
        stop(db)
        raise
    return db


def stop(db: Spurdb) -> None:
    db.process.kill()
    db.process.wait(timeout=30)
    shutil.rmtree(db.dir, ignore_errors=True)
