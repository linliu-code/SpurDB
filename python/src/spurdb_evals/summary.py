# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from dataclasses import dataclass

TASK_FAILURES = 1
EVALUATOR_FAILURES = 2
PUBLICATION_FAILURE = 4
CANCELLED = 8


@dataclass(frozen=True)
class ExperimentSummary:
    run_id: str
    status: str
    members: int = 0
    succeeded: int = 0
    failed: int = 0
    skipped: int = 0
    missing: int = 0
    evaluator_failures: int = 0
    publication_failures: int = 0
    trace_flush_ok: bool = True
    counts_verified: bool = False

    def exit_code(self, *, fail_on_task_failure: bool = False) -> int:
        code = 0
        if fail_on_task_failure and self.failed:
            code |= TASK_FAILURES
        if self.evaluator_failures:
            code |= EVALUATOR_FAILURES
        if self.publication_failures or self.status not in ("COMPLETED", "CANCELLED"):
            code |= PUBLICATION_FAILURE
        if self.status == "CANCELLED":
            code |= CANCELLED
        return code
