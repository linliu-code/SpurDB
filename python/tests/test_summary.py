# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import pytest

from spurdb_evals.summary import ExperimentSummary


@pytest.mark.parametrize(
    "fields,fail_on_task_failure,expected",
    [
        ({"status": "COMPLETED"}, False, 0),
        ({"status": "COMPLETED", "failed": 3}, False, 0),
        ({"status": "COMPLETED", "failed": 3}, True, 1),
        ({"status": "COMPLETED", "evaluator_failures": 1}, False, 2),
        ({"status": "COMPLETED", "publication_failures": 1}, False, 4),
        ({"status": "RUNNING"}, False, 4),
        ({"status": "CANCELLED"}, False, 8),
        ({"status": "RUNNING", "failed": 1, "evaluator_failures": 2}, True, 7),
    ],
)
def test_exit_code_bits(fields, fail_on_task_failure, expected):
    s = ExperimentSummary(run_id="r", **fields)
    assert s.exit_code(fail_on_task_failure=fail_on_task_failure) == expected
