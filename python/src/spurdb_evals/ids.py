# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import hashlib
import json


def canonical_json(value: object) -> str:
    # Must match the server's canonical_json (src/common/evals.rs) byte for byte.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _sha256(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def result_id(run_id: str, item_id: str, attempt: int) -> str:
    return _sha256([run_id, item_id, attempt])


def score_id(
    run_id: str,
    item_id: str,
    attempt: int,
    evaluator_name: str,
    evaluator_version: str,
    score_name: str,
) -> str:
    fields = [run_id, item_id, attempt, evaluator_name, evaluator_version, score_name]
    return "s-" + _sha256(fields)[:32]
