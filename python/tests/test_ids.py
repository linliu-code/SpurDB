# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import pytest

from spurdb_evals.ids import canonical_json, result_id, score_id

# Computed by serde_json 1.0.151 + sha2, the server's own formula (ENG-55111 log E23).
RUST_VECTORS = [
    ("run-1", "item-1", 1, "bfe8a8492f7d9dd2f01a3f4bfb5697c72312bef7fae3cc361e3699a8a55d79dd"),
    ("r\"q\\b", "é-ü/日本", 3, "702c283ced1e21f0cded7c1ef3c83e285aaefca9f0aa3d007652e91c13492658"),
    ("run-1", "item-1", 2, "76738221e6b9fedaa39e1b67a43c8fd925869e09ee0b969a9acfa6698c8457a6"),
]


@pytest.mark.parametrize("run_id,item_id,attempt,expected", RUST_VECTORS)
def test_result_id_matches_server_formula(run_id, item_id, attempt, expected):
    assert result_id(run_id, item_id, attempt) == expected


def test_canonical_json_sorts_keys_at_every_level():
    assert canonical_json({"b": 1, "a": [{"d": 2, "c": "é"}]}) == '{"a":[{"c":"é","d":2}],"b":1}'


def test_score_id_is_deterministic_and_prefixed():
    a = score_id("run-1", "item-1", 1, "judge", "v1", "helpfulness")
    assert a == score_id("run-1", "item-1", 1, "judge", "v1", "helpfulness")
    assert a.startswith("s-") and len(a) == 34


@pytest.mark.parametrize(
    "other",
    [
        ("run-1", "item-1", 2, "judge", "v1", "helpfulness"),
        ("run-1", "item-1", 1, "judge", "v2", "helpfulness"),
        ("run-1", "item-1", 1, "judge", "v1", "correctness"),
    ],
)
def test_score_id_differs_when_any_field_differs(other):
    assert score_id("run-1", "item-1", 1, "judge", "v1", "helpfulness") != score_id(*other)


def test_score_id_fields_cannot_bleed_into_each_other():
    # Joined with "|", both tuples would read "judge|v1|x".
    assert score_id("r", "i", 1, "judge|v1", "x", "s") != score_id("r", "i", 1, "judge", "v1|x", "s")
