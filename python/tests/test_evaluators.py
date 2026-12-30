# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

import math

import pytest

from spurdb_evals.evaluators import Evaluator, InvalidScore, Score, evaluator, normalize_scores


@pytest.mark.parametrize(
    "value,fields",
    [
        (True, {"value_type": "BOOLEAN", "boolean_value": True}),
        (False, {"value_type": "BOOLEAN", "boolean_value": False}),
        (3, {"value_type": "NUMERIC", "numeric_value": 3}),
        (0.5, {"value_type": "NUMERIC", "numeric_value": 0.5}),
        ("good", {"value_type": "CATEGORICAL", "categorical_value": "good"}),
    ],
)
def test_value_type_is_inferred(value, fields):
    assert Score("s", value).value_fields() == fields


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf, None, [1], {"a": 1}, b"x"])
def test_invalid_values_are_rejected(value):
    with pytest.raises(InvalidScore):
        Score("s", value).value_fields()


def test_explicit_value_type_must_match_value():
    with pytest.raises(InvalidScore):
        Score("s", 1, value_type="CATEGORICAL").value_fields()
    assert Score("s", 1, value_type="NUMERIC").value_fields()["value_type"] == "NUMERIC"


def test_normalize_accepts_none_score_dict_and_list():
    assert normalize_scores(None) == []
    assert normalize_scores(Score("a", 1)) == [Score("a", 1)]
    assert normalize_scores({"name": "a", "value": True, "explanation": "x"}) == [Score("a", True, "x")]
    assert normalize_scores([Score("a", 1), {"name": "b", "value": "y"}]) == [Score("a", 1), Score("b", "y")]


@pytest.mark.parametrize(
    "returned",
    [
        [Score("a", 1), Score("a", 2)],
        Score("", 1),
        {"value": 1},
        {"name": "a", "value": 1, "bogus": 2},
        42,
        Score("a", math.nan),
    ],
)
def test_normalize_rejects_invalid(returned):
    with pytest.raises(InvalidScore):
        normalize_scores(returned)


def test_evaluator_decorator_requires_name_and_version():
    @evaluator(name="exact", version="1")
    def exact(input, output, expected_output, metadata, ctx):
        return output == expected_output

    assert isinstance(exact, Evaluator) and (exact.name, exact.version) == ("exact", "1")
    with pytest.raises(ValueError):
        evaluator(name="exact", version="")
    with pytest.raises(ValueError):
        evaluator(name="", version="1")
