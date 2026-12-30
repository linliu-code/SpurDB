# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Callable

_SCORE_KEYS = {"name", "value", "explanation", "metadata", "value_type"}


class InvalidScore(ValueError):
    pass


def _infer_type(value: Any) -> str:
    # bool before int: True is an int in Python.
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, (int, float)):
        if not math.isfinite(value):
            raise InvalidScore(f"numeric score value must be finite, got {value!r}")
        return "NUMERIC"
    if isinstance(value, str):
        return "CATEGORICAL"
    raise InvalidScore(f"score value must be bool, int, float or str, got {type(value).__name__}")


@dataclass(frozen=True)
class Score:
    name: str
    value: Any
    explanation: str | None = None
    metadata: Any = None
    value_type: str | None = None

    def value_fields(self) -> dict[str, Any]:
        inferred = _infer_type(self.value)
        if self.value_type is not None and self.value_type != inferred:
            raise InvalidScore(f"score {self.name!r}: value_type {self.value_type} does not fit {self.value!r}")
        field = {"BOOLEAN": "boolean_value", "NUMERIC": "numeric_value", "CATEGORICAL": "categorical_value"}
        return {"value_type": inferred, field[inferred]: self.value}


@dataclass(frozen=True)
class Evaluator:
    name: str
    version: str
    fn: Callable[..., Any]

    def __post_init__(self) -> None:
        for field in ("name", "version"):
            value = getattr(self, field)
            if not isinstance(value, str) or not value:
                raise ValueError(f"evaluator {field} is required")


def evaluator(*, name: str, version: str) -> Callable[[Callable[..., Any]], Evaluator]:
    Evaluator(name, version, lambda: None)
    return lambda fn: Evaluator(name, version, fn)


def _one(item: Any) -> Score:
    if isinstance(item, dict):
        unknown = set(item) - _SCORE_KEYS
        if unknown:
            raise InvalidScore(f"unknown score field(s): {sorted(unknown)}")
        if "name" not in item or "value" not in item:
            raise InvalidScore("a score needs `name` and `value`")
        item = Score(**item)
    if not isinstance(item, Score):
        raise InvalidScore(f"an evaluator returns None, a Score, a dict or a list, got {type(item).__name__}")
    if not isinstance(item.name, str) or not item.name:
        raise InvalidScore("score name is required")
    if item.explanation is not None and not isinstance(item.explanation, str):
        raise InvalidScore(f"score {item.name!r}: explanation must be a string")
    item.value_fields()
    return item


def normalize_scores(returned: Any) -> list[Score]:
    if returned is None:
        return []
    scores = [_one(s) for s in (returned if isinstance(returned, list) else [returned])]
    names = [s.name for s in scores]
    if len(set(names)) != len(names):
        raise InvalidScore(f"score names repeat within one evaluator call: {names}")
    return scores
