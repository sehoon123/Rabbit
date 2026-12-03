from __future__ import annotations

import json

from pydantic import ValidationError
import pytest

from cairn.server.models import Fact, Step


_LEGACY_STEP = {
    "id": "s001", "from": ["origin"], "to": None, "description": "Read fixture",
    "goal_id": None, "priority": 0, "creator": "operator", "worker": None,
    "last_heartbeat_at": None, "created_at": "2026-01-01T00:00:00Z",
    "concluded_at": None, "abandoned": False,
}
_TEST_IDENTITY = {
    "test_key": "fixture-ready", "test_question": "Is the fixture ready?",
    "test_method": "Read fixture status", "test_condition_fact_ids": ["origin"],
}


@pytest.mark.parametrize("metadata", [{}, dict.fromkeys(_TEST_IDENTITY)], ids=["absent", "null"])
def test_step_without_test_identity_preserves_legacy_wire_bytes(metadata) -> None:
    step = Step.model_validate(_LEGACY_STEP | metadata)
    assert step.model_dump_json(by_alias=True) == json.dumps(_LEGACY_STEP, separators=(",", ":"))


@pytest.mark.parametrize("metadata", [
    {"test_key": "fixture-ready", "test_question": "Ready?", "test_condition_fact_ids": []},
    _TEST_IDENTITY | {"test_method": None},
    {
        "test_key": "a" * 64, "test_question": "é" * 256, "test_method": "é" * 256,
        "test_condition_fact_ids": [str(i) + "é" * 63 + '"' for i in range(8)],
    },
], ids=["empty-conditions", "optional-method", "utf8-limits"])
def test_step_test_identity_round_trips(metadata) -> None:
    step = Step.model_validate(_LEGACY_STEP | metadata)
    wire = step.model_dump_json(by_alias=True)
    assert json.loads(wire) == _LEGACY_STEP | {key: value for key, value in metadata.items() if value is not None}
    assert Step.model_validate_json(wire) == step


@pytest.mark.parametrize("metadata", [
    {"test_question": "Orphan question?"},
    {"test_method": "Orphan method"},
    {"test_condition_fact_ids": []},
    _TEST_IDENTITY | {"test_key": "Bad Key"},
    _TEST_IDENTITY | {"test_key": "a" * 65},
    _TEST_IDENTITY | {"test_key": 1},
    _TEST_IDENTITY | {"test_question": None},
    _TEST_IDENTITY | {"test_question": "  "},
    _TEST_IDENTITY | {"test_question": "é" * 257},
    _TEST_IDENTITY | {"test_method": "NUL\x00"},
    _TEST_IDENTITY | {"test_method": True},
    _TEST_IDENTITY | {"test_condition_fact_ids": None},
    _TEST_IDENTITY | {"test_condition_fact_ids": "origin"},
    _TEST_IDENTITY | {"test_condition_fact_ids": [1]},
    _TEST_IDENTITY | {"test_condition_fact_ids": ["origin", "origin"]},
    _TEST_IDENTITY | {"test_condition_fact_ids": [" origin"]},
    _TEST_IDENTITY | {"test_condition_fact_ids": ["f\x7f1"]},
    _TEST_IDENTITY | {"test_condition_fact_ids": ["é" * 65]},
    _TEST_IDENTITY | {"test_condition_fact_ids": [f"f{i}" for i in range(9)]},
])
def test_step_and_fact_reject_malformed_test_identity(metadata) -> None:
    with pytest.raises(ValidationError):
        Step.model_validate(_LEGACY_STEP | metadata)
    with pytest.raises(ValidationError):
        Fact.model_validate({"id": "f001", "description": "Fixture status"} | metadata)
