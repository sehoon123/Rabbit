from __future__ import annotations

import pytest

from cairn.dispatcher.contracts import validate_decide_payload, validate_execute_payload
from cairn.server.models import ConcludeRequest


_TEST_IDENTITY = {
    "key": "fixture-ready",
    "question": "이 고정 입력에 READY 행이 있는가?",
    "condition_fact_ids": ["origin", "f123"],
}


def test_decide_accepts_combined_graph_mutations() -> None:
    kind, data = validate_decide_payload(
        {
            "accepted": True,
            "data": {
                "steps": [{"from": ["origin"], "description": "inspect", "goal_id": "g001", "priority": 2}],
                "step_updates": [{"id": "s002", "action": "abandon"}],
                "sub_goals": [{"action": "create", "description": "establish state", "parent_goal_id": "g001"}],
            },
        },
        open_steps_empty=False,
        max_steps=3,
    )
    assert kind == "mutations"
    assert set(data) == {"steps", "step_updates", "sub_goals"}


@pytest.mark.parametrize(
    "payload",
    [
        {"accepted": True, "data": {"complete": {"goal_id": "g001", "from": "f001", "description": "done"}}},
        {"accepted": True, "data": {"complete": {"goal_id": "g001", "from": ["f001"], "description": "done"}, "steps": []}},
        {"accepted": True, "data": {"steps": [{"from": [], "description": "work"}]}},
        {"accepted": True, "data": {"step_updates": [{"id": "s001", "action": "unknown"}]}},
        {"accepted": True, "data": {"sub_goals": [{"action": "complete", "id": "g002"}]}},
    ],
)
def test_decide_rejects_ambiguous_or_malformed_payloads(payload: dict) -> None:
    with pytest.raises(ValueError):
        validate_decide_payload(payload, open_steps_empty=False, max_steps=3)


@pytest.mark.parametrize("ordinary_key", ["complete", "terminal_limitation"])
@pytest.mark.parametrize("wrapped", [False, True])
def test_decide_rejects_explicit_null_ordinary_variants(
    ordinary_key: str, wrapped: bool,
) -> None:
    data = {
        ordinary_key: None,
        "conflict_candidates": [{
            "fact_ids": ["f001", "f002"],
            "evidence_ref": {"kind": "fact", "fact_id": "f001"},
            "reason": "sidecar must not hide malformed ordinary output",
        }],
    }
    payload = {"accepted": True, "data": data} if wrapped else data
    with pytest.raises(ValueError):
        validate_decide_payload(payload, open_steps_empty=False, max_steps=3)


def test_decide_requires_fact_producing_work_when_no_step_is_open() -> None:
    with pytest.raises(ValueError, match="step is required"):
        validate_decide_payload(
            {"accepted": True, "data": {"sub_goals": [{"action": "create", "description": "phase"}]}},
            open_steps_empty=True,
            max_steps=3,
        )


def test_execute_validates_structured_finding() -> None:
    kind, data = validate_execute_payload(
        {
            "accepted": True,
            "data": {
                "description": "confirmed result",
                "finding": {"title": "issue", "description": "evidence", "severity": "high"},
            },
        }
    )
    assert kind == "fact"
    assert data["finding"]["severity"] == "high"

    with pytest.raises(ValueError):
        validate_execute_payload(
            {"accepted": True, "data": {"description": "result", "finding": {"title": "issue", "severity": "urgent"}}}
        )


@pytest.mark.parametrize("metadata", [
    {}, {"test_result": "supported"}, {"test": _TEST_IDENTITY},
    {"test_result": "not_observed", "test": {**_TEST_IDENTITY, "method": "read fixture"}},
])
def test_execute_and_conclude_request_preserve_optional_test_fields(metadata: dict) -> None:
    expected = {"description": "checked", **metadata}
    assert validate_execute_payload({"accepted": True, "data": expected}) == ("fact", expected)
    body = ConcludeRequest.model_validate({"worker": "w", **expected})
    assert body.model_dump(mode="json") == {"worker": "w", "finding": None, **expected}
    if not metadata:
        assert body.model_dump_json() == '{"worker":"w","description":"checked","finding":null}'


@pytest.mark.parametrize("metadata", [
    {"test_result": None},
    {"test_result": "negative_result"},
    {"test_result": True},
    {"test": None},
    {"test": []},
    {"test": {"key": "fixture-ready", "question": "missing conditions"}},
    {"test": {**_TEST_IDENTITY, "extra": "unknown"}},
    {"test": {**_TEST_IDENTITY, "key": "Fixture Ready"}},
    {"test": {**_TEST_IDENTITY, "key": "x" * 65}},
    {"test": {**_TEST_IDENTITY, "question": True}},
    {"test": {**_TEST_IDENTITY, "question": " "}},
    {"test": {**_TEST_IDENTITY, "question": "가" * 171}},
    {"test": {**_TEST_IDENTITY, "method": None}},
    {"test": {**_TEST_IDENTITY, "method": "x" * 513}},
    {"test": {**_TEST_IDENTITY, "condition_fact_ids": "origin"}},
    {"test": {**_TEST_IDENTITY, "condition_fact_ids": [1]}},
    {"test": {**_TEST_IDENTITY, "condition_fact_ids": [" f123"]}},
    {"test": {**_TEST_IDENTITY, "condition_fact_ids": ["f123", "f123"]}},
    {"test": {**_TEST_IDENTITY, "condition_fact_ids": ["x" * 129]}},
    {"test": {**_TEST_IDENTITY, "condition_fact_ids": [f"f{i:03d}" for i in range(9)]}},
    {"test_unknown": True},
])
def test_execute_and_conclude_request_reject_malformed_test_fields(metadata: dict) -> None:
    data = {"description": "checked", **metadata}
    with pytest.raises(ValueError):
        validate_execute_payload({"accepted": True, "data": data})
    with pytest.raises(ValueError):
        ConcludeRequest.model_validate({"worker": "w", **data})
