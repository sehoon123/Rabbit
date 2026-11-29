from __future__ import annotations

import copy

import pytest
import rfc8785
from pydantic import TypeAdapter, ValidationError

from cairn.server.models import (
    CandidateModelSource,
    EvidenceCommand,
    EvidenceEvent,
    EvidenceEventEnvelope,
    ModelConflictCandidate,
    ModelConflictCandidateEventPayload,
    PlanCommit,
    PlanDeltaRequest,
    ProjectDetail,
    StoredModelConflictCandidate,
)


def _candidate(**updates: object) -> dict[str, object]:
    value: dict[str, object] = {
        "fact_ids": ["f2", "f1"],
        "evidence_ref": {"kind": "fact", "fact_id": "f1"},
        "reason": "descriptions disagree",
    }
    value.update(updates)
    return value


def _payload(**updates: object) -> dict[str, object]:
    value = _candidate(fact_ids=["f1", "f2"])
    value.update({
        "command": "conflict_candidate",
        "authority": "model_proposal",
        "knowledge_revision": 0,
        "planning_revision": 0,
        "event_seq": 8,
        "project_epoch": 0,
        "generation": 1,
        "input_basis": {
            "snapshot_sha256": "0" * 64,
            "knowledge_revision": 0,
            "planning_revision": 0,
            "event_seq": 5,
        },
        "parent_event_seq": 7,
        "model_source": {"driver": "mock", "configured_model_id": None},
        "apply_request_hash": "a" * 64,
        "apply_key_sha256": "b" * 64,
    })
    value.update(updates)
    return value


def test_candidate_model_source_is_strict_bounded_ascii_and_nullable() -> None:
    for driver in ("claudecode", "codex", "pi", "mock"):
        source = CandidateModelSource.model_validate(
            {"driver": driver, "configured_model_id": None}, strict=True
        )
        assert source.configured_model_id is None

    for model_id in (
        "gpt-5.2-codex",
        "anthropic/claude-sonnet-4.5",
        "openai:gpt-5.2",
        "openai:gpt-5.2.",
        "openai/gpt-6.2-sol",
        "anthropic:claude-sonnet",
        "vendor/model_name+preview",
        "sk-model",
        "sk-proj-model",
        "ghp_model",
        "openai:sk-proj-model",
        "provider/127.0.0.1",
        "provider/models.example.",
        "provider/2001:db8:1:2:3:4:5:abcd",
        "m" * 128,
    ):
        assert CandidateModelSource.model_validate(
            {"driver": "codex", "configured_model_id": model_id}, strict=True
        ).configured_model_id == model_id

    invalid = (
        {"driver": "other", "configured_model_id": None},
        {"driver": "mock", "configured_model_id": ""},
        {"driver": "mock", "configured_model_id": "   "},
        {"driver": "mock", "configured_model_id": "mock-model"},
        {"driver": "codex", "configured_model_id": "é"},
        {"driver": "codex", "configured_model_id": "m" * 129},
        {"driver": "codex", "configured_model_id": False},
        {"driver": "codex", "configured_model_id": "https://model.invalid/id"},
        {"driver": "codex", "configured_model_id": "127.0.0.1"},
        {"driver": "codex", "configured_model_id": "127.0.0.1/v1"},
        {"driver": "codex", "configured_model_id": "127.0.0.1:8080/v1"},
        {"driver": "codex", "configured_model_id": "127.1"},
        {"driver": "codex", "configured_model_id": "127.1/v1"},
        {"driver": "codex", "configured_model_id": "2130706433"},
        {"driver": "codex", "configured_model_id": "2130706433/v1"},
        {"driver": "codex", "configured_model_id": "0x7f000001/v1"},
        {"driver": "codex", "configured_model_id": "017700000001/v1"},
        {"driver": "codex", "configured_model_id": "0x7f.01/v1"},
        {"driver": "codex", "configured_model_id": "127.0x.0.1/v1"},
        {"driver": "codex", "configured_model_id": "http:models.example/v1"},
        {"driver": "codex", "configured_model_id": "https:models.example/v1"},
        {"driver": "codex", "configured_model_id": "ws:models.example/v1"},
        {"driver": "codex", "configured_model_id": "wss:models.example/v1"},
        {"driver": "codex", "configured_model_id": "ftp:models.example/v1"},
        {"driver": "codex", "configured_model_id": "file:models.example/v1"},
        {"driver": "codex", "configured_model_id": "localhost"},
        {"driver": "codex", "configured_model_id": "localhost/model"},
        {"driver": "codex", "configured_model_id": "localhost:8080/v1"},
        {"driver": "codex", "configured_model_id": "localhost./v1"},
        {"driver": "codex", "configured_model_id": "inference./v1"},
        {"driver": "codex", "configured_model_id": "internal_api./v1"},
        {"driver": "codex", "configured_model_id": "models.example:443/v1"},
        {"driver": "codex", "configured_model_id": "internal_api:8443/v1"},
        {"driver": "codex", "configured_model_id": "models.example."},
        {"driver": "codex", "configured_model_id": "models.example./v1"},
        {"driver": "codex", "configured_model_id": "models.example.:443/v1"},
        {"driver": "codex", "configured_model_id": "2001:db8:1:2:3:4:5:abcd"},
        {"driver": "codex", "configured_model_id": "2001:db8:1:2:3:4:5:abcd/v1"},
        {"driver": "codex", "configured_model_id": "2001:db8:1:2:3:4:5:abcd:443/v1"},
        {"driver": "codex", "configured_model_id": "inference:9000/model"},
        {"driver": "codex", "configured_model_id": "user:secret@host/model"},
        {"driver": "codex", "configured_model_id": "model id"},
        {"driver": "codex", "configured_model_id": "model\nname"},
        {"driver": "codex", "configured_model_id": "/model"},
        {"driver": "codex", "configured_model_id": "vendor//model"},
        {"driver": "mock", "configured_model_id": None, "endpoint": "https://example.invalid"},
        {"driver": "mock", "configured_model_id": None, "credentials": "secret"},
        {"driver": "mock", "configured_model_id": None, "session": "opaque"},
        {"driver": "mock", "configured_model_id": None, "argv": ["provider"]},
    )
    for value in invalid:
        with pytest.raises(ValidationError):
            CandidateModelSource.model_validate(value, strict=True)


@pytest.mark.parametrize("qualifier", ["", "openai:", "openai/"])
@pytest.mark.parametrize(
    "credential_shaped_id",
    [
        "sk-" + "A" * 48,
        "sk-proj-" + "A" * 32,
        "sk-or-v1-" + "a1" * 32,
        "sk-svcacct-" + "A" * 32,
        "sk-ant-api03-" + "A" * 32,
        "ghp_" + "A" * 36,
        "github_pat_" + "A" * 24,
        "AIza" + "A" * 35,
        "AKIA" + "A" * 16,
        "ASIA" + "A" * 16,
        "xoxb-" + "1" * 12 + "-" + "A" * 24,
        "xapp-1-" + "A" * 32,
    ],
)
def test_candidate_model_source_rejects_synthetic_recognized_api_keys(
    credential_shaped_id: str,
    qualifier: str,
) -> None:
    with pytest.raises(ValidationError, match="configured_model_id"):
        CandidateModelSource.model_validate(
            {
                "driver": "codex",
                "configured_model_id": qualifier + credential_shaped_id,
            },
            strict=True,
        )


def test_model_conflict_candidate_canonicalizes_host_input_but_storage_rejects_it() -> None:
    candidate = ModelConflictCandidate.model_validate(_candidate(), strict=True)
    assert candidate.fact_ids == ["f1", "f2"]

    with pytest.raises(ValidationError, match="canonical"):
        StoredModelConflictCandidate.model_validate(_candidate(), strict=True)
    stored = StoredModelConflictCandidate.model_validate(
        _candidate(fact_ids=["f1", "f2"]), strict=True
    )
    assert stored.fact_ids == ["f1", "f2"]


@pytest.mark.parametrize(
    "updates",
    [
        {"fact_ids": ["f1", "f1"]},
        {"fact_ids": ["f1"]},
        {"fact_ids": ["f1", "f2", "f3"]},
        {"fact_ids": [" ", "f2"]},
        {"fact_ids": ["f1", "f" * 257]},
        {"fact_ids": ["f1", False]},
        {"fact_ids": ("f1", "f2")},
        {"evidence_ref": {"kind": "fact", "fact_id": " "}},
        {"evidence_ref": {"kind": "artifact", "artifact_id": "a" * 257}},
        {"evidence_ref": {"kind": "fact", "fact_id": "f1", "extra": True}},
        {"reason": " "},
        {"reason": False},
        {"extra": "forbidden"},
    ],
)
def test_model_conflict_candidate_rejects_invalid_strict_shapes(updates: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        ModelConflictCandidate.model_validate(_candidate(**updates), strict=True)


def test_model_conflict_candidate_uses_utf8_byte_bounds() -> None:
    accepted = ModelConflictCandidate.model_validate(
        _candidate(
            fact_ids=["f1", "é" * 128],
            evidence_ref={"kind": "artifact", "artifact_id": "界" * 85 + "a"},
            reason="é" * 256,
        ),
        strict=True,
    )
    assert len(accepted.fact_ids[1].encode("utf-8")) == 256
    assert len(accepted.evidence_ref.artifact_id.encode("utf-8")) == 256
    assert len(accepted.reason.encode("utf-8")) == 512

    for updates in (
        {"fact_ids": ["f1", "é" * 128 + "a"]},
        {"evidence_ref": {"kind": "artifact", "artifact_id": "界" * 86}},
        {"reason": "é" * 256 + "a"},
    ):
        with pytest.raises(ValidationError):
            ModelConflictCandidate.model_validate(_candidate(**updates), strict=True)


def test_model_conflict_event_payload_is_detached_strict_and_ijson_bounded() -> None:
    payload = ModelConflictCandidateEventPayload.model_validate(_payload(), strict=True)
    assert payload.knowledge_revision == payload.planning_revision == 0
    assert payload.input_basis.knowledge_revision == payload.input_basis.event_seq - 5 == 0
    assert payload.model_source.configured_model_id is None

    maximum = 2**53 - 1
    bounded = _payload(
        knowledge_revision=maximum,
        planning_revision=maximum,
        event_seq=maximum,
        project_epoch=maximum,
        generation=maximum,
        parent_event_seq=maximum - 1,
        input_basis={
            "snapshot_sha256": "0" * 64,
            "knowledge_revision": maximum,
            "planning_revision": maximum,
            "event_seq": maximum - 2,
        },
    )
    assert ModelConflictCandidateEventPayload.model_validate(
        bounded, strict=True
    ).event_seq == maximum

    for field in (
        "knowledge_revision", "planning_revision", "event_seq", "project_epoch",
        "generation", "parent_event_seq",
    ):
        invalid = copy.deepcopy(_payload())
        invalid[field] = False
        with pytest.raises(ValidationError):
            ModelConflictCandidateEventPayload.model_validate(invalid, strict=True)

    for field in (
        "knowledge_revision", "planning_revision", "event_seq", "project_epoch",
        "generation", "parent_event_seq",
    ):
        invalid = copy.deepcopy(bounded)
        invalid[field] = maximum + 1
        with pytest.raises(ValidationError):
            ModelConflictCandidateEventPayload.model_validate(invalid, strict=True)


@pytest.mark.parametrize(
    "updates",
    [
        {"command": "confirm_conflict"},
        {"authority": "operator_report"},
        {"fact_ids": ["f2", "f1"]},
        {"event_seq": 7},
        {"parent_event_seq": 5},
        {"generation": 0},
        {"apply_request_hash": "A" * 64},
        {"apply_request_hash": "a" * 63},
        {"apply_key_sha256": "g" * 64},
        {"input_basis": {"snapshot_sha256": "0" * 64, "knowledge_revision": 0,
                         "planning_revision": 0, "event_seq": False}},
        {"model_source": {"driver": "mock", "configured_model_id": None,
                          "raw_provider_output": "not allowed"}},
        {"raw_provider_output": {"response": "not allowed"}},
    ],
)
def test_model_conflict_event_payload_rejects_nonstored_or_extra_shape(
    updates: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        ModelConflictCandidateEventPayload.model_validate(_payload(**updates), strict=True)


def test_candidate_server_wire_is_typed_without_exposing_batch_in_commit() -> None:
    assert "conflict_candidates" in PlanDeltaRequest.model_fields
    assert "candidate_model" in PlanDeltaRequest.model_fields
    assert "conflict_candidate_results" in PlanCommit.model_fields
    assert "model_conflict_batch" not in PlanCommit.model_fields
    assert "evidence.relation.model_conflict_candidate" in str(
        TypeAdapter(EvidenceEventEnvelope).json_schema()
    )
    assert "model_proposal" not in str(TypeAdapter(EvidenceCommand).json_schema())


def test_candidate_free_public_model_canonical_goldens_are_unchanged() -> None:
    project = {
        "id": "p1", "title": "fixed", "status": "active", "project_epoch": 0,
        "bootstrap_enabled": True, "created_at": "2026-01-01T00:00:00Z", "decide": None,
    }
    detail = ProjectDetail.model_validate({
        "project": project,
        "facts": [{
            "id": "origin", "description": "start", "producer_step_id": None,
            "producer_execution_id": None, "kind": "observation",
            "created_at": "2026-01-01T00:00:00Z", "source_fact_ids": [], "artifact_ids": [],
        }],
        "steps": [], "goals": [], "findings": [], "hints": [],
    }, strict=True)
    command = TypeAdapter(EvidenceCommand).validate_python({
        "command": "bind", "expected_project_epoch": 0, "reason": "record",
        "fact_id": "origin", "expected_assertion_event_seq": None,
        "new_scope_label": "environment", "condition_ref": None,
    }, strict=True)
    event = EvidenceEvent.model_validate({
        "project_id": "p1", "event_seq": 1, "type": "evidence.condition.bound",
        "actor_id": "user:u1", "actor_kind": "operator", "created_at": "2026-01-01T00:00:00Z",
        "payload": {
            "command": "bind", "reason": "record", "request_hash": "a" * 64,
            "submission_key_sha256": "b" * 64, "knowledge_revision": 1,
            "planning_revision": 1, "event_seq": 1, "fact_id": "origin",
            "expected_assertion_event_seq": None, "previous_ref": None,
            "condition_ref": {"scope_id": "ecs_" + "c" * 32, "generation": 1},
            "new_scope_label": "environment",
        },
    }, strict=True)
    delta = PlanDeltaRequest.model_validate({
        "basis": {"snapshot_sha256": "0" * 64, "knowledge_revision": 0,
                  "planning_revision": 0, "event_seq": 0},
        "no_op": {"kind": "work_remains"},
    }, strict=True)
    commit = PlanCommit.model_validate({
        "execution_id": "execution", "outcome": "planned", "project": project,
        "created_steps": {}, "created_goals": {}, "knowledge_revision": 0,
        "planning_revision": 1, "event_seq": 1,
        "acknowledged_knowledge_revision": 0,
        "acknowledged_decision_event_seq": 0,
    }, strict=True)

    actual = {
        "ProjectDetail": rfc8785.dumps(detail.model_dump(mode="json", by_alias=True)),
        "EvidenceCommand": rfc8785.dumps(command.model_dump(mode="json", by_alias=True)),
        "EvidenceEvent": rfc8785.dumps(event.model_dump(mode="json", by_alias=True)),
        "PlanDeltaRequest": rfc8785.dumps(delta.model_dump(mode="json", by_alias=True)),
        "PlanCommit": rfc8785.dumps(commit.model_dump(mode="json", by_alias=True)),
    }
    expected = {
        "ProjectDetail": b'{"facts":[{"artifact_ids":[],"created_at":"2026-01-01T00:00:00Z","description":"start","id":"origin","kind":"observation","producer_execution_id":null,"producer_step_id":null,"source_fact_ids":[]}],"findings":[],"goals":[],"hints":[],"project":{"bootstrap_enabled":true,"created_at":"2026-01-01T00:00:00Z","decide":null,"id":"p1","project_epoch":0,"status":"active","title":"fixed"},"steps":[]}',
        "EvidenceCommand": b'{"command":"bind","condition_ref":null,"expected_assertion_event_seq":null,"expected_project_epoch":0,"fact_id":"origin","new_scope_label":"environment","reason":"record"}',
        "EvidenceEvent": b'{"actor_id":"user:u1","actor_kind":"operator","created_at":"2026-01-01T00:00:00Z","event_seq":1,"payload":{"command":"bind","condition_ref":{"generation":1,"scope_id":"ecs_cccccccccccccccccccccccccccccccc"},"event_seq":1,"expected_assertion_event_seq":null,"fact_id":"origin","knowledge_revision":1,"new_scope_label":"environment","planning_revision":1,"previous_ref":null,"reason":"record","request_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","submission_key_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},"project_id":"p1","type":"evidence.condition.bound"}',
        "PlanDeltaRequest": b'{"basis":{"event_seq":0,"knowledge_revision":0,"planning_revision":0,"snapshot_sha256":"0000000000000000000000000000000000000000000000000000000000000000"},"completion":null,"no_op":{"kind":"work_remains"},"step_updates":[],"steps":[],"sub_goals":[]}',
        "PlanCommit": b'{"acknowledged_decision_event_seq":0,"acknowledged_knowledge_revision":0,"created_goals":{},"created_steps":{},"event_seq":1,"execution_id":"execution","knowledge_revision":0,"outcome":"planned","planning_revision":1,"project":{"bootstrap_enabled":true,"created_at":"2026-01-01T00:00:00Z","decide":null,"id":"p1","project_epoch":0,"status":"active","title":"fixed"}}',
    }
    assert actual == expected


def test_plan_delta_canonicalizes_candidate_pairs_and_list_before_dump() -> None:
    delta = PlanDeltaRequest.model_validate({
        "basis": {"snapshot_sha256": "0" * 64, "knowledge_revision": 0,
                  "planning_revision": 0, "event_seq": 0},
        "no_op": {"kind": "work_remains"},
        "conflict_candidates": [
            _candidate(fact_ids=["z", "a"], reason="second"),
            _candidate(fact_ids=["d", "c"], reason="first"),
        ],
        "candidate_model": {"driver": "mock", "configured_model_id": None},
    }, strict=True)
    assert [candidate.fact_ids for candidate in delta.conflict_candidates] == [
        ["a", "z"], ["c", "d"]
    ]
    dumped = delta.model_dump(mode="json", by_alias=True)
    assert [candidate["fact_ids"] for candidate in dumped["conflict_candidates"]] == [
        ["a", "z"], ["c", "d"]
    ]

    with pytest.raises(ValidationError, match="duplicates"):
        PlanDeltaRequest.model_validate({
            **dumped,
            "conflict_candidates": [
                _candidate(fact_ids=["a", "z"]),
                _candidate(fact_ids=["z", "a"], reason="same pair again"),
            ],
        }, strict=True)


def test_plan_delta_candidate_presence_and_combined_operation_bounds() -> None:
    basis = {"snapshot_sha256": "0" * 64, "knowledge_revision": 0,
             "planning_revision": 0, "event_seq": 0}
    with pytest.raises(ValidationError, match="candidate_model"):
        PlanDeltaRequest.model_validate({
            "basis": basis, "no_op": {"kind": "work_remains"},
            "conflict_candidates": [_candidate()],
        }, strict=True)
    with pytest.raises(ValidationError, match="candidate_model"):
        PlanDeltaRequest.model_validate({
            "basis": basis, "no_op": {"kind": "work_remains"},
            "candidate_model": {"driver": "mock", "configured_model_id": None},
        }, strict=True)

    with pytest.raises(ValidationError, match="64 operations"):
        PlanDeltaRequest.model_validate({
            "basis": basis,
            "steps": [
                {"client_key": f"s{index}", "from": ["f1"], "description": "step"}
                for index in range(57)
            ],
            "conflict_candidates": [
                _candidate(fact_ids=[f"a{index}", f"b{index}"])
                for index in range(8)
            ],
            "candidate_model": {"driver": "mock", "configured_model_id": None},
        }, strict=True)
