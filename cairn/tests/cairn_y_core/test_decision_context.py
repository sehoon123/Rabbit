from __future__ import annotations

import copy
import hashlib
import json

from pydantic import ValidationError
import pytest
import rfc8785
import yaml

from cairn.dispatcher.decision_context import (
    DECISION_CONTEXT_POLICY,
    DecisionContext,
    DecisionEvidenceV2,
    build_decision_context,
    canonical_decision_context_bytes,
    derive_decision_context_pin,
    format_decision_context_yaml,
)
from cairn.dispatcher.prompting import operator_context
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.server.models import EvidenceView, ProjectDetail


PROJECT_ID = "project-context"
PROJECT_CREATED_AT = "2026-02-03T04:05:06Z"
EXECUTION_ID = "00000000-0000-4000-8000-000000000042"
SCOPE_ID = f"ecs_{'a' * 32}"
GOLDEN_V2_CONTEXT_SHA256 = "73060fb44079e2e7d874141364138f251a74b11a2a36c6dd04e1cfc9b90a5c44"


def _base_detail_data() -> dict:
    return {
        "project": {
            "id": PROJECT_ID,
            "title": "결정 컨텍스트",
            "status": "active",
            "project_epoch": 7,
            "bootstrap_enabled": True,
            "created_at": PROJECT_CREATED_AT,
            "decide": None,
        },
        "facts": [
            {
                "id": "f_other",
                "description": "other side",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "observation",
                "created_at": "2026-02-03T04:06:00Z",
                "source_fact_ids": [],
                "artifact_ids": [],
            },
            {
                "id": "f_infer",
                "description": "multi-source inference",
                "producer_step_id": "s_closed",
                "producer_execution_id": "00000000-0000-4000-8000-000000000099",
                "kind": "inference",
                "created_at": "2026-02-03T04:08:00Z",
                "source_fact_ids": ["origin", "f_error", "dangling-source"],
                "artifact_ids": [],
            },
            {
                "id": "origin",
                "description": "시작",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "observation",
                "created_at": "2026-02-03T04:05:06Z",
                "source_fact_ids": [],
                "artifact_ids": ["artifact-shared"],
            },
            {
                "id": "f_error",
                "description": "execution failed",
                "producer_step_id": "s_closed",
                "producer_execution_id": "00000000-0000-4000-8000-000000000099",
                "kind": "execution_error",
                "created_at": "2026-02-03T04:07:00Z",
                "source_fact_ids": [],
                "artifact_ids": ["artifact-error", "artifact-shared"],
            },
            {
                "id": "f_replacement",
                "description": "corrected observation",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "observation",
                "created_at": "2026-02-03T04:09:00Z",
                "source_fact_ids": [],
                "artifact_ids": [],
            },
            {
                "id": "f_current",
                "description": "negative but currently bound",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "negative_result",
                "created_at": "2026-02-03T04:10:00Z",
                "source_fact_ids": ["origin"],
                "artifact_ids": ["artifact-negative"],
            },
        ],
        "steps": [
            {
                "id": "s_waiting",
                "from": ["origin"],
                "to": None,
                "description": "waiting on active goal",
                "goal_id": "g_child",
                "priority": 2,
                "creator": "planner",
                "worker": None,
                "last_heartbeat_at": None,
                "created_at": "2026-02-03T04:11:00Z",
                "concluded_at": None,
                "abandoned": False,
            },
            {
                "id": "s_closed",
                "from": ["origin", "dangling-step-source"],
                "to": "f_infer",
                "description": "closed work",
                "goal_id": "g_child",
                "priority": 0,
                "creator": "planner",
                "worker": "worker-old",
                "last_heartbeat_at": "2026-02-03T04:12:00Z",
                "created_at": "2026-02-03T04:11:00Z",
                "concluded_at": "2026-02-03T04:13:00Z",
                "abandoned": False,
            },
            {
                "id": "s_unassigned",
                "from": ["dangling-step-source"],
                "to": None,
                "description": "unassigned root work",
                "goal_id": None,
                "priority": 1,
                "creator": "planner",
                "worker": None,
                "last_heartbeat_at": None,
                "created_at": "2026-02-03T04:11:00Z",
                "concluded_at": None,
                "abandoned": False,
            },
            {
                "id": "s_claimed_inactive",
                "from": ["f_other"],
                "to": None,
                "description": "claimed under completed goal",
                "goal_id": "g_completed",
                "priority": 3,
                "creator": "planner",
                "worker": "worker-1",
                "last_heartbeat_at": "2026-02-03T04:14:00Z",
                "created_at": "2026-02-03T04:11:00Z",
                "concluded_at": None,
                "abandoned": False,
            },
            {
                "id": "s_reviewed",
                "from": ["f_infer"],
                "to": None,
                "description": "review inherited evidence",
                "goal_id": "g_parent",
                "priority": 4,
                "creator": "planner",
                "worker": None,
                "last_heartbeat_at": None,
                "created_at": "2026-02-03T04:11:00Z",
                "concluded_at": None,
                "abandoned": False,
            },
            {
                "id": "s_abandoned",
                "from": ["origin"],
                "to": None,
                "description": "abandoned",
                "goal_id": "g_parent",
                "priority": 5,
                "creator": "planner",
                "worker": None,
                "last_heartbeat_at": None,
                "created_at": "2026-02-03T04:11:00Z",
                "concluded_at": None,
                "abandoned": True,
            },
        ],
        "goals": [
            {
                "id": "g_completed",
                "description": "already done",
                "parent_goal_id": "g_parent",
                "status": "completed",
                "priority": 9,
                "created_at": "2026-02-03T04:05:30Z",
                "completed_at": "2026-02-03T04:15:00Z",
                "completion_description": "done",
                "completed_by": "operator",
                "from": ["f_other"],
            },
            {
                "id": "g_child",
                "description": "child goal",
                "parent_goal_id": "g_parent",
                "status": "active",
                "priority": 5,
                "created_at": "2026-02-03T04:05:20Z",
                "completed_at": None,
                "completion_description": None,
                "completed_by": None,
                "from": ["f_infer", "origin", "dangling-goal-source"],
            },
            {
                "id": "g_parent",
                "description": "parent goal",
                "parent_goal_id": None,
                "status": "active",
                "priority": 1,
                "created_at": "2026-02-03T04:05:10Z",
                "completed_at": None,
                "completion_description": None,
                "completed_by": None,
                "from": ["origin"],
            },
        ],
        "findings": [
            {
                "id": "finding-z",
                "title": "Z",
                "description": "structured",
                "severity": "high",
                "kind": "finding",
                "data": {
                    "z": 1,
                    "a": ["preserve", "order"],
                    "condition_history": {"arbitrary": ["finding", "data"]},
                },
                "fact_id": "f_infer",
                "created_at": "2026-02-03T04:16:00Z",
            },
            {
                "id": "finding-a",
                "title": "A",
                "description": "dangling link retained",
                "severity": "info",
                "kind": "note",
                "data": {"unicode": "눈"},
                "fact_id": "missing-fact",
                "created_at": "2026-02-03T04:17:00Z",
            },
        ],
        "hints": [
            {
                "id": "hint-z",
                "content": "같은 시각 두 번째",
                "creator": "operator",
                "created_at": "2026-02-03T04:18:00Z",
            },
            {
                "id": "hint-a",
                "content": "same time first {token}",
                "creator": "operator",
                "created_at": "2026-02-03T04:18:00Z",
            },
            {
                "id": "hint-late",
                "content": "later",
                "creator": "operator",
                "created_at": "2026-02-03T04:19:00Z",
            },
        ],
    }


def _v1_evidence() -> dict:
    ref = {"scope_id": SCOPE_ID, "generation": 1}
    bound_audit = {
        "event_seq": 1,
        "event_type": "evidence.condition.bound",
        "actor_id": "user:operator",
        "actor_kind": "operator",
        "created_at": "2026-02-03T04:20:00Z",
    }
    retracted_audit = {
        **bound_audit,
        "event_seq": 2,
        "event_type": "evidence.condition.retracted",
    }
    return {
        "policy": "rabbit:evidence-current-use:v1",
        "condition_heads": [
            {
                "condition_ref": ref,
                "scope_label": "environment",
                "version_event": bound_audit,
            }
        ],
        "fact_assessments": [
            {
                "fact_id": "f_current",
                "status": "usable",
                "reason_codes": ["current_generation_match"],
                "bound_ref": ref,
                "current_ref": ref,
                "assertion_event": bound_audit,
                "review": None,
            },
            {
                "fact_id": "f_error",
                "status": "condition_unrecorded",
                "reason_codes": ["condition_retracted"],
                "bound_ref": ref,
                "current_ref": ref,
                "assertion_event": retracted_audit,
                "review": {
                    "reason_code": "explicit_retraction",
                    "root_fact_id": "f_error",
                    "path_fact_ids": ["f_error"],
                },
            },
        ],
        "step_reviews": [],
    }


def _v2_evidence() -> dict:
    ref = {"scope_id": SCOPE_ID, "generation": 1}
    bind_audit = {
        "event_seq": 1,
        "event_type": "evidence.condition.bound",
        "actor_id": "user:operator",
        "actor_kind": "operator",
        "created_at": "2026-02-03T04:20:00Z",
    }
    advance_audit = {
        **bind_audit,
        "event_seq": 5,
        "event_type": "evidence.condition.advanced",
    }

    def assessment(
        fact_id: str,
        *,
        status: str = "condition_unrecorded",
        reasons: list[str] | None = None,
        review: dict | None = None,
        bound: bool = False,
    ) -> dict:
        return {
            "fact_id": fact_id,
            "status": status,
            "reason_codes": reasons or ["condition_never_bound"],
            "bound_ref": ref if bound else None,
            "current_ref": ref if bound else None,
            "assertion_event": bind_audit if bound else None,
            "review": review,
        }

    confirmed = lambda fact_id: {
        "reason_code": "confirmed_conflict",
        "root_fact_id": fact_id,
        "path_fact_ids": [fact_id],
    }
    superseded = {
        "reason_code": "superseded",
        "root_fact_id": "f_error",
        "path_fact_ids": ["f_error"],
    }
    assessments = [
        assessment(
            "f_current",
            status="conflicted",
            reasons=[
                "confirmed_conflict",
                "conflict_candidate",
                "bound_generation_stale",
            ],
            review=confirmed("f_current"),
            bound=True,
        ),
        assessment(
            "f_error",
            status="superseded",
            reasons=["superseded", "condition_never_bound"],
            review=superseded,
        ),
        assessment(
            "f_infer",
            review={
                "reason_code": "superseded",
                "root_fact_id": "f_error",
                "path_fact_ids": ["f_error", "f_infer"],
            },
        ),
        assessment(
            "f_other",
            status="conflicted",
            reasons=[
                "confirmed_conflict",
                "conflict_candidate",
                "condition_never_bound",
            ],
            review=confirmed("f_other"),
        ),
        assessment("f_replacement"),
        assessment("origin"),
    ]
    assessments[0]["current_ref"] = {"scope_id": SCOPE_ID, "generation": 2}
    return {
        "policy": "rabbit:evidence-current-use:v2",
        "condition_heads": [
            {
                "condition_ref": {"scope_id": SCOPE_ID, "generation": 2},
                "scope_label": "frozen nonempty witness",
                "version_event": advance_audit,
            }
        ],
        "fact_assessments": assessments,
        "step_reviews": [
            {
                "step_id": "s_reviewed",
                "from_fact_id": "f_infer",
                "reason_code": "from_fact_needs_review",
                "cause": assessments[2]["review"],
            }
        ],
        "relations": [
            {
                "command": "conflict_candidate",
                "fact_ids": ["f_current", "f_other"],
                "evidence_ref": {
                    "kind": "artifact",
                    "artifact_id": "artifact-relation-only",
                },
                "reason": "candidate",
                "audit": {
                    "event_seq": 2,
                    "event_type": "evidence.relation.conflict_candidate",
                    "actor_id": "user:operator",
                    "actor_kind": "operator",
                    "authority": "operator_report",
                    "created_at": "2026-02-03T04:21:00Z",
                },
            },
            {
                "command": "confirm_conflict",
                "fact_ids": ["f_current", "f_other"],
                "candidate_event_seq": 2,
                "evidence_ref": {"kind": "fact", "fact_id": "f_current"},
                "reason": "confirmed",
                "audit": {
                    "event_seq": 3,
                    "event_type": "evidence.relation.conflict_confirmed",
                    "actor_id": "user:operator",
                    "actor_kind": "operator",
                    "authority": "operator_confirmation",
                    "created_at": "2026-02-03T04:22:00Z",
                },
            },
            {
                "command": "supersedes",
                "replaced_fact_id": "f_error",
                "replacement_fact_id": "f_replacement",
                "evidence_ref": {
                    "kind": "artifact",
                    "artifact_id": "artifact-correction-only",
                },
                "reason": "corrected",
                "audit": {
                    "event_seq": 4,
                    "event_type": "evidence.relation.supersedes",
                    "actor_id": "user:operator",
                    "actor_kind": "operator",
                    "authority": "operator_correction",
                    "created_at": "2026-02-03T04:23:00Z",
                },
            },
        ],
        "condition_history": [
            {
                "command": "bind",
                "event_seq": 1,
                "fact_id": "f_current",
                "condition_ref": ref,
                "creates_scope": True,
                "expected_assertion_event_seq": None,
            },
            {
                "command": "advance",
                "event_seq": 5,
                "condition_ref": {"scope_id": SCOPE_ID, "generation": 2},
            },
        ],
    }


def _detail(evidence_kind: str | None) -> ProjectDetail:
    data = _base_detail_data()
    if evidence_kind == "v1":
        data["evidence"] = _v1_evidence()
    elif evidence_kind == "v2":
        data["evidence"] = _v2_evidence()
    return ProjectDetail.model_validate(data, strict=True)


def _snapshot(detail: ProjectDetail) -> bytes:
    return rfc8785.dumps(detail.model_dump(mode="json", by_alias=True))


def test_project_detail_accepts_old_snapshot_and_preserves_empty_serialization() -> None:
    old_snapshot = rfc8785.dumps(_base_detail_data())

    detail = ProjectDetail.model_validate_json(old_snapshot, strict=True)

    assert detail.reconciliation_required_step_ids == []
    assert rfc8785.dumps(detail.model_dump(mode="json", by_alias=True)) == old_snapshot


@pytest.mark.parametrize(
    "step_ids",
    [
        ["s_waiting", "s_reviewed"],
        ["s_reviewed", "s_reviewed"],
        ["missing-step"],
    ],
    ids=["unsorted", "duplicate", "missing"],
)
def test_project_detail_rejects_invalid_reconciliation_required_step_ids(
    step_ids: list[str],
) -> None:
    data = _base_detail_data()
    data["reconciliation_required_step_ids"] = step_ids

    with pytest.raises(ValidationError, match="reconciliation-required Step"):
        ProjectDetail.model_validate(data, strict=True)


def _identity(snapshot: bytes, **changes) -> DecisionIdentity:
    values = {
        "execution_id": EXECUTION_ID,
        "project_epoch": 7,
        "generation": 3,
        "lease_expires_at": "2026-02-03T05:00:00Z",
        "knowledge_revision": 11,
        "planning_revision": 12,
        "event_seq": 13,
        "snapshot_sha256": hashlib.sha256(snapshot).hexdigest(),
    }
    values.update(changes)
    return DecisionIdentity(**values)


def _build(evidence_kind: str | None = "v2"):
    detail = _detail(evidence_kind)
    snapshot = _snapshot(detail)
    return detail, snapshot, build_decision_context(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )


@pytest.mark.parametrize("evidence_kind", [None, "v1", "v2"])
def test_builds_rich_no_evidence_v1_and_v2_contexts(evidence_kind: str | None) -> None:
    detail, _, context = _build(evidence_kind)

    assert context.policy == DECISION_CONTEXT_POLICY
    assert context.evidence is None if evidence_kind is None else context.evidence is not None
    if evidence_kind == "v1":
        assert isinstance(context.evidence, EvidenceView)
        assert context.evidence == detail.evidence
    elif evidence_kind == "v2":
        assert isinstance(context.evidence, DecisionEvidenceV2)
        assert context.evidence.policy == "rabbit:evidence-current-use:v2"
        assert [row.command for row in context.evidence.relations] == [
            "conflict_candidate",
            "confirm_conflict",
            "supersedes",
        ]
        assert not hasattr(context.evidence, "condition_history")

    assert [row.id for row in context.graph.facts] == [
        "origin",
        "f_current",
        "f_error",
        "f_infer",
        "f_other",
        "f_replacement",
    ]
    assert [row.id for row in context.graph.goals] == [
        "g_child",
        "g_completed",
        "g_parent",
    ]
    assert [row.id for row in context.graph.steps] == sorted(row.id for row in detail.steps)
    assert [row.id for row in context.graph.findings] == ["finding-a", "finding-z"]
    assert [row.id for row in context.hints] == ["hint-a", "hint-z", "hint-late"]


@pytest.mark.parametrize(
    ("evidence_kind", "expected_reasons"),
    [
        (None, ["condition_unrecorded", "condition_unrecorded"]),
        ("v1", ["current_generation_match", "condition_retracted"]),
        ("v2", ["bound_generation_stale", "condition_never_bound"]),
    ],
)
def test_focus_uses_direct_condition_reasons_and_retains_all_open_steps(
    evidence_kind: str | None,
    expected_reasons: list[str],
) -> None:
    _, _, context = _build(evidence_kind)

    assert [row.model_dump() for row in context.focus.active_goals] == [
        {
            "goal_id": "g_child",
            "parent_goal_id": "g_parent",
            "source_fact_ids": ["f_infer", "origin", "dangling-goal-source"],
        },
        {
            "goal_id": "g_parent",
            "parent_goal_id": None,
            "source_fact_ids": ["origin"],
        },
    ]
    assert [row.model_dump() for row in context.focus.open_steps_by_goal] == [
        {"goal_id": None, "step_ids": ["s_unassigned"]},
        {"goal_id": "g_child", "step_ids": ["s_waiting"]},
        {"goal_id": "g_completed", "step_ids": ["s_claimed_inactive"]},
        {"goal_id": "g_parent", "step_ids": ["s_reviewed"]},
    ]
    assert [row.fact_id for row in context.focus.failures] == ["f_current", "f_error"]
    assert [row.condition_reason for row in context.focus.failures] == expected_reasons
    if evidence_kind == "v2":
        current_assessment = next(
            row for row in context.evidence.fact_assessments if row.fact_id == "f_current"
        )
        assert current_assessment.status == "conflicted"
        assert context.focus.failures[0].condition_reason == "bound_generation_stale"


def test_quarantined_step_remains_in_graph_and_index_but_not_focus() -> None:
    data = _base_detail_data()
    data["reconciliation_required_step_ids"] = ["s_waiting"]
    detail = ProjectDetail.model_validate(data, strict=True)
    snapshot = _snapshot(detail)

    context = build_decision_context(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )

    assert "s_waiting" in {step.id for step in context.graph.steps}
    assert "s_waiting" in context.index.included.steps
    assert "s_waiting" not in {
        step_id
        for group in context.focus.open_steps_by_goal
        for step_id in group.step_ids
    }


def test_derived_pin_returns_context_bytes_digest_and_exact_match_semantics() -> None:
    detail = _detail("v2")
    snapshot = _snapshot(detail)

    pin = derive_decision_context_pin(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )

    assert isinstance(pin.context, DecisionContext)
    assert pin.canonical_bytes == canonical_decision_context_bytes(pin.context)
    assert pin.policy == DECISION_CONTEXT_POLICY == pin.context.policy
    assert pin.sha256 == hashlib.sha256(pin.canonical_bytes).hexdigest()
    assert pin.matches(pin.policy, pin.sha256)
    assert not pin.matches("rabbit:decision-context:other", pin.sha256)
    assert not pin.matches(pin.policy, "0" * 64)


def test_index_is_exhaustive_sorted_and_does_not_invent_dangling_objects() -> None:
    _, _, context = _build()

    included = context.index.included.model_dump()
    assert included == {
        "goals": ["g_child", "g_completed", "g_parent"],
        "facts": [
            "f_current",
            "f_error",
            "f_infer",
            "f_other",
            "f_replacement",
            "origin",
        ],
        "steps": [
            "s_abandoned",
            "s_claimed_inactive",
            "s_closed",
            "s_reviewed",
            "s_unassigned",
            "s_waiting",
        ],
        "findings": ["finding-a", "finding-z"],
        "hints": ["hint-a", "hint-late", "hint-z"],
    }
    assert context.index.excluded.model_dump() == {
        name: [] for name in ("goals", "facts", "steps", "findings", "hints")
    }
    assert PROJECT_ID not in {
        identifier for identifiers in included.values() for identifier in identifiers
    }

    sources = {
        row.fact_id: row.source_fact_ids for row in context.index.fact_sources
    }
    assert list(sources) == sorted(sources)
    assert sources["f_infer"] == ["dangling-source", "f_error", "origin"]
    assert "dangling-source" not in included["facts"]
    assert "missing-fact" not in included["facts"]

    assert [row.model_dump() for row in context.index.artifacts] == [
        {
            "artifact_id": "artifact-correction-only",
            "fact_ids": [],
            "relation_event_seqs": [4],
        },
        {
            "artifact_id": "artifact-error",
            "fact_ids": ["f_error"],
            "relation_event_seqs": [],
        },
        {
            "artifact_id": "artifact-negative",
            "fact_ids": ["f_current"],
            "relation_event_seqs": [],
        },
        {
            "artifact_id": "artifact-relation-only",
            "fact_ids": [],
            "relation_event_seqs": [2],
        },
        {
            "artifact_id": "artifact-shared",
            "fact_ids": ["f_error", "origin"],
            "relation_event_seqs": [],
        },
    ]
    assert "f_current" not in [row.artifact_id for row in context.index.artifacts]


def test_repeated_builds_are_complete_and_publicly_isolated() -> None:
    snapshot = _snapshot(_detail("v2"))
    source_bytes = bytes(snapshot)
    parsed_source = ProjectDetail.model_validate_json(snapshot, strict=True)
    first = build_decision_context(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )
    second = build_decision_context(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )

    assert first.graph.project.model_dump(mode="json", by_alias=True) == (
        parsed_source.project.model_dump(mode="json", by_alias=True)
    )
    for collection in ("goals", "facts", "steps", "findings"):
        expected_rows = {
            row.id: row.model_dump(mode="json", by_alias=True)
            for row in getattr(parsed_source, collection)
        }
        actual_rows = {
            row.id: row.model_dump(mode="json", by_alias=True)
            for row in getattr(first.graph, collection)
        }
        assert actual_rows == expected_rows
    assert {
        row.id: row.model_dump(mode="json", by_alias=True)
        for row in first.hints
    } == {
        row.id: row.model_dump(mode="json", by_alias=True)
        for row in parsed_source.hints
    }
    expected_evidence = parsed_source.evidence.model_dump(mode="json", by_alias=True)
    expected_evidence.pop("condition_history")
    assert first.evidence.model_dump(mode="json", by_alias=True) == expected_evidence
    assert first == second

    second_before = canonical_decision_context_bytes(second)
    first.graph.facts[0].source_fact_ids.append("first-build-only")
    first.graph.findings[0].data["first-build-only"] = True
    first.hints[0].content = "changed first build"
    first.evidence.fact_assessments[0].reason_codes.append("condition_never_bound")

    assert canonical_decision_context_bytes(second) == second_before
    assert snapshot == source_bytes


def test_canonical_context_binds_witness_but_yaml_omits_hints_and_witness() -> None:
    _, snapshot, context = _build()
    canonical = canonical_decision_context_bytes(context)
    presentation = format_decision_context_yaml(context)
    parsed_canonical = json.loads(canonical)
    parsed_snapshot = json.loads(snapshot)
    parsed_yaml = yaml.safe_load(presentation)
    operator_section = operator_context(context)
    operator_hints, operator_end = json.JSONDecoder().raw_decode(
        operator_section[operator_section.index("["):]
    )

    assert hashlib.sha256(canonical).hexdigest() == GOLDEN_V2_CONTEXT_SHA256
    assert canonical == rfc8785.dumps(
        context.model_dump(mode="json", by_alias=True)
    )
    assert not canonical.endswith(b"\n")
    assert "hints" in parsed_canonical
    assert "condition_history" not in parsed_canonical["evidence"]
    canonical_findings = {
        row["id"]: row for row in parsed_canonical["graph"]["findings"]
    }
    assert canonical_findings["finding-z"]["data"]["condition_history"] == {
        "arbitrary": ["finding", "data"]
    }
    assert parsed_snapshot["evidence"]["condition_heads"][0]["scope_label"] == (
        "frozen nonempty witness"
    )
    assert "condition_history" in parsed_snapshot["evidence"]
    assert context.snapshot.snapshot_sha256 == hashlib.sha256(snapshot).hexdigest()
    assert operator_section[operator_section.index("[") + operator_end:].strip() == ""
    assert operator_hints == [
        row.model_dump(mode="json", by_alias=True) for row in context.hints
    ]
    assert all(
        set(row) == {"id", "content", "creator", "created_at"}
        for row in operator_hints
    )

    assert list(parsed_yaml) == ["policy", "snapshot", "focus", "evidence", "graph", "index"]
    assert "hints" not in parsed_yaml
    assert parsed_yaml["index"]["included"]["hints"] == [
        "hint-a",
        "hint-late",
        "hint-z",
    ]
    assert "condition_history" not in parsed_yaml["evidence"]
    yaml_findings = {row["id"]: row for row in parsed_yaml["graph"]["findings"]}
    assert yaml_findings["finding-z"]["data"]["condition_history"] == {
        "arbitrary": ["finding", "data"]
    }
    assert "같은 시각" not in presentation
    assert "눈" in presentation
    assert "\r" not in presentation


def test_finding_data_exact_binary64_integer_token_stays_canonicalizable() -> None:
    detail = _detail(None)
    detail.findings[0].data = {
        "nested": [
            {
                "value": 9007199254740992.0,
                "safe": 9007199254740991,
                "boolean": True,
            }
        ],
        "9007199254740992": "numeric-looking key",
    }
    snapshot = _snapshot(detail)
    source_bytes = bytes(snapshot)
    parsed_snapshot = ProjectDetail.model_validate_json(snapshot, strict=True)
    parsed_values = parsed_snapshot.findings[0].data["nested"][0]
    assert type(parsed_values["value"]) is int

    context = build_decision_context(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )
    canonical = canonical_decision_context_bytes(context)
    finding = next(row for row in context.graph.findings if row.id == "finding-z")
    normalized_values = finding.data["nested"][0]

    assert type(normalized_values["value"]) is float
    assert type(normalized_values["safe"]) is int
    assert type(normalized_values["boolean"]) is bool
    assert finding.data["9007199254740992"] == "numeric-looking key"
    assert b'"value":9007199254740992' in snapshot
    assert b'"value":9007199254740992' in canonical
    assert snapshot == source_bytes
    assert context.snapshot.snapshot_sha256 == hashlib.sha256(source_bytes).hexdigest()


def test_finding_data_precision_losing_integer_is_not_normalized() -> None:
    detail = _detail(None)
    detail.findings[0].data = {"value": 9007199254740992.0}
    frozen = _snapshot(detail)
    snapshot = frozen.replace(
        b'"value":9007199254740992',
        b'"value":9007199254740993',
    )
    assert snapshot != frozen

    context = build_decision_context(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )
    finding = next(row for row in context.graph.findings if row.id == "finding-z")

    assert type(finding.data["value"]) is int
    assert finding.data["value"] == 9007199254740993
    assert context.snapshot.snapshot_sha256 == hashlib.sha256(snapshot).hexdigest()
    with pytest.raises(rfc8785.IntegerDomainError):
        canonical_decision_context_bytes(context)


def test_yaml_round_trips_escaped_unicode_breaks_in_keys_and_values() -> None:
    detail = _detail(None)
    special_data = {
        f"key-{character}-end": f"value-{character}-end"
        for character in ("\u0085", "\u2028", "\u2029")
    }
    special_data["한국어 키"] = "일반 한국어 값"
    detail.findings[0].data = special_data
    snapshot = _snapshot(detail)
    context = build_decision_context(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )

    presentation = format_decision_context_yaml(context)
    parsed = yaml.safe_load(presentation)
    parsed_findings = {row["id"]: row for row in parsed["graph"]["findings"]}

    assert parsed_findings["finding-z"]["data"] == special_data
    assert all(character not in presentation for character in ("\u0085", "\u2028", "\u2029"))
    assert "한국어 키" in presentation
    assert "일반 한국어 값" in presentation


def test_context_is_invariant_to_lease_only_identity_refresh() -> None:
    detail = _detail("v2")
    snapshot = _snapshot(detail)
    first = build_decision_context(
        snapshot,
        _identity(snapshot, lease_expires_at="2026-02-03T05:00:00Z"),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )
    refreshed = build_decision_context(
        snapshot,
        _identity(snapshot, lease_expires_at="2099-12-31T23:59:59Z"),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )

    assert first == refreshed
    assert canonical_decision_context_bytes(first) == canonical_decision_context_bytes(refreshed)
    assert "lease_expires_at" not in first.snapshot.model_dump()


@pytest.mark.parametrize(
    ("identity_changes", "project_id", "created_at", "match"),
    [
        ({"snapshot_sha256": "0" * 64}, PROJECT_ID, PROJECT_CREATED_AT, "SHA-256"),
        ({}, "wrong-project", PROJECT_CREATED_AT, "project ID"),
        ({}, PROJECT_ID, "2020-01-01T00:00:00Z", "creation time"),
        ({"project_epoch": 8}, PROJECT_ID, PROJECT_CREATED_AT, "epoch"),
    ],
)
def test_rejects_mismatched_snapshot_authority(
    identity_changes: dict,
    project_id: str,
    created_at: str,
    match: str,
) -> None:
    snapshot = _snapshot(_detail("v2"))
    with pytest.raises(ValueError, match=match):
        build_decision_context(
            snapshot,
            _identity(snapshot, **identity_changes),
            project_id=project_id,
            project_created_at=created_at,
        )


def test_accepts_strict_canonical_input_that_omits_defaulted_fields() -> None:
    data = _base_detail_data()
    fact = data["facts"][0]
    for field in (
        "producer_step_id",
        "producer_execution_id",
        "kind",
        "source_fact_ids",
        "artifact_ids",
    ):
        fact.pop(field)
    snapshot = rfc8785.dumps(data)

    context = build_decision_context(
        snapshot,
        _identity(snapshot),
        project_id=PROJECT_ID,
        project_created_at=PROJECT_CREATED_AT,
    )

    parsed_fact = next(row for row in context.graph.facts if row.id == "f_other")
    assert parsed_fact.producer_step_id is None
    assert parsed_fact.producer_execution_id is None
    assert parsed_fact.kind == "observation"
    assert parsed_fact.source_fact_ids == []
    assert parsed_fact.artifact_ids == []
    assert context.snapshot.snapshot_sha256 == hashlib.sha256(snapshot).hexdigest()
    assert _snapshot(ProjectDetail.model_validate_json(snapshot, strict=True)) != snapshot


@pytest.mark.parametrize(
    "collection",
    ["goals", "facts", "steps", "findings", "hints"],
)
def test_rejects_duplicate_ids_within_each_entity_collection(collection: str) -> None:
    data = _base_detail_data()
    data[collection].append(copy.deepcopy(data[collection][0]))
    snapshot = rfc8785.dumps(data)

    with pytest.raises(ValueError, match="duplicate"):
        build_decision_context(
            snapshot,
            _identity(snapshot),
            project_id=PROJECT_ID,
            project_created_at=PROJECT_CREATED_AT,
        )


def test_rejects_validly_hashed_invalid_condition_witness() -> None:
    data = _base_detail_data()
    evidence = _v2_evidence()
    evidence["condition_history"][0]["event_seq"] = 9
    data["evidence"] = evidence
    snapshot = rfc8785.dumps(data)

    with pytest.raises(ValidationError):
        build_decision_context(
            snapshot,
            _identity(snapshot),
            project_id=PROJECT_ID,
            project_created_at=PROJECT_CREATED_AT,
        )


def test_new_context_dtos_forbid_extra_fields() -> None:
    _, _, context = _build()
    data = context.model_dump(mode="json", by_alias=True)
    data["unexpected"] = True
    with pytest.raises(ValidationError):
        DecisionContext.model_validate(data, strict=True)
