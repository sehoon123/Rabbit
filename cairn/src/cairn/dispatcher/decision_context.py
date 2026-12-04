from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
import hashlib
import uuid
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator
import rfc8785
import yaml

from cairn.decision_review import FrozenDecisionReview, has_shadow_decision_review, load_shadow_decision_snapshot
from cairn.dispatcher.decision_context_selection import (
    FINDING_COHORT_DECISION_CONTEXT_POLICY,
    FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY,
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY,
    GROUPED_HISTORY_DECISION_CONTEXT_POLICY,
    LEGACY_SELECTED_DECISION_CONTEXT_POLICY,
    ONDEMAND_HISTORY_DECISION_CONTEXT_POLICY,
    REVIEW_SHEET_DECISION_CONTEXT_POLICY,
    RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
    SELECTED_DECISION_CAPABILITIES,
    DecisionContextPackage,
    DecisionRequiredPrefix,
    SelectedDecisionContextPolicy,
    build_selected_decision_context,
    decision_open_steps,
)
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.server.models import (
    ArtifactEvidenceRef,
    ConditionReasonCode,
    EvidenceConditionHead,
    EvidenceFactAssessment,
    EvidenceFactAssessmentV2,
    EvidenceRelationView,
    EvidenceStepReviewV2,
    EvidenceView,
    EvidenceViewV2,
    Fact,
    Finding,
    Goal,
    Hint,
    ProjectDetail,
    ProjectMeta,
    Step,
)
from cairn.server.step_admission import snapshot_execute_frontier


DECISION_CONTEXT_POLICY = "rabbit:decision-context:full-v1"
# Live recovery accepts only the established policies. V5 has a separate offline checkpoint lane.
DECISION_CONTEXT_POLICIES = frozenset({
    DECISION_CONTEXT_POLICY, LEGACY_SELECTED_DECISION_CONTEXT_POLICY,
    GROUPED_HISTORY_DECISION_CONTEXT_POLICY, ONDEMAND_HISTORY_DECISION_CONTEXT_POLICY,
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY, RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
    FINDING_COHORT_DECISION_CONTEXT_POLICY, FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY,
})
DecisionContextPolicy = Literal["rabbit:decision-context:full-v1", SelectedDecisionContextPolicy]
_IJSON_MAX_INTEGER = 2**53 - 1
_YAML_ESCAPED_BREAKS = frozenset(("\u0085", "\u2028", "\u2029"))
FailureConditionReason = ConditionReasonCode | Literal["condition_unrecorded"]
EvidenceAssessment = EvidenceFactAssessment | EvidenceFactAssessmentV2


class _StrictContextModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class SnapshotRef(_StrictContextModel):
    project_id: str
    project_created_at: str
    execution_id: str
    project_epoch: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    generation: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    knowledge_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    planning_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    event_seq: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    snapshot_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("execution_id")
    @classmethod
    def validate_execution_id(cls, value: str) -> str:
        try:
            parsed = uuid.UUID(value)
        except (AttributeError, ValueError) as exc:
            raise ValueError("execution_id must be a canonical UUID") from exc
        if str(parsed) != value:
            raise ValueError("execution_id must be a canonical UUID")
        return value


class Graph(_StrictContextModel):
    project: ProjectMeta
    goals: list[Goal]
    facts: list[Fact]
    steps: list[Step]
    findings: list[Finding]


class ActiveGoalRef(_StrictContextModel):
    goal_id: str
    parent_goal_id: str | None
    source_fact_ids: list[str]


class OpenStepGroup(_StrictContextModel):
    goal_id: str | None
    step_ids: list[str]


class FailureRef(_StrictContextModel):
    fact_id: str
    condition_reason: FailureConditionReason


class Focus(_StrictContextModel):
    active_goals: list[ActiveGoalRef]
    open_steps_by_goal: list[OpenStepGroup]
    failures: list[FailureRef]


class Inventory(_StrictContextModel):
    goals: list[str]
    facts: list[str]
    steps: list[str]
    findings: list[str]
    hints: list[str]


class FactSourceIndexEntry(_StrictContextModel):
    fact_id: str
    source_fact_ids: list[str]


class ArtifactIndexEntry(_StrictContextModel):
    artifact_id: str
    fact_ids: list[str]
    relation_event_seqs: list[int]


class ContextIndex(_StrictContextModel):
    included: Inventory
    excluded: Inventory
    fact_sources: list[FactSourceIndexEntry]
    artifacts: list[ArtifactIndexEntry]


class DecisionEvidenceV2(_StrictContextModel):
    policy: Literal["rabbit:evidence-current-use:v2"]
    condition_heads: list[EvidenceConditionHead]
    fact_assessments: list[EvidenceFactAssessmentV2]
    step_reviews: list[EvidenceStepReviewV2]
    relations: list[EvidenceRelationView]


DecisionEvidence = Annotated[
    EvidenceView | DecisionEvidenceV2,
    Field(discriminator="policy"),
]


class DecisionContext(_StrictContextModel):
    policy: Literal["rabbit:decision-context:full-v1"]
    snapshot: SnapshotRef
    hints: list[Hint]
    focus: Focus
    evidence: DecisionEvidence | None
    graph: Graph
    index: ContextIndex


@dataclass(frozen=True, slots=True)
class FrozenDecisionSnapshot:
    reference: SnapshotRef
    detail: ProjectDetail
    open_steps: tuple[Step, ...]
    review: FrozenDecisionReview | None = None
    in_progress_steps: tuple[Step, ...] = ()

    @property
    def has_useful_work(self) -> bool:
        return bool(self.open_steps or self.in_progress_steps)


@dataclass(frozen=True, slots=True)
class DecisionContextPin:
    frozen: FrozenDecisionSnapshot
    context: DecisionContext | DecisionContextPackage
    canonical_bytes: bytes
    policy: DecisionContextPolicy
    sha256: str

    def matches(self, policy: object, sha256: object) -> bool:
        return policy == self.policy and sha256 == self.sha256

    def model_package(self) -> DecisionContextPackage:
        if isinstance(self.context, DecisionContextPackage):
            return self.context
        # Full-v1 is a recovery pin; retain its historical selected-v1 staging path.
        return build_selected_decision_context(self.frozen, policy=LEGACY_SELECTED_DECISION_CONTEXT_POLICY)


def _require_unique_ids(rows: list[Any], collection: str) -> None:
    identifiers = [row.id for row in rows]
    if len(identifiers) != len(set(identifiers)):
        raise ValueError(f"duplicate {collection} IDs in Decision snapshot")


def _condition_reason(
    assessment: EvidenceAssessment | None,
) -> FailureConditionReason:
    if assessment is None:
        return "condition_unrecorded"
    if isinstance(assessment, EvidenceFactAssessment):
        return assessment.reason_codes[0]
    return assessment.reason_codes[-1]


def _normalize_finding_data_numbers(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _normalize_finding_data_numbers(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_normalize_finding_data_numbers(item) for item in value]
    if type(value) is not int or -_IJSON_MAX_INTEGER <= value <= _IJSON_MAX_INTEGER:
        return value
    try:
        binary64_value = float(value)
        binary64_token = rfc8785.dumps(binary64_value)
    except (OverflowError, rfc8785.CanonicalizationError):
        return value
    if binary64_token == str(value).encode("ascii"):
        return binary64_value
    return value


def _copy_finding(finding: Finding) -> Finding:
    copied = finding.model_copy(deep=True)
    copied.data = _normalize_finding_data_numbers(copied.data)
    return copied


def _copy_evidence(
    evidence: EvidenceView | EvidenceViewV2 | None,
) -> EvidenceView | DecisionEvidenceV2 | None:
    if evidence is None:
        return None
    if isinstance(evidence, EvidenceView):
        return evidence.model_copy(deep=True)
    return DecisionEvidenceV2(
        policy=evidence.policy,
        condition_heads=[row.model_copy(deep=True) for row in evidence.condition_heads],
        fact_assessments=[
            row.model_copy(deep=True) for row in evidence.fact_assessments
        ],
        step_reviews=[row.model_copy(deep=True) for row in evidence.step_reviews],
        relations=[row.model_copy(deep=True) for row in evidence.relations],
    )


def _load_frozen_decision_snapshot(
    snapshot_bytes: bytes,
    identity: DecisionIdentity,
    *,
    project_id: str,
    project_created_at: str,
    policy: DecisionContextPolicy = DECISION_CONTEXT_POLICY,
) -> FrozenDecisionSnapshot:
    if not isinstance(snapshot_bytes, bytes):
        raise TypeError("snapshot_bytes must be bytes")
    snapshot_sha256 = hashlib.sha256(snapshot_bytes).hexdigest()
    if snapshot_sha256 != identity.snapshot_sha256:
        raise ValueError("Decision snapshot SHA-256 does not match identity")

    review = None
    if policy == REVIEW_SHEET_DECISION_CONTEXT_POLICY:
        snapshot = load_shadow_decision_snapshot(snapshot_bytes)
        review = snapshot.decision_review
        basis = review.basis
        if (
            basis.project_id, basis.project_created_at, basis.execution_id, basis.project_epoch,
            basis.generation, basis.knowledge_revision, basis.planning_revision, basis.basis_seq,
        ) != (
            project_id, project_created_at, identity.execution_id, identity.project_epoch,
            identity.generation, identity.knowledge_revision, identity.planning_revision, identity.event_seq,
        ):
            raise ValueError("frozen review basis does not match Decision identity")
    else:
        if has_shadow_decision_review(snapshot_bytes):
            raise ValueError("cannot downgrade a selected-v5 snapshot")
        snapshot = ProjectDetail.model_validate_json(snapshot_bytes, strict=True)
    if snapshot.project.id != project_id:
        raise ValueError("Decision snapshot project ID does not match")
    if snapshot.project.created_at != project_created_at:
        raise ValueError("Decision snapshot project creation time does not match")
    if snapshot.project.project_epoch != identity.project_epoch:
        raise ValueError("Decision snapshot project epoch does not match identity")

    collections = (
        (snapshot.goals, "Goal"),
        (snapshot.facts, "Fact"),
        (snapshot.steps, "Step"),
        (snapshot.findings, "Finding"),
        (snapshot.hints, "Hint"),
    )
    for rows, name in collections:
        _require_unique_ids(rows, name)

    selected_policy = LEGACY_SELECTED_DECISION_CONTEXT_POLICY if policy == DECISION_CONTEXT_POLICY else policy
    in_progress_steps = (
        tuple(step for step in snapshot_execute_frontier(snapshot, include_in_progress=True) if step.worker is not None)
        if SELECTED_DECISION_CAPABILITIES[selected_policy].runnable_frontier else ()
    )
    return FrozenDecisionSnapshot(
        reference=SnapshotRef(
            project_id=project_id,
            project_created_at=project_created_at,
            execution_id=identity.execution_id,
            project_epoch=identity.project_epoch,
            generation=identity.generation,
            knowledge_revision=identity.knowledge_revision,
            planning_revision=identity.planning_revision,
            event_seq=identity.event_seq,
            snapshot_sha256=snapshot_sha256,
        ),
        detail=snapshot,
        open_steps=decision_open_steps(snapshot, policy=selected_policy),
        review=review,
        in_progress_steps=in_progress_steps,
    )


def build_decision_context(
    snapshot_bytes: bytes,
    identity: DecisionIdentity,
    *,
    project_id: str,
    project_created_at: str,
) -> DecisionContext:
    """Reconstruct the original full-v1 context for legacy consumers."""
    return _build_full_decision_context(_load_frozen_decision_snapshot(
        snapshot_bytes, identity, project_id=project_id, project_created_at=project_created_at,
    ))


def _build_full_decision_context(frozen: FrozenDecisionSnapshot) -> DecisionContext:
    snapshot = frozen.detail
    goals = sorted(
        (row.model_copy(deep=True) for row in snapshot.goals),
        key=lambda row: row.id,
    )
    facts = sorted(
        (row.model_copy(deep=True) for row in snapshot.facts),
        key=lambda row: (row.id != "origin", row.id),
    )
    steps = sorted(
        (row.model_copy(deep=True) for row in snapshot.steps),
        key=lambda row: row.id,
    )
    findings = sorted(
        (_copy_finding(row) for row in snapshot.findings),
        key=lambda row: row.id,
    )
    hints = sorted(
        (row.model_copy(deep=True) for row in snapshot.hints),
        key=lambda row: (row.created_at, row.id),
    )

    active_goals = [
        ActiveGoalRef(
            goal_id=goal.id,
            parent_goal_id=goal.parent_goal_id,
            source_fact_ids=list(goal.from_),
        )
        for goal in goals
        if goal.status == "active"
    ]

    open_step_ids: dict[str | None, list[str]] = defaultdict(list)
    for step in frozen.open_steps:
        open_step_ids[step.goal_id].append(step.id)
    open_steps_by_goal = [
        OpenStepGroup(goal_id=goal_id, step_ids=sorted(open_step_ids[goal_id]))
        for goal_id in sorted(
            open_step_ids,
            key=lambda value: (value is not None, value or ""),
        )
    ]

    assessments = (
        {}
        if snapshot.evidence is None
        else {row.fact_id: row for row in snapshot.evidence.fact_assessments}
    )
    failures = [
        FailureRef(
            fact_id=fact.id,
            condition_reason=_condition_reason(assessments.get(fact.id)),
        )
        for fact in facts
        if fact.kind in {"negative_result", "execution_error"}
    ]
    failures.sort(key=lambda row: row.fact_id)

    included = Inventory(
        goals=sorted(goal.id for goal in goals),
        facts=sorted(fact.id for fact in facts),
        steps=sorted(step.id for step in steps),
        findings=sorted(finding.id for finding in findings),
        hints=sorted(hint.id for hint in hints),
    )
    fact_sources = [
        FactSourceIndexEntry(
            fact_id=fact.id,
            source_fact_ids=sorted(fact.source_fact_ids),
        )
        for fact in sorted(facts, key=lambda row: row.id)
    ]

    artifact_fact_ids: dict[str, set[str]] = defaultdict(set)
    artifact_relation_event_seqs: dict[str, set[int]] = defaultdict(set)
    for fact in facts:
        for artifact_id in fact.artifact_ids:
            artifact_fact_ids[artifact_id].add(fact.id)
    if isinstance(snapshot.evidence, EvidenceViewV2):
        for relation in snapshot.evidence.relations:
            if isinstance(relation.evidence_ref, ArtifactEvidenceRef):
                artifact_relation_event_seqs[relation.evidence_ref.artifact_id].add(
                    relation.audit.event_seq
                )
    artifact_ids = sorted(
        artifact_fact_ids.keys() | artifact_relation_event_seqs.keys()
    )
    artifacts = [
        ArtifactIndexEntry(
            artifact_id=artifact_id,
            fact_ids=sorted(artifact_fact_ids[artifact_id]),
            relation_event_seqs=sorted(
                artifact_relation_event_seqs[artifact_id]
            ),
        )
        for artifact_id in artifact_ids
    ]

    return DecisionContext(
        policy=DECISION_CONTEXT_POLICY,
        snapshot=frozen.reference,
        hints=hints,
        focus=Focus(
            active_goals=active_goals,
            open_steps_by_goal=open_steps_by_goal,
            failures=failures,
        ),
        evidence=_copy_evidence(snapshot.evidence),
        graph=Graph(
            project=snapshot.project.model_copy(deep=True),
            goals=goals,
            facts=facts,
            steps=steps,
            findings=findings,
        ),
        index=ContextIndex(
            included=included,
            excluded=Inventory(goals=[], facts=[], steps=[], findings=[], hints=[]),
            fact_sources=fact_sources,
            artifacts=artifacts,
        ),
    )


def canonical_decision_context_bytes(context: DecisionContext) -> bytes:
    return rfc8785.dumps(context.model_dump(mode="json", by_alias=True))


def derive_decision_context_pin(
    snapshot_bytes: bytes,
    identity: DecisionIdentity,
    *,
    project_id: str,
    project_created_at: str,
    policy: DecisionContextPolicy = DECISION_CONTEXT_POLICY,
    on_required_prefix: Callable[[DecisionRequiredPrefix], None] | None = None,
) -> DecisionContextPin:
    """Derive a live, historical or explicitly offline selected-v5 context pin."""
    if policy != REVIEW_SHEET_DECISION_CONTEXT_POLICY and policy not in DECISION_CONTEXT_POLICIES:
        raise ValueError("unsupported Decision context policy")
    frozen = _load_frozen_decision_snapshot(
        snapshot_bytes,
        identity,
        project_id=project_id,
        project_created_at=project_created_at,
        policy=policy,
    )
    context: DecisionContext | DecisionContextPackage
    if policy == DECISION_CONTEXT_POLICY:
        context = _build_full_decision_context(frozen)
        canonical_bytes = canonical_decision_context_bytes(context)
    else:
        context = build_selected_decision_context(frozen, policy=policy, on_required_prefix=on_required_prefix)
        # The history manifest binds the lookup files by digest without expanding the pin.
        canonical_bytes = rfc8785.dumps({
            name: content.decode("utf-8") for name, content in context.files()
        })
    return DecisionContextPin(
        frozen=frozen,
        context=context,
        canonical_bytes=canonical_bytes,
        policy=policy,
        sha256=hashlib.sha256(canonical_bytes).hexdigest(),
    )


def _canonical_key_order(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _canonical_key_order(value[key])
            for key in sorted(value, key=lambda item: item.encode("utf-16be"))
        }
    if isinstance(value, list):
        return [_canonical_key_order(item) for item in value]
    return value


class _DecisionContextSafeDumper(yaml.SafeDumper):
    pass


def _represent_yaml_string(
    dumper: _DecisionContextSafeDumper,
    value: str,
) -> yaml.nodes.ScalarNode:
    style = '"' if any(character in value for character in _YAML_ESCAPED_BREAKS) else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", value, style=style)


_DecisionContextSafeDumper.add_representer(str, _represent_yaml_string)


def format_decision_context_yaml(context: DecisionContext) -> str:
    data = context.model_dump(mode="json", by_alias=True)
    presentation = {
        key: _canonical_key_order(data[key])
        for key in ("policy", "snapshot", "focus", "evidence", "graph", "index")
    }
    return yaml.dump(
        presentation,
        Dumper=_DecisionContextSafeDumper,
        allow_unicode=True,
        sort_keys=False,
        default_flow_style=False,
        line_break="\n",
    )
