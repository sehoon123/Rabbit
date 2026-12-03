"""Typed inputs and immutable snapshot member for offline evidence review."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
import hashlib
import json
from typing import Annotated, Final, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_serializer, model_validator
import rfc8785

from cairn.context_capacity import (
    MAX_DECISION_CONTEXT_UTF8_BYTES,
    MAX_DECISION_RETRIEVAL_UTF8_BYTES,
    MAX_DECISION_REVIEW_HISTORY_INITIAL_UTF8_BYTES,
    MAX_DECISION_REVIEW_UTF8_BYTES,
    REVIEW_SHEET_DECISION_CONTEXT_POLICY,
)
from cairn.server.models import ConditionRef, ProjectDetail
from cairn.server.project_review_pause_intake import NoProgressCode, ResumeCondition, _RESUME_ON

EVIDENCE_REVIEW_CONTRACT: Final[Literal["evidence-review-v1"]] = "evidence-review-v1"
DECISION_REVIEW_PROMPT = "decide.v5.md"
DECISION_REVIEW_SNAPSHOT_MEMBER = "decision_review"
MAX_REVIEW_ATTEMPTS = 4
MAX_REVIEW_CARDS = 3


def _utc_second(value: str) -> str:
    if len(value) != 20 or datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").isoformat() + "Z" != value:
        raise ValueError("expected canonical UTC seconds")
    return value


def _short_text(value: str, limit: int) -> str:
    if not value.strip() or len(value.encode("utf-8")) > limit or any(ord(c) < 32 or 127 <= ord(c) < 160 for c in value):
        raise ValueError("invalid bounded review text")
    return value


ReviewCounter = Annotated[int, Field(ge=0, le=2**53 - 1)]
ReviewInstant = Annotated[str, AfterValidator(_utc_second)]
ReviewId = Annotated[str, AfterValidator(lambda value: _short_text(value, 256))]
ReviewHandle = Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]{1,64}$")]
ReviewText = Annotated[str, AfterValidator(lambda value: _short_text(value, 512))]
ReviewDigest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
ReviewExecutionId = Annotated[str, Field(pattern=r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")]
ReviewAnchorKind = Literal["activation", "verified_progress", "coverage_start"]
ReviewStrategy = Literal["read_field", "cross_record"]
ReviewRelation = Literal["first", "different_class", "changed_input"]
ReviewPromptGroup = Literal["default", "mock"]


class _ReviewModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True, revalidate_instances="always")


class ReviewResourcePin(_ReviewModel):
    policy: Literal["rabbit:decision-context:selected-v5"] = REVIEW_SHEET_DECISION_CONTEXT_POLICY
    contract: Literal["evidence-review-v1"] = EVIDENCE_REVIEW_CONTRACT
    prompt_group: ReviewPromptGroup
    prompt_sha256: ReviewDigest
    contract_sha256: ReviewDigest
    max_steps: ReviewCounter
    main_utf8_bytes: ReviewCounter = MAX_DECISION_CONTEXT_UTF8_BYTES
    retrieval_utf8_bytes: ReviewCounter = MAX_DECISION_RETRIEVAL_UTF8_BYTES
    review_utf8_bytes: ReviewCounter = MAX_DECISION_REVIEW_UTF8_BYTES
    history_initial_utf8_bytes: ReviewCounter = MAX_DECISION_REVIEW_HISTORY_INITIAL_UTF8_BYTES

    @model_validator(mode="after")
    def check_versioned_limits(self) -> ReviewResourcePin:
        if (self.main_utf8_bytes, self.retrieval_utf8_bytes, self.review_utf8_bytes, self.history_initial_utf8_bytes) != (
            MAX_DECISION_CONTEXT_UTF8_BYTES, MAX_DECISION_RETRIEVAL_UTF8_BYTES,
            MAX_DECISION_REVIEW_UTF8_BYTES, MAX_DECISION_REVIEW_HISTORY_INITIAL_UTF8_BYTES,
        ):
            raise ValueError("selected-v5 pin has different byte limits")
        return self

    @classmethod
    def from_resources(
        cls, *, prompt_group: ReviewPromptGroup, max_steps: int, prompt: bytes, contract: bytes,
    ) -> ReviewResourcePin:
        if type(prompt) is not bytes or type(contract) is not bytes or not prompt or not contract:
            raise ValueError("missing evidence review resource bytes")
        return cls(
            prompt_group=prompt_group, max_steps=max_steps,
            prompt_sha256=hashlib.sha256(prompt).hexdigest(), contract_sha256=hashlib.sha256(contract).hexdigest(),
        )

    def read_prompt(self, read_resource: Callable[[str, str], bytes], *, contract: bytes) -> bytes:
        prompt = read_resource(self.prompt_group, DECISION_REVIEW_PROMPT)
        if self != self.from_resources(
            prompt_group=self.prompt_group, max_steps=self.max_steps, prompt=prompt, contract=contract,
        ):
            raise ValueError("frozen evidence review resource digest mismatch")
        return prompt


class ReviewClaimBasis(_ReviewModel):
    project_id: ReviewId
    project_created_at: ReviewInstant
    execution_id: ReviewExecutionId
    project_epoch: ReviewCounter
    generation: Annotated[ReviewCounter, Field(ge=1)]
    knowledge_revision: ReviewCounter
    planning_revision: ReviewCounter
    basis_seq: ReviewCounter
    as_of: ReviewInstant


class ReviewAnchor(_ReviewModel):
    kind: ReviewAnchorKind
    event_seq: ReviewCounter
    at: ReviewInstant


class ReviewWindow(_ReviewModel):
    basis_seq: ReviewCounter
    as_of: ReviewInstant
    root_goal_id: ReviewId
    anchor_kind: ReviewAnchorKind
    anchor_seq: ReviewCounter
    anchor_at: ReviewInstant
    attempts_since: ReviewCounter

    @model_validator(mode="after")
    def check_order(self) -> ReviewWindow:
        if self.anchor_seq > self.basis_seq or self.anchor_at > self.as_of:
            raise ValueError("review anchor is outside the frozen basis")
        return self


class ReviewConclusion(_ReviewModel):
    """Attested normal step.finished linkage, not an inference from closed Steps or Facts."""

    step_id: ReviewId
    fact_id: ReviewId
    execution_id: ReviewExecutionId
    event_seq: Annotated[ReviewCounter, Field(ge=1)]
    strategy_class: ReviewStrategy | Literal["unclassified"]
    takeaway_ref: ReviewHandle = "not_recorded"
    takeaway: ReviewText | None = None
    recorded_goal_id: ReviewId | None = None
    recorded_root_goal_id: ReviewId | None = None

    @model_validator(mode="after")
    def check_attestation(self) -> ReviewConclusion:
        if (self.takeaway_ref == "not_recorded") != (self.takeaway is None):
            raise ValueError("takeaway requires an attested meaning and a row-scoped reference")
        if (self.recorded_goal_id is None) != (self.recorded_root_goal_id is None):
            raise ValueError("historical attribution requires both the goal and the root")
        return self

    @model_serializer(mode="wrap")
    def omit_absent_attribution(self, handler):
        data = handler(self)
        if self.recorded_goal_id is None:
            data.pop("recorded_goal_id", None)
            data.pop("recorded_root_goal_id", None)
        return data


class ReviewCases(_ReviewModel):
    expect_case: ReviewHandle
    falsify_case: ReviewHandle
    unknown_case: ReviewHandle

    @model_validator(mode="after")
    def check_distinct(self) -> ReviewCases:
        if len({self.expect_case, self.falsify_case, self.unknown_case}) != 3:
            raise ValueError("review case handles must be distinct")
        return self


class ReviewCard(_ReviewModel):
    model_config = ConfigDict(populate_by_name=True)

    card_ref: ReviewHandle
    goal_id: ReviewId
    sources: Annotated[tuple[ReviewId, ...], Field(min_length=1)] = Field(alias="from")
    description: ReviewText
    strategy_class: ReviewStrategy
    cases: ReviewCases
    relation: ReviewRelation
    prior_step_id: ReviewId | None = None
    change_ref: ReviewHandle | None = None
    test_key: Annotated[str, Field(max_length=64, pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$")]
    test_question: ReviewText
    test_method: ReviewText | None = None
    test_condition_fact_ids: Annotated[tuple[Annotated[str, AfterValidator(lambda v: _short_text(v, 128))], ...], Field(max_length=8)]

    @model_validator(mode="after")
    def check_relation_and_sources(self) -> ReviewCard:
        if (self.prior_step_id is not None) != (self.relation != "first") or (
            (self.change_ref is not None) != (self.relation == "changed_input")
        ):
            raise ValueError("designated review relation has different prior/change references")
        if self.sources != tuple(sorted(set(self.sources))) or self.test_condition_fact_ids != tuple(
            sorted(set(self.test_condition_fact_ids))
        ):
            raise ValueError("review card Fact IDs must be canonical sets")
        return self

    @model_serializer(mode="wrap")
    def omit_absent_fields(self, handler):
        return {key: value for key, value in handler(self).items() if value is not None}


class ReviewOperand(_ReviewModel):
    fact_id: ReviewId
    artifact_id: ReviewId
    content_sha256: ReviewDigest
    provenance_ref: ReviewHandle
    field: ReviewText


class ReviewPredicate(_ReviewModel):
    operator: Literal["equals", "fields_equal"]
    value: ReviewText | None

    @model_validator(mode="after")
    def check_operator(self) -> ReviewPredicate:
        if (self.value is not None) != (self.operator == "equals"):
            raise ValueError("review predicate value does not match comparison")
        return self


class ReviewCaseMeanings(_ReviewModel):
    expect_case: ReviewText
    falsify_case: ReviewText
    unknown_case: ReviewText


class ReviewInputChange(_ReviewModel):
    change_ref: ReviewHandle
    event_seq: ReviewCounter
    fact_id: ReviewId
    description: ReviewText


class ReviewCriterion(_ReviewModel):
    criterion_ref: ReviewHandle
    criterion_id: ReviewId


class ReviewCardBinding(_ReviewModel):
    criterion_ref: ReviewHandle
    subject_ref: ReviewHandle
    slot_ref: ReviewHandle
    subject_id: ReviewId
    slot_id: ReviewId
    operands: Annotated[tuple[ReviewOperand, ...], Field(min_length=1, max_length=2)]
    predicate: ReviewPredicate
    condition_heads: tuple[ConditionRef, ...]
    case_meanings: ReviewCaseMeanings
    prior: ReviewConclusion | None = None
    change: ReviewInputChange | None = None


class ReviewCandidate(_ReviewModel):
    card: ReviewCard
    binding: ReviewCardBinding

    @model_validator(mode="after")
    def check_binding(self) -> ReviewCandidate:
        card, binding = self.card, self.binding
        cross_record = card.strategy_class == "cross_record"
        if (
            len(binding.operands) != (2 if cross_record else 1)
            or len({operand.provenance_ref for operand in binding.operands}) != len(binding.operands)
            or len({operand.artifact_id for operand in binding.operands}) != len(binding.operands)
            or not cross_record and binding.predicate.operator != "equals"
            or not {operand.fact_id for operand in binding.operands} <= set(card.sources)
        ):
            raise ValueError("card comparison is not bound to the named immutable records")
        if card.prior_step_id != (binding.prior.step_id if binding.prior else None) or card.change_ref != (
            binding.change.change_ref if binding.change else None
        ):
            raise ValueError("card prior/change reference does not match its binding")
        if binding.change and (
            binding.change.event_seq <= binding.prior.event_seq
            or binding.change.fact_id not in card.sources
            or binding.prior.strategy_class != card.strategy_class
        ):
            raise ValueError("changed input is not subsequent to the same recorded comparison class")
        if card.relation == "different_class" and binding.prior.strategy_class in (card.strategy_class, "unclassified"):
            raise ValueError("different_class requires a different recorded comparison class")
        return self


class ReviewBlocker(_ReviewModel):
    code: NoProgressCode
    blocker_ref: ReviewHandle
    resume_on: ResumeCondition

    @model_validator(mode="after")
    def check_resume_condition(self) -> ReviewBlocker:
        if self.resume_on != _RESUME_ON[self.code]:
            raise ValueError("resume condition does not match the review blocker")
        return self


class ReviewDispositions(_ReviewModel):
    released: ReviewCounter
    expired: ReviewCounter
    cancelled: ReviewCounter
    retired: ReviewCounter
    abandoned: ReviewCounter
    feedback: ReviewCounter
    incremental: ReviewCounter


class ReviewFrontier(_ReviewModel):
    focus_open_step_ids: tuple[ReviewId, ...]
    focus_open_count: ReviewCounter
    project_open_count: ReviewCounter
    focus_quarantine_count: ReviewCounter
    project_quarantine_count: ReviewCounter


class ReviewCoverage(_ReviewModel):
    history_complete: bool
    inventory_complete: bool
    attempts_since_lower_bound: bool
    total_focus_concluded: ReviewCounter
    older_focus_concluded: ReviewCounter
    unassigned_since: ReviewCounter
    unknown_since: ReviewCounter
    legacy_untyped_focus: ReviewCounter
    omitted_cards: ReviewCounter
    remaining_allowance: ReviewCounter | None
    dispositions: ReviewDispositions


class FrozenDecisionReview(_ReviewModel):
    basis: ReviewClaimBasis
    resources: ReviewResourcePin
    binding_tip: ReviewDigest
    goal_id: ReviewId
    window: ReviewWindow
    missing: ReviewCounter | None
    gap_ref: ReviewHandle | None
    criteria: tuple[ReviewCriterion, ...]
    recent: Annotated[tuple[ReviewConclusion, ...], Field(max_length=MAX_REVIEW_ATTEMPTS)]
    cards: Annotated[tuple[ReviewCandidate, ...], Field(max_length=MAX_REVIEW_CARDS)]
    completion_witness_fact_ids: tuple[ReviewId, ...]
    blockers: tuple[ReviewBlocker, ...]
    frontier: ReviewFrontier
    coverage: ReviewCoverage

    @model_validator(mode="after")
    def check_projection(self) -> FrozenDecisionReview:
        if (self.basis.basis_seq, self.basis.as_of) != (self.window.basis_seq, self.window.as_of):
            raise ValueError("review window does not match the claim basis")
        if self.missing is None:
            valid = self.gap_ref == "unbound" and not (self.criteria or self.completion_witness_fact_ids or self.cards)
        elif self.missing == 0:
            valid = self.gap_ref is None and bool(self.completion_witness_fact_ids) and not (
                self.criteria or self.cards or self.blockers
            )
        else:
            valid = (
                self.missing == len(self.criteria) and self.gap_ref in {row.criterion_ref for row in self.criteria}
                and not self.completion_witness_fact_ids
            )
        if not valid or len(self.cards) > self.resources.max_steps:
            raise ValueError("review gap, completion witness, or card count is inconsistent")
        return self


class ShadowDecisionSnapshot(ProjectDetail):
    """Read-only snapshot shape; ordinary ProjectDetail never carries this member."""

    model_config = ConfigDict(extra="forbid")
    decision_review: FrozenDecisionReview

    def canonical_bytes(self) -> bytes:
        return rfc8785.dumps(self.model_dump(mode="json", by_alias=True))


def has_shadow_decision_review(snapshot_bytes: bytes) -> bool:
    # The server emits canonical snapshots. Do not reparse every historical snapshot on the v4 path.
    marker = f'"{DECISION_REVIEW_SNAPSHOT_MEMBER}"'.encode("ascii")
    return marker in snapshot_bytes and DECISION_REVIEW_SNAPSHOT_MEMBER in json.loads(snapshot_bytes)


def load_shadow_decision_snapshot(snapshot_bytes: bytes) -> ShadowDecisionSnapshot:
    snapshot = ShadowDecisionSnapshot.model_validate_json(snapshot_bytes, strict=True)
    if snapshot.canonical_bytes() != snapshot_bytes:
        raise ValueError("evidence review snapshot is not canonical")
    return snapshot
