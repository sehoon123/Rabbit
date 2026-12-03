"""Offline evidence-review-v1 types. The live Apply body does not accept these fields."""

from __future__ import annotations

import re
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from cairn.server.models import (
    PlanCompletion, PlanDeltaRequest, PlanStepCreate, PlanTerminalLimitation, PlanWorkRemains, TestResult,
    _TestConditionFactIds, _TestKey, _TestText,
)
from cairn.server.project_review import _is_canonical_utc_second
from cairn.server.project_review_pause_intake import NoProgressCode, ResumeCondition, _RESUME_ON


def bounded_text(value: str, limit: int) -> str:
    if (not value.strip() or len(value.encode("utf-8")) > limit
        or any(ord(c) < 32 or 127 <= ord(c) < 160 for c in value)):
        raise ValueError("invalid bounded text")
    return value


def require_citations(text: str, *identifiers: str) -> None:
    # ASCII handle boundaries, not Unicode word boundaries: f017에는 cites f017.
    # A sentence-final period is punctuation, whereas r2.1 is a different handle.
    for identifier in identifiers:
        if not re.search(r"(?<![A-Za-z0-9_-])(?<![A-Za-z0-9_-]\.)" + re.escape(identifier)
                         + r"(?![A-Za-z0-9_-]|\.[A-Za-z0-9_-])", text):
            raise ValueError("required evidence citation missing")


def _utc_second(value: str) -> str:
    if not _is_canonical_utc_second(value):
        raise ValueError("expected canonical UTC seconds")
    return value


GraphID = Annotated[str, AfterValidator(lambda v: bounded_text(v, 256))]
Handle = Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]{1,64}$")]
ShortStatement = Annotated[str, AfterValidator(lambda v: bounded_text(v, 384))]
Counter = Annotated[int, Field(ge=0, le=2**53 - 1)]
StrategyClass = Literal["read_field", "cross_record"]


class _ShadowModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class ReviewWindow(_ShadowModel):
    basis_seq: Counter
    as_of: Annotated[str, AfterValidator(_utc_second)]
    root_goal_id: GraphID
    anchor_kind: Literal["activation", "verified_progress", "coverage_start"]
    anchor_seq: Counter
    anchor_at: Annotated[str, AfterValidator(_utc_second)]
    attempts_since: Counter

    @model_validator(mode="after")
    def validate_anchor(self) -> ReviewWindow:
        if self.anchor_seq > self.basis_seq or self.anchor_at > self.as_of:
            raise ValueError("anchor follows review basis")
        return self


class RecentAttemptReview(_ShadowModel):
    step_id: GraphID
    fact_id: GraphID
    strategy_class: StrategyClass | Literal["unclassified"]
    result: TestResult | Literal["untyped"]
    takeaway_ref: Handle
    effect: Literal["unusable", "scoped_support", "scoped_negative", "unanswered", "no_test", "unknown"]


class EvidenceReview(_ShadowModel):
    goal_id: GraphID
    window: ReviewWindow
    missing: Counter | None
    gap_ref: Handle | None
    recent: list[RecentAttemptReview] = Field(max_length=4)
    statement: ShortStatement

    @model_validator(mode="after")
    def validate_gap_and_citations(self) -> EvidenceReview:
        if (self.missing == 0) != (self.gap_ref is None):
            raise ValueError("only a completed review has no gap")
        require_citations(self.statement, self.gap_ref or self.goal_id,
                          *(row.fact_id for row in self.recent[:1]))
        return self


class _Check(_ShadowModel):
    card_ref: Handle
    strategy_class: StrategyClass
    expect_case: Handle
    falsify_case: Handle
    unknown_case: Handle
    why: ShortStatement

    @model_validator(mode="after")
    def validate_cases_and_citations(self) -> _Check:
        if len({self.expect_case, self.falsify_case, self.unknown_case}) != 3:
            raise ValueError("check cases overlap")
        require_citations(self.why, self.card_ref, *(getattr(self, key) for key in
                          ("prior_step_id", "change_ref") if key in self.model_fields_set))
        return self


class FirstCheck(_Check):
    relation: Literal["first"]


class DifferentClassCheck(_Check):
    relation: Literal["different_class"]
    prior_step_id: GraphID


class ChangedInputCheck(_Check):
    relation: Literal["changed_input"]
    prior_step_id: GraphID
    change_ref: Handle


EvidenceCheck = Annotated[FirstCheck | DifferentClassCheck | ChangedInputCheck, Field(discriminator="relation")]


class ShadowPlanCompletion(PlanCompletion):
    goal_id: GraphID
    from_: list[GraphID] = Field(alias="from", min_length=1, max_length=64)


class ShadowPlanStepCreate(PlanStepCreate):
    goal_id: GraphID
    from_: list[GraphID] = Field(alias="from", min_length=1, max_length=64)
    check: EvidenceCheck
    test_key: _TestKey
    test_question: _TestText
    test_condition_fact_ids: _TestConditionFactIds


class ShadowPlanTerminalLimitation(PlanTerminalLimitation):
    code: NoProgressCode
    blocker_ref: Handle
    resume_on: ResumeCondition
    description: ShortStatement

    @model_validator(mode="after")
    def validate_blocker_condition(self) -> ShadowPlanTerminalLimitation:
        if self.resume_on != _RESUME_ON[self.code]:
            raise ValueError("resume condition differs from the blocker code")
        return self


class ShadowPlanDeltaRequest(PlanDeltaRequest):
    review: EvidenceReview
    steps: list[ShadowPlanStepCreate] = Field(default_factory=list, max_length=64)
    completion: ShadowPlanCompletion | None = None
    no_op: Annotated[PlanWorkRemains | ShadowPlanTerminalLimitation, Field(discriminator="kind")] | None = None

    @model_validator(mode="after")
    def validate_review_basis(self) -> ShadowPlanDeltaRequest:
        if self.review.window.basis_seq != self.basis.event_seq:
            raise ValueError("review does not match the decision basis")
        return self
