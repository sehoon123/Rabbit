"""Trusted, offline inputs to the selected-v5 history veto. Never parse these from a model reply.

One ComparableHistory is one project *instance* at one claim basis. Its rubric includes
unoffered checks, its trials include the entire committed history, not the recent four.
Commit material_sha256() as the P14 binding_tip; the claim basis is checked separately.
"""

from __future__ import annotations

import hashlib
from typing import Annotated, Literal

from pydantic import Field, model_validator
import rfc8785

from cairn.decision_review import (
    ReviewClaimBasis, ReviewConclusion, ReviewCounter, ReviewHandle, ReviewId, ReviewInputChange,
    ReviewOperand, ReviewPredicate, ReviewStrategy, ShadowDecisionSnapshot, _ReviewModel,
)
from cairn.server.models import ConditionRef


class EvidenceSlot(_ReviewModel):
    criterion_id: ReviewId
    subject_id: ReviewId
    slot_id: ReviewId


class RoleOperand(_ReviewModel):
    role: ReviewId
    record: ReviewOperand
    lineage_id: ReviewId  # Stable attested origin, not the file name or projection-local provenance handle.
    covered_value: str | None  # Exact redacted field material; null is a known missing field.


class BoundCondition(_ReviewModel):
    fact_id: ReviewId
    head: ConditionRef
    covered_value: str


class BoundComparison(_ReviewModel):
    strategy_class: ReviewStrategy
    predicate: ReviewPredicate
    operands: Annotated[tuple[RoleOperand, ...], Field(min_length=1, max_length=2)]
    conditions: tuple[BoundCondition, ...]  # () is known empty; unmapped legacy comparison is None on the trial.

    @model_validator(mode="after")
    def check_roles(self) -> BoundComparison:
        if (len({o.role for o in self.operands}) != len(self.operands)
            or len({c.head.scope_id for c in self.conditions}) != len(self.conditions)):
            raise ValueError("ambiguous role or condition scope in frozen comparison")
        return self

    @property
    def roles(self) -> dict[str, RoleOperand]:
        return {o.role: o for o in self.operands}

    @property
    def scopes(self) -> dict[str, BoundCondition]:
        return {c.head.scope_id: c for c in self.conditions}

    def same_comparator(self, other: BoundComparison) -> bool:
        return (self.strategy_class == other.strategy_class and self.predicate == other.predicate
                and {o.role: o.record.field for o in self.operands} == {o.role: o.record.field for o in other.operands}
                and self.scopes.keys() == other.scopes.keys())

    def same_inputs(self, other: BoundComparison) -> bool:
        return (self.same_comparator(other)
                and {o.role: (o.record.content_sha256, o.covered_value) for o in self.operands}
                == {o.role: (o.record.content_sha256, o.covered_value) for o in other.operands}
                and {c.head.scope_id: (c.head.generation, c.covered_value) for c in self.conditions}
                == {c.head.scope_id: (c.head.generation, c.covered_value) for c in other.conditions})

    def same_attestation(self, other: BoundComparison) -> bool:
        # For authentication of a replacement, match the actual named records as well as their contents.
        return self.same_comparator(other) and self.roles == other.roles and self.scopes == other.scopes

    def independent_operands(self) -> bool:
        if self.strategy_class == "read_field":
            return len(self.operands) == 1 and self.predicate.operator == "equals"
        if len(self.operands) != 2:
            return False
        left, right = self.operands
        return (left.lineage_id != right.lineage_id and left.record.provenance_ref != right.record.provenance_ref
                and left.record.artifact_id != right.record.artifact_id
                and left.record.content_sha256 != right.record.content_sha256)


class PriorComparison(_ReviewModel):
    slot: EvidenceSlot
    comparison: BoundComparison  # The independent obligation corroborates this question on these inputs.


class RubricCheck(_ReviewModel):
    card_ref: ReviewHandle
    slot: EvidenceSlot
    comparison: BoundComparison
    unmet: bool
    comparable_history_complete: bool  # For this slot and its named predecessor, including former child goals.
    independent_of: PriorComparison | None = None


class HistoricalTrial(_ReviewModel):
    conclusion: ReviewConclusion
    slot: EvidenceSlot | None
    comparison: BoundComparison | None


class OpenRecordCheck(_ReviewModel):
    step_id: ReviewId
    slot: EvidenceSlot
    comparison: BoundComparison


class InputAttestation(_ReviewModel):
    """Committed pre/post material and source classification supplied by the authenticated state owner."""

    slot: EvidenceSlot
    prior_step_id: ReviewId
    change: ReviewInputChange
    kind: Literal["record_replacement", "condition_advance", "result_rewrite", "publication"]
    issuer: Literal["operator", "verifier", "worker", "unverified"]
    current: bool
    before: BoundComparison
    after: BoundComparison


class SlotWitness(_ReviewModel):
    slot: EvidenceSlot
    comparison: BoundComparison
    fact_id: ReviewId
    event_seq: Annotated[ReviewCounter, Field(ge=1)]
    issuer: Literal["operator", "verifier", "worker", "finding"]
    current: bool  # Still verified, not revoked. Graph-side current use is independently checked.


class ComparableHistory(_ReviewModel):
    basis: ReviewClaimBasis
    rubric: tuple[RubricCheck, ...]
    trials: tuple[HistoricalTrial, ...]
    non_trial_step_ids: tuple[ReviewId, ...]  # Attested administrative dispositions, never Execute conclusions.
    open_checks: tuple[OpenRecordCheck, ...]
    changes: tuple[InputAttestation, ...]
    witnesses: tuple[SlotWitness, ...]
    admission_open: bool  # Trusted fresh admission/reader fence, not permission to run anything.

    def material_sha256(self) -> str:
        material = self.model_dump(mode="json", exclude={"basis"})
        return hashlib.sha256(rfc8785.dumps(material)).hexdigest()


class FrozenVetoFrame(_ReviewModel):
    snapshot: ShadowDecisionSnapshot
    history: ComparableHistory
