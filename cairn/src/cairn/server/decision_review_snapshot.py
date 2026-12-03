"""Projection of already-attested records for an offline Decision claim."""

from __future__ import annotations

from typing import Literal

from cairn.decision_review import (
    MAX_REVIEW_ATTEMPTS,
    MAX_REVIEW_CARDS,
    FrozenDecisionReview,
    ReviewAnchor,
    ReviewBlocker,
    ReviewCandidate,
    ReviewClaimBasis,
    ReviewConclusion,
    ReviewCounter,
    ReviewCoverage,
    ReviewCriterion,
    ReviewDigest,
    ReviewDispositions,
    ReviewFrontier,
    ReviewId,
    ReviewResourcePin,
    ReviewWindow,
    _ReviewModel,
)
from cairn.server.models import EvidenceFactAssessment, EvidenceFactAssessmentV2, Fact, Goal, ProjectDetail, Step


class ReviewFocusAuthority(_ReviewModel):
    goal_id: ReviewId
    anchor: ReviewAnchor
    unverified_criteria: tuple[ReviewCriterion, ...] | None
    completion_witness_fact_ids: tuple[ReviewId, ...]
    candidates: tuple[ReviewCandidate, ...]
    blockers: tuple[ReviewBlocker, ...]
    history_complete: bool
    inventory_complete: bool
    unknown_since: ReviewCounter


class ReviewClaimAuthority(_ReviewModel):
    """Trusted caller's complete counts/frontier and committed joins at the named claim fence."""

    basis: ReviewClaimBasis
    binding_tip: ReviewDigest
    eligible_foci: tuple[ReviewFocusAuthority, ...]
    conclusions: tuple[ReviewConclusion, ...]
    admissible_step_ids: tuple[ReviewId, ...]
    remaining_allowance: ReviewCounter | None
    dispositions: ReviewDispositions


ReviewConditionStatus = Literal[
    "usable", "condition_unrecorded", "conflict_candidate", "superseded", "confirmed_conflict",
    "bound_generation_stale", "condition_retracted", "unusable_dependency",
]
UNUSABLE_REVIEW_CONDITIONS = frozenset({
    "superseded", "confirmed_conflict", "bound_generation_stale", "condition_retracted", "unusable_dependency",
})


def review_condition_status(
    assessment: EvidenceFactAssessment | EvidenceFactAssessmentV2 | None,
) -> ReviewConditionStatus:
    if assessment is None:
        return "condition_unrecorded"
    reasons = assessment.reason_codes
    for code in ("superseded", "confirmed_conflict", "bound_generation_stale", "condition_retracted"):
        if code in reasons:
            return code
    if assessment.review is not None:
        return "conflict_candidate" if assessment.review.reason_code == "conflict_candidate" else "unusable_dependency"
    if "conflict_candidate" in reasons:
        return "conflict_candidate"
    return "usable" if "current_generation_match" in reasons else "condition_unrecorded"


def _root_goal_id(goal_id: str, goals: dict[str, Goal]) -> str:
    seen = set()
    while True:
        if goal_id in seen or goal_id not in goals:
            raise ValueError("review focus lineage is incomplete or cyclic")
        seen.add(goal_id)
        parent = goals[goal_id].parent_goal_id
        if parent is None:
            return goal_id
        goal_id = parent


def _attested_conclusions(
    authority: ReviewClaimAuthority, steps: dict[str, Step], facts: dict[str, Fact],
) -> dict[str, ReviewConclusion]:
    conclusions = {}
    sequences, executions, terminal_facts = set(), set(), set()
    for attempt in authority.conclusions:
        step, fact = steps.get(attempt.step_id), facts.get(attempt.fact_id)
        if (
            step is None or fact is None or step.to != fact.id or not step.concluded_at
            or step.abandoned or step.concluded_at > authority.basis.as_of
            or fact.producer_step_id != step.id or fact.producer_execution_id != attempt.execution_id
            or attempt.event_seq > authority.basis.basis_seq
        ):
            raise ValueError("review conclusion does not join its frozen Step and terminal Fact")
        if (
            attempt.step_id in conclusions or attempt.event_seq in sequences
            or attempt.execution_id in executions or attempt.fact_id in terminal_facts
        ):
            raise ValueError("ambiguous review conclusion identity")
        conclusions[attempt.step_id] = attempt
        sequences.add(attempt.event_seq)
        executions.add(attempt.execution_id)
        terminal_facts.add(attempt.fact_id)
    return conclusions


def project_frozen_decision_review(
    detail: ProjectDetail, authority: ReviewClaimAuthority, resources: ReviewResourcePin,
) -> FrozenDecisionReview:
    """Scope the trusted inventory without making any availability or history side query."""
    authority = ReviewClaimAuthority.model_validate(authority)
    resources = ReviewResourcePin.model_validate(resources)
    basis = authority.basis
    if (detail.project.id, detail.project.created_at, detail.project.project_epoch) != (
        basis.project_id, basis.project_created_at, basis.project_epoch,
    ):
        raise ValueError("review authority does not match the frozen project instance")
    goals = {goal.id: goal for goal in detail.goals}
    steps = {step.id: step for step in detail.steps}
    facts = {fact.id: fact for fact in detail.facts}
    if (len(goals), len(steps), len(facts)) != (len(detail.goals), len(detail.steps), len(detail.facts)):
        raise ValueError("ambiguous IDs in the frozen review graph")
    foci = sorted(authority.eligible_foci, key=lambda focus: focus.goal_id)
    if not foci:
        raise ValueError("no eligible active focus for the frozen review")
    if len({focus.goal_id for focus in foci}) != len(foci) or any(
        focus.goal_id not in goals or goals[focus.goal_id].status != "active" for focus in foci
    ):
        raise ValueError("invalid eligible review focus inventory")
    roots: dict[str, str] = {}
    anchors: dict[str, ReviewAnchor] = {}
    for eligible in foci:
        root_id = roots[eligible.goal_id] = _root_goal_id(eligible.goal_id, goals)
        anchor = eligible.anchor
        if anchors.setdefault(root_id, anchor) != anchor:
            raise ValueError("foci on the same root must share the frozen progress anchor")
        if anchor.at < goals[root_id].created_at or (anchor.kind == "activation" and anchor.at != goals[root_id].created_at):
            raise ValueError("review anchor does not match the root lifetime")
    focus = foci[(basis.generation - 1) % len(foci)]
    goal_id = focus.goal_id
    root_id, anchor = roots[goal_id], focus.anchor
    if focus.history_complete and (anchor.kind == "coverage_start" or focus.unknown_since):
        raise ValueError("review history completeness conflicts with unknown coverage")

    concluded = _attested_conclusions(authority, steps, facts)
    focus_attempts = []
    attempts_since = unassigned_since = unmatched_since = 0
    for step_id, attempt in concluded.items():
        current_goal = steps[step_id].goal_id
        assigned = attempt.recorded_goal_id or current_goal
        recorded_root = attempt.recorded_root_goal_id
        if assigned in goals:
            if assigned not in roots:
                roots[assigned] = _root_goal_id(assigned, goals)
            if recorded_root is not None and (recorded_root != roots[assigned] or current_goal != assigned):
                raise ValueError("attested review attribution differs from frozen lineage")
            recorded_root = roots[assigned]
        elif recorded_root is not None and (
            current_goal not in (None, assigned) or recorded_root in goals and goals[recorded_root].parent_goal_id is not None
        ):
            raise ValueError("invalid attested review attribution for a removed goal")
        if assigned == goal_id:
            focus_attempts.append(attempt)
        if attempt.event_seq > anchor.event_seq:
            unassigned_since += assigned is None
            unmatched_since += assigned is not None and recorded_root is None
            attempts_since += recorded_root == root_id
    if unmatched_since > focus.unknown_since:
        raise ValueError("review history understates unknown root attribution")
    focus_attempts.sort(key=lambda attempt: attempt.event_seq, reverse=True)

    quarantined = set(detail.reconciliation_required_step_ids)
    open_ids = set(authority.admissible_step_ids)
    if len(open_ids) != len(authority.admissible_step_ids) or open_ids & quarantined or any(
        step_id not in steps or steps[step_id].to is not None or steps[step_id].concluded_at is not None
        or steps[step_id].abandoned or steps[step_id].goal_id is not None and (
            steps[step_id].goal_id not in goals or goals[steps[step_id].goal_id].status != "active"
        ) for step_id in open_ids
    ):
        raise ValueError("review frontier does not match frozen admissible open Steps")
    focus_open = tuple(sorted(step_id for step_id in open_ids if steps[step_id].goal_id == goal_id))
    frontier = ReviewFrontier(
        focus_open_step_ids=focus_open, focus_open_count=len(focus_open), project_open_count=len(open_ids),
        focus_quarantine_count=sum(steps[step_id].goal_id == goal_id for step_id in quarantined),
        project_quarantine_count=len(quarantined),
    )

    criteria = tuple(sorted(focus.unverified_criteria or (), key=lambda row: row.criterion_id))
    criterion_ids = {row.criterion_ref: row.criterion_id for row in criteria}
    if len(criterion_ids) != len(criteria) or len(set(criterion_ids.values())) != len(criteria) or "unbound" in criterion_ids:
        raise ValueError("review requires distinct predeclared criterion handles")
    witnesses = tuple(sorted(set(focus.completion_witness_fact_ids)))
    assessments = {row.fact_id: row for row in detail.evidence.fact_assessments} if detail.evidence else {}
    if (
        len(witnesses) != len(focus.completion_witness_fact_ids)
        or any(
            fid not in facts or facts[fid].kind == "execution_error"
            or review_condition_status(assessments.get(fid)) in UNUSABLE_REVIEW_CONDITIONS
            for fid in witnesses
        )
    ):
        raise ValueError("review cannot freeze an absent or unusable completion witness")

    def order(candidate: ReviewCandidate) -> tuple[str, str, str, str]:
        binding = candidate.binding
        return criterion_ids.get(binding.criterion_ref, ""), binding.slot_id, binding.subject_id, candidate.card.card_ref

    candidates = sorted(focus.candidates, key=order)
    if len({candidate.card.card_ref for candidate in candidates}) != len(candidates):
        raise ValueError("duplicate candidate review handle")
    condition_heads = {
        (row.condition_ref.scope_id, row.condition_ref.generation) for row in detail.evidence.condition_heads
    } if detail.evidence else set()
    usable_facts = {
        fact_id for fact_id in facts if review_condition_status(assessments.get(fact_id)) not in UNUSABLE_REVIEW_CONDITIONS
    }
    for candidate in candidates:
        card, binding = candidate.card, candidate.binding
        if (
            card.goal_id != goal_id or binding.criterion_ref not in criterion_ids
            or not set((*card.sources, *card.test_condition_fact_ids)) <= usable_facts
            or any(operand.artifact_id not in facts[operand.fact_id].artifact_ids for operand in binding.operands)
            or any((head.scope_id, head.generation) not in condition_heads for head in binding.condition_heads)
            or binding.prior is not None and concluded.get(binding.prior.step_id) != binding.prior
            or binding.change is not None and binding.change.event_seq > basis.basis_seq
            or card.relation == "first" and not (focus.history_complete and focus.inventory_complete)
        ):
            raise ValueError("review candidate is outside the frozen inventory or comparison history")
    if authority.remaining_allowance == 0 and candidates:
        raise ValueError("exhausted review allowance cannot offer new cards")
    blockers = focus.blockers
    if (not focus.history_complete or not focus.inventory_complete or focus.unverified_criteria is None) and not (
        blockers or focus_open or candidates or witnesses
    ):
        blockers = (ReviewBlocker(code="review_required", blocker_ref="review-required", resume_on="operator_disposition"),)
    if len({row.blocker_ref for row in blockers}) != len(blockers) or (
        blockers and (witnesses or focus_open or candidates)
    ) or any(
        focus.unverified_criteria is None and blocker.code != "review_required"
        or blocker.code == "unchanged_inputs" and not (focus.history_complete and focus.inventory_complete)
        or blocker.code == "missing_evidence" and not focus.inventory_complete
        or blocker.code == "reconciliation_required" and not frontier.focus_quarantine_count
        or blocker.code == "allowance_exhausted" and authority.remaining_allowance != 0
        for blocker in blockers
    ):
        raise ValueError("review blocker is not warranted by the frozen authority")

    recent = tuple(focus_attempts[:MAX_REVIEW_ATTEMPTS])
    cards = tuple(candidates[:min(MAX_REVIEW_CARDS, resources.max_steps)])
    return FrozenDecisionReview(
        basis=basis, resources=resources, binding_tip=authority.binding_tip, goal_id=goal_id,
        window=ReviewWindow(
            basis_seq=basis.basis_seq, as_of=basis.as_of, root_goal_id=root_id, anchor_kind=anchor.kind,
            anchor_seq=anchor.event_seq, anchor_at=anchor.at, attempts_since=attempts_since,
        ),
        missing=None if focus.unverified_criteria is None else len(criteria),
        gap_ref="unbound" if focus.unverified_criteria is None else criteria[0].criterion_ref if criteria else None,
        criteria=criteria, recent=recent, cards=cards, completion_witness_fact_ids=witnesses,
        blockers=tuple(sorted(blockers, key=lambda blocker: blocker.blocker_ref)), frontier=frontier,
        coverage=ReviewCoverage(
            history_complete=focus.history_complete, inventory_complete=focus.inventory_complete,
            attempts_since_lower_bound=not focus.history_complete,
            total_focus_concluded=len(focus_attempts), older_focus_concluded=len(focus_attempts) - len(recent),
            unassigned_since=unassigned_since, unknown_since=focus.unknown_since,
            legacy_untyped_focus=sum(facts[attempt.fact_id].test_result is None for attempt in focus_attempts),
            omitted_cards=len(candidates) - len(cards), remaining_allowance=authority.remaining_allowance,
            dispositions=authority.dispositions,
        ),
    )
