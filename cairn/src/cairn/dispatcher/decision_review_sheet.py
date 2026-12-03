"""Build model-facing selected-v5 JSON from the immutable claim snapshot only."""

from __future__ import annotations

import hashlib
from typing import Any

import rfc8785

from cairn.context_capacity import MAX_DECISION_REVIEW_UTF8_BYTES
from cairn.decision_review import FrozenDecisionReview, ReviewConclusion
from cairn.server.decision_review_snapshot import review_condition_status
from cairn.server.models import ProjectDetail

DECISION_REVIEW_FILENAME = "decision-review.json"


def _sheet_payload(
    detail: ProjectDetail, review: FrozenDecisionReview,
) -> tuple[dict[str, Any], list[tuple[dict[str, Any], str, str]]]:
    facts = {fact.id: fact for fact in detail.facts}
    steps = {step.id: step for step in detail.steps}
    assessments = {row.fact_id: row for row in detail.evidence.fact_assessments} if detail.evidence else {}
    excerpts = []

    def attempt_row(attempt: ReviewConclusion) -> dict[str, Any]:
        fact, step = facts[attempt.fact_id], steps[attempt.step_id]
        row = attempt.model_dump(mode="json", exclude={"recorded_goal_id", "recorded_root_goal_id"}) | {
            "result": fact.test_result or "untyped",
            "condition_status": review_condition_status(assessments.get(fact.id)),
            "question": step.test_question or step.description,
            "observation": fact.description,
        }
        excerpts.extend((row, field, row[field]) for field in ("question", "observation"))
        return row

    recent = [attempt_row(attempt) for attempt in review.recent]
    bindings = {}
    for candidate in review.cards:
        binding, card = candidate.binding, candidate.card
        row = binding.model_dump(mode="json", exclude={"prior", "change", "subject_id", "slot_id"})
        if binding.prior is not None:
            row["prior"] = attempt_row(binding.prior)
        if binding.change is not None:
            row["change"] = binding.change.model_dump(mode="json")
        bindings[card.card_ref] = row
    return {
        "goal_id": review.goal_id,
        "window": review.window.model_dump(mode="json"),
        "missing": review.missing,
        "gap_ref": review.gap_ref,
        "recent": recent,
        "cards": [candidate.card.model_dump(mode="json", by_alias=True) for candidate in review.cards],
        "completion_witness_fact_ids": list(review.completion_witness_fact_ids),
        "blockers": [blocker.model_dump(mode="json") for blocker in review.blockers],
        "frontier": review.frontier.model_dump(mode="json"),
        "coverage": review.coverage.model_dump(mode="json") | {"card_bindings": bindings},
    }, excerpts


def fit_decision_review_sheet(detail: ProjectDetail, review: FrozenDecisionReview) -> tuple[bytes, int]:
    """Return fitted bytes or the minimum required encoding for a typed refusal."""
    sheet, excerpts = _sheet_payload(detail, review)
    item_count = (
        len(review.recent) + len(review.cards) + len(review.blockers) + len(review.completion_witness_fact_ids)
        + len(review.frontier.focus_open_step_ids)
    )
    full = rfc8785.dumps(sheet)
    if len(full) <= MAX_DECISION_REVIEW_UTF8_BYTES:
        return full, item_count

    shrinkable = []
    for row, field, text in excerpts:
        mark = f"{field}_truncated"
        full_size = len(rfc8785.dumps({field: text}))
        empty_size = len(rfc8785.dumps({field: "", mark: True}))
        if full_size > empty_size:
            row[field], row[mark] = "", True
            shrinkable.append((row, field, text, mark, full_size - empty_size))
    minimum = rfc8785.dumps(sheet)
    remaining = MAX_DECISION_REVIEW_UTF8_BYTES - len(minimum)
    if remaining < 0:
        return minimum, item_count

    for index, (row, field, text, mark, full_cost) in enumerate(shrinkable):
        # Share the optional bytes among excerpts; a large first row cannot erase the rest.
        budget = remaining // (len(shrinkable) - index)
        if full_cost <= budget:
            row[field] = text
            del row[mark]
            remaining -= full_cost
            continue
        low, high = 0, min(len(text) - 1, budget)
        while low < high:
            mid = (low + high + 1) // 2
            if len(rfc8785.dumps(text[:mid])) - 2 <= budget:
                low = mid
            else:
                high = mid - 1
        row[field] = text[:low]
        remaining -= len(rfc8785.dumps(row[field])) - 2  # The quotes are in the minimum.
    return rfc8785.dumps(sheet), item_count


def decision_review_budget_material_sha256(detail: ProjectDetail, review: FrozenDecisionReview) -> str:
    sheet, _ = _sheet_payload(detail, review)
    del sheet["window"]["basis_seq"], sheet["window"]["as_of"]
    return hashlib.sha256(rfc8785.dumps({
        "sheet": sheet, "binding_tip": review.binding_tip, "resources": review.resources.model_dump(mode="json"),
        "criteria": [row.model_dump(mode="json") for row in review.criteria],
        "obligations": [[row.binding.subject_id, row.binding.slot_id] for row in review.cards],
    })).hexdigest()
