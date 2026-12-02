from __future__ import annotations

from collections import Counter, defaultdict, deque
from collections.abc import Sequence
from dataclasses import dataclass
from itertools import chain
import json
from typing import Any, TYPE_CHECKING

from cairn.server.models import (
    ConfirmConflictView,
    EvidenceRelationView,
    EvidenceViewV2,
    Fact,
    Goal,
    Step,
    SupersedesView,
)

if TYPE_CHECKING:
    from cairn.dispatcher.decision_context import EvidenceAssessment, FrozenDecisionSnapshot


SELECTED_DECISION_CONTEXT_POLICY = "rabbit:decision-context:selected-v1"
MAX_DECISION_CONTEXT_UTF8_BYTES = 32 * 1024
MAX_DECISION_RETRIEVAL_UTF8_BYTES = 16 * 1024
MAX_DECISION_PACKAGE_UTF8_BYTES = 48 * 1024
DECISION_CONTEXT_FILENAME = "decision-context.json"
DECISION_ANNEX_FILENAME = "decision-evidence-annex.json"
DECISION_INDEX_FILENAME = "decision-index.json"
_MAX_PREMISE_DEPTH = 2
_RECENT_FACTS = 8
_MAX_FACT_EXCERPT_BYTES = 1024
# Oversized originals can use at most this many serialized bytes per partial annex row.
_MAX_PARTIAL_ANNEX_FACT_ROW_UTF8_BYTES = 12 * 1024
_MAX_STEP_EXCERPT_BYTES = 512
_MAX_SUB_GOAL_EXCERPT_BYTES = 512
_MAX_SIGNAL_EXCERPT_BYTES = 192
_MAX_INDEX_EXCERPT_BYTES = 128
_MAX_TEST_RESULT_INDEX_UTF8_BYTES = 4 * 1024
_MAX_INLINE_FACT_REFS = 4


class DecisionContextBudgetError(ValueError):
    """A required Decide component cannot fit in the model-facing package."""


@dataclass(frozen=True, slots=True)
class DecisionContextPackage:
    context: bytes
    annex: bytes
    index: bytes

    def __post_init__(self) -> None:
        if len(self.context) > MAX_DECISION_CONTEXT_UTF8_BYTES:
            raise DecisionContextBudgetError("Decide context exceeds its UTF-8 byte budget")
        if len(self.annex) + len(self.index) > MAX_DECISION_RETRIEVAL_UTF8_BYTES:
            raise DecisionContextBudgetError("Decide annex and index exceed their UTF-8 byte budget")
        if len(self.context) + len(self.annex) + len(self.index) > MAX_DECISION_PACKAGE_UTF8_BYTES:
            raise DecisionContextBudgetError("Decide package exceeds its total UTF-8 byte budget")

    def files(self) -> tuple[tuple[str, bytes], ...]:
        return (
            (DECISION_CONTEXT_FILENAME, self.context),
            (DECISION_ANNEX_FILENAME, self.annex),
            (DECISION_INDEX_FILENAME, self.index),
        )


def build_selected_decision_context(frozen: FrozenDecisionSnapshot) -> DecisionContextPackage:
    snapshot = frozen.detail
    steps_by_id = {step.id: step for step in snapshot.steps}
    facts_by_id = {fact.id: fact for fact in snapshot.facts}
    evidence = snapshot.evidence
    assessments = {row.fact_id: row for row in evidence.fact_assessments} if evidence else {}
    relations = evidence.relations if isinstance(evidence, EvidenceViewV2) else []
    superseded_ids = {
        relation.replaced_fact_id for relation in relations if isinstance(relation, SupersedesView)
    }
    open_ids = {step.id for step in frozen.open_steps}
    goals = sorted(snapshot.goals, key=lambda goal: goal.id)
    relation_rows, relation_fact_ids = _relation_signals(relations)
    failure_facts = sorted(
        (fact for fact in snapshot.facts if fact.kind == "execution_error" and fact.id not in superseded_ids),
        key=lambda fact: fact.id,
    )

    context: dict[str, Any] = {
        "policy": SELECTED_DECISION_CONTEXT_POLICY,
        "advisory": (
            "Bounded advisory context: omission is not absence. Progress and open Step IDs "
            "cover the frozen snapshot; evidence detail is selective. Operator hints are in the prompt."
        ),
        "snapshot": frozen.reference.model_dump(mode="json"),
        "project": {
            "id": snapshot.project.id,
            "title": snapshot.project.title,
            "status": snapshot.project.status,
        },
        "retrieval": {"index": DECISION_INDEX_FILENAME, "annex": DECISION_ANNEX_FILENAME},
    }

    def required(key: str, value: Any, *, component: str) -> int:
        context[key] = value
        size = len(_json_bytes(context))
        if size > MAX_DECISION_CONTEXT_UTF8_BYTES:
            raise DecisionContextBudgetError(
                f"required Decide {component} exceeds {MAX_DECISION_CONTEXT_UTF8_BYTES} UTF-8 bytes"
            )
        return size

    origin = facts_by_id.get("origin")
    selected_facts = [] if origin is None else [_fact_row(origin, steps_by_id, assessments, full_text=True)]
    required("facts", selected_facts, component="origin and project metadata")
    top_level_goals = [
        goal.model_dump(by_alias=True, mode="json") for goal in goals if goal.parent_goal_id is None
    ]
    required("top_level_goals", top_level_goals, component="top-level goals")
    required(
        "progress", _progress(goals, frozen.open_steps, snapshot.reconciliation_required_step_ids),
        component="global progress overview",
    )
    required("open_steps", [_step_row(step) for step in frozen.open_steps], component="open steps")
    required("unresolved_failures", [
        {
            "fact_id": fact.id,
            "kind": fact.kind,
            "condition_reason": assessments[fact.id].reason_codes[-1]
            if fact.id in assessments else "condition_unrecorded",
            **_excerpt("description", fact.description, _MAX_SIGNAL_EXCERPT_BYTES),
        }
        for fact in failure_facts
    ], component="unresolved failures")
    context_size = required("evidence", None if evidence is None else {
        "policy": evidence.policy,
        "relations": relation_rows,
        "open_step_reviews": [
            {"step_id": review.step_id, "from_fact_id": review.from_fact_id,
             "reason_code": review.cause.reason_code, "root_fact_id": review.cause.root_fact_id}
            for review in evidence.step_reviews if review.step_id in open_ids
        ],
        "unresolved_conditions": [
            {"fact_id": row.fact_id, "reason_code": row.reason_codes[-1]}
            for row in evidence.fact_assessments
            if row.fact_id not in superseded_ids
            and row.reason_codes[-1] in {"bound_generation_stale", "condition_retracted"}
        ],
    }, component="evidence corrections and reviews")

    depth_by_fact = _premise_depths(goals, frozen.open_steps, facts_by_id)
    urgent_ids = {fact.id for fact in failure_facts} | relation_fact_ids
    urgent_ids.update(
        row.fact_id for row in assessments.values()
        if row.reason_codes[-1] in {"bound_generation_stale", "condition_retracted"}
    )
    ranked = _rank_facts(snapshot.facts, urgent_ids, depth_by_fact)
    excluded_kinds = Counter(fact.kind for fact in ranked)
    truncated_selected_facts: list[Fact] = []
    unselected_facts: list[Fact] = []
    for fact in ranked:
        row = _fact_row(fact, steps_by_id, assessments, full_text=False)
        cost = _list_item_size(selected_facts, row)
        if context_size + cost > MAX_DECISION_CONTEXT_UTF8_BYTES:
            unselected_facts.append(fact)
            continue
        selected_facts.append(row)
        context_size += cost
        excluded_kinds[fact.kind] -= 1
        if row.get("description_truncated"):
            truncated_selected_facts.append(fact)

    annex_facts: list[dict[str, Any]] = []
    annex_index: list[dict[str, Any]] = []
    artifact_index: list[dict[str, Any]] = []
    annex = {"facts": annex_facts}
    index = {
        "annex": DECISION_ANNEX_FILENAME,
        "annex_facts": annex_index,
        "artifacts": artifact_index,
        "excluded": {
            "facts_by_kind": dict(excluded_kinds),
            "historical_or_quarantined_step_records": len(snapshot.steps) - len(open_ids),
            "findings": len(snapshot.findings),
            "condition_head_records": len(evidence.condition_heads) if evidence else 0,
            "condition_transitions": len(evidence.condition_history) if isinstance(evidence, EvidenceViewV2) else 0,
        },
        "advisory": (
            "Only Facts listed in annex_facts are available in the annex. Rereads of truncated selections "
            "are marked reread_of_selected. Annex descriptions marked description_truncated are prefixes. "
            "Unstaged text and records are unavailable; omission is not absence."
        ),
    }
    test_results = _test_result_index(ranked, superseded_ids)
    if test_results:
        index["test_results"] = test_results
    # Excluded counts only shrink as rows are admitted, so this reserves their largest encoding.
    retrieval_base_size = len(_json_bytes(annex)) + len(_json_bytes(index))
    if retrieval_base_size > MAX_DECISION_RETRIEVAL_UTF8_BYTES:
        raise DecisionContextBudgetError("required Decide index exceeds its UTF-8 byte budget")
    retrieval_size = retrieval_base_size
    annex_candidates = chain(
        ((fact, True) for fact in truncated_selected_facts),
        ((fact, False) for fact in unselected_facts),
    )
    for fact, reread_of_selected in annex_candidates:
        summary = {
            "fact_id": fact.id,
            "kind": fact.kind,
            **_excerpt("summary", fact.description, _MAX_INDEX_EXCERPT_BYTES),
        }
        if reread_of_selected:
            summary["reread_of_selected"] = True
        summary_size = len(_json_bytes(summary))
        entry_overhead = summary_size + 2 * bool(annex_facts)  # One comma in each list.
        remaining_budget = MAX_DECISION_RETRIEVAL_UTF8_BYTES - retrieval_size - entry_overhead
        if remaining_budget <= 0:
            continue
        row = _fact_row(fact, steps_by_id, assessments, full_text=True)
        if reread_of_selected:
            row["reread_of_selected"] = True
        row_size = _fit_annex_fact_row(
            row,
            standalone_budget=MAX_DECISION_RETRIEVAL_UTF8_BYTES - retrieval_base_size - summary_size,
            remaining_budget=remaining_budget,
        )
        if row_size is None:
            continue
        annex_facts.append(row)
        annex_index.append(summary)
        retrieval_size += row_size + entry_overhead
        if not reread_of_selected:
            excluded_kinds[fact.kind] -= 1
    artifact_ids = dict.fromkeys(
        artifact_id for row in [*selected_facts, *annex_facts] for artifact_id in row["artifact_ids"]
    )
    for row in relation_rows:
        support = row["evidence_ref"]
        if support["kind"] == "artifact":
            artifact_ids.setdefault(support["artifact_id"])
    for artifact_id in artifact_ids:
        entry = {"artifact_id": artifact_id}
        cost = _list_item_size(artifact_index, entry)
        if retrieval_size + cost <= MAX_DECISION_RETRIEVAL_UTF8_BYTES:
            artifact_index.append(entry)
            retrieval_size += cost

    index["excluded"]["facts_by_kind"] = dict(excluded_kinds)
    return DecisionContextPackage(_json_bytes(context), _json_bytes(annex), _json_bytes(index))


def _excerpt(field: str, value: str, limit: int) -> dict[str, Any]:
    encoded = value.encode("utf-8")
    if len(encoded) <= limit:
        return {field: value}
    return {field: encoded[:limit].decode("utf-8", errors="ignore"), f"{field}_truncated": True}


def _step_row(step: Step) -> dict[str, Any]:
    return {
        "id": step.id,
        "goal_id": step.goal_id,
        "priority": step.priority,
        "worker": step.worker,
        "from": step.from_,
        **_excerpt("description", step.description, _MAX_STEP_EXCERPT_BYTES),
    }


def _counts(open_steps: Sequence[Step]) -> dict[str, int]:
    working = sum(step.worker is not None for step in open_steps)
    return {"open": len(open_steps), "working": working, "pending": len(open_steps) - working}


def _progress(goals: list[Goal], open_steps: tuple[Step, ...], quarantined_ids: list[str]) -> dict[str, Any]:
    by_goal: dict[str | None, list[Step]] = defaultdict(list)
    for step in open_steps:
        by_goal[step.goal_id].append(step)
    goal_rows = []
    for goal in goals:
        row = {"goal_id": goal.id, "status": goal.status, **_counts(by_goal.pop(goal.id, []))}
        if goal.parent_goal_id is not None:
            row.update(parent_goal_id=goal.parent_goal_id, priority=goal.priority)
            if goal.status == "active":
                row.update(_excerpt("description", goal.description, _MAX_SUB_GOAL_EXCERPT_BYTES))
        goal_rows.append(row)
    return {
        **_counts(open_steps),
        "reconciliation_required": len(quarantined_ids),
        "goals": goal_rows,
        "unassigned_or_missing_goal": _counts([step for group in by_goal.values() for step in group]),
    }


def _relation_signals(relations: list[EvidenceRelationView]) -> tuple[list[dict[str, Any]], set[str]]:
    rows: list[dict[str, Any]] = []
    fact_ids: set[str] = set()
    for relation in relations:
        support = relation.evidence_ref.model_dump(mode="json")
        row = {
            "command": relation.command,
            "event_seq": relation.audit.event_seq,
            "authority": relation.audit.authority,
            "evidence_ref": support,
            **_excerpt("reason", relation.reason, _MAX_SIGNAL_EXCERPT_BYTES),
        }
        if isinstance(relation, SupersedesView):
            row.update(
                replaced_fact_id=relation.replaced_fact_id,
                replacement_fact_id=relation.replacement_fact_id,
            )
            fact_ids.update((relation.replaced_fact_id, relation.replacement_fact_id))
        else:
            row["fact_ids"] = relation.fact_ids
            if isinstance(relation, ConfirmConflictView):
                row["candidate_event_seq"] = relation.candidate_event_seq
            fact_ids.update(relation.fact_ids)
        if support["kind"] == "fact":
            fact_ids.add(support["fact_id"])
        rows.append(row)
    return rows, fact_ids


def _premise_depths(goals: list[Goal], open_steps: tuple[Step, ...], facts: dict[str, Fact]) -> dict[str, int]:
    seeds = {
        fact_id for goal in goals if goal.status == "active" or goal.parent_goal_id is None
        for fact_id in goal.from_
    }
    seeds.update(fact_id for step in open_steps for fact_id in step.from_)
    queue = deque((fact_id, 0) for fact_id in sorted(seeds))
    depths: dict[str, int] = {}
    while queue:
        fact_id, depth = queue.popleft()
        fact = facts.get(fact_id)
        if fact is None or fact_id in depths:
            continue
        depths[fact_id] = depth
        if depth < _MAX_PREMISE_DEPTH:
            queue.extend((source, depth + 1) for source in fact.source_fact_ids)
    return depths


def _rank_facts(facts: list[Fact], urgent_ids: set[str], depths: dict[str, int]) -> list[Fact]:
    # Server timestamps are UTC; tie-break by ID and put undated Facts last.
    newest = sorted(
        (fact for fact in facts if fact.id != "origin"),
        key=lambda fact: (fact.created_at or "", fact.id), reverse=True,
    )
    recent = {fact.id for fact in newest[:_RECENT_FACTS]}

    def rank(fact: Fact) -> tuple[int, int]:
        depth = depths.get(fact.id)
        if fact.id in urgent_ids:
            return 0, 0
        if depth == 0:
            return 1, 0
        if fact.id in recent:
            return 2, 0
        if depth is not None:
            return 3, depth
        return 4, 0

    return sorted(newest, key=rank)


def _test_result_index(ranked: list[Fact], superseded_ids: set[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    remaining = _MAX_TEST_RESULT_INDEX_UTF8_BYTES - 2  # Array brackets.
    for fact in ranked:
        if fact.test_key is None or fact.test_question is None or fact.id in superseded_ids:
            continue
        row = {
            "fact_id": fact.id,
            "test_key": fact.test_key,
            "test_result": fact.test_result,
            "test_condition_fact_ids": fact.test_condition_fact_ids,
            **_excerpt("test_question", fact.test_question, _MAX_INDEX_EXCERPT_BYTES),
        }
        cost = _list_item_size(rows, row)
        if cost <= remaining:
            rows.append(row)
            remaining -= cost
    return rows


def _fact_row(
    fact: Fact, steps: dict[str, Step], assessments: dict[str, EvidenceAssessment], *, full_text: bool,
) -> dict[str, Any]:
    row = fact.model_dump(mode="json")
    if not full_text:
        row.update(_excerpt("description", fact.description, _MAX_FACT_EXCERPT_BYTES))
        _limit_inline_fact_refs(row)
    assessment = assessments.get(fact.id)
    if assessment is not None:
        assessment_row: dict[str, Any] = {"status": assessment.status, "reason_codes": assessment.reason_codes}
        if assessment.bound_ref is not None:
            assessment_row["bound_ref"] = assessment.bound_ref.model_dump(mode="json")
        if assessment.current_ref is not None:
            assessment_row["current_ref"] = assessment.current_ref.model_dump(mode="json")
        if assessment.review is not None:
            assessment_row["review"] = {
                "reason_code": assessment.review.reason_code,
                "root_fact_id": assessment.review.root_fact_id,
            }
        row["assessment"] = assessment_row
    if fact.producer_step_id is not None and (step := steps.get(fact.producer_step_id)) is not None:
        row["producer_question"] = _excerpt("description", step.description, _MAX_STEP_EXCERPT_BYTES)
    return row


def _limit_inline_fact_refs(row: dict[str, Any]) -> None:
    for field in ("source_fact_ids", "artifact_ids"):
        if len(row[field]) > _MAX_INLINE_FACT_REFS:
            row[f"{field}_omitted"] = len(row[field]) - _MAX_INLINE_FACT_REFS
            row[field] = row[field][:_MAX_INLINE_FACT_REFS]


def _fit_annex_fact_row(
    row: dict[str, Any], *, standalone_budget: int, remaining_budget: int,
) -> int | None:
    description = row["description"]
    original_bytes = len(description.encode("utf-8"))
    if original_bytes <= standalone_budget:
        size = len(_json_bytes(row))
        if size <= standalone_budget:
            return size if size <= remaining_budget else None

    limit = min(remaining_budget, _MAX_PARTIAL_ANNEX_FACT_ROW_UTF8_BYTES)
    partial: dict[str, Any] = {"description_truncated": True, "description_original_utf8_bytes": original_bytes}

    def size_at(length: int) -> int:
        prefix = description[:length]
        partial["description"] = prefix
        partial["description_omitted_utf8_bytes"] = original_bytes - len(prefix.encode("utf-8"))
        return len(_json_bytes(row | partial))

    if size_at(0) > limit:
        # Keep room for the description when provenance alone exhausts the row budget.
        _limit_inline_fact_refs(row)
        if original_bytes <= remaining_budget and (size := len(_json_bytes(row))) <= remaining_budget:
            return size
        if size_at(0) > limit:
            return None

    # Search character prefixes, but budget the actual serialized bytes (including JSON escapes).
    low, high = 0, min(len(description), limit)
    while low < high:
        mid = (low + high + 1) // 2
        if size_at(mid) <= limit:
            low = mid
        else:
            high = mid - 1
    size = size_at(low)
    row.update(partial)
    return size


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False).encode("utf-8")


def _list_item_size(items: list[dict[str, Any]], value: dict[str, Any]) -> int:
    return len(_json_bytes(value)) + bool(items)  # A comma precedes each non-first row.
