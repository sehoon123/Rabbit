from __future__ import annotations

from collections import defaultdict, deque
from copy import deepcopy
from dataclasses import dataclass
import json
import re
from typing import Any, Literal

import yaml

from cairn.dispatcher.prompting import operator_context, step_evidence_path
from cairn.server.models import (
    ArtifactEvidenceRef,
    ConflictCandidateView,
    ConfirmConflictView,
    EvidenceViewV2,
    FactEvidenceRef,
    ProjectDetail,
    Step,
)


EXECUTE_WORKING_CONTEXT_POLICY = "rabbit:execute-working-context:v1"
MAX_WORKING_CONTEXT_UTF8_BYTES = 16 * 1024
MAX_WORKING_CONTEXT_ENTITIES = 32
MAX_RAW_REREAD_REFS = 64
_MAX_EXECUTE_STEP_EVIDENCE_REFS = 4
COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES = 128 * 1024 - 1
_MAX_ID_UTF8_BYTES = 256
_MAX_INLINE_FROM_IDS = 4
_MAX_FACT_LIST_IDS = 4
_MAX_REFERENCE_DIAGNOSTICS = 4
_MAX_CORE_DIRECT_FACTS = 4
_MAX_FAILURES = 4
_MAX_GOAL_ANCESTORS = 3
_MAX_EXTRA_DIRECT_FACTS = 4
_MAX_ADDITIONAL_RELATION_BUNDLES = 2
_MAX_ASSESSMENTS = 4
_MAX_PROVENANCE_FACTS = 4
_MAX_STEP_EXCERPT_BYTES = 2048
_MAX_GOAL_EXCERPT_BYTES = 1024
_MAX_FACT_EXCERPT_BYTES = 1024
_FINAL_BOOKKEEPING_RESERVE = 2048
_ARTIFACT_ID = re.compile(r"^art_[0-9a-f]{32}$")
_RELATION_REASONS = frozenset({"superseded", "confirmed_conflict", "conflict_candidate"})
_HEADER = (
    "# Execute working context\n"
    "Bounded current-Step advisory navigation only: omission is not absence. No field below "
    "is graph authority or recovery identity. The full graph reference points to a separate "
    "frozen graph snapshot; advisory evidence may differ from it.\n"
)


class ExecuteContextCriticalError(ValueError):
    """The project/current-Step identity needed to execute is unavailable."""


@dataclass(frozen=True, slots=True)
class FullGraphReread:
    kind: Literal["inline", "staged"]
    reference: str
    graph_yaml: str
    managed_artifact_tool_available: bool = False


def compose_execute_prompt(
    *,
    project: ProjectDetail,
    current_step: Step,
    task_prompt: str,
    full_graph: FullGraphReread,
    operator_project: ProjectDetail | None = None,
    max_prompt_utf8_bytes: int | None = None,
) -> str:
    """Prepend bounded advisory context without changing the authority baseline.

    `project` supplies advisory context. `operator_project`, when provided, independently
    supplies operator hints. The task prompt and hint baseline are never truncated.
    """
    stored_step = _require_identity(project, current_step)
    baseline = operator_context(operator_project or project) + task_prompt
    if max_prompt_utf8_bytes is not None:
        if type(max_prompt_utf8_bytes) is not int or max_prompt_utf8_bytes < 1:
            raise ValueError("max_prompt_utf8_bytes must be a positive integer")
        remaining = max_prompt_utf8_bytes - _utf8_size(baseline)
        if remaining <= 0:
            return baseline
        context_limit = min(MAX_WORKING_CONTEXT_UTF8_BYTES, remaining)
    else:
        context_limit = MAX_WORKING_CONTEXT_UTF8_BYTES

    context = _render_working_context(
        project=project,
        current_step=stored_step,
        full_graph=full_graph,
        byte_limit=context_limit,
    )
    return context + baseline if context else baseline


def _require_identity(project: ProjectDetail, current_step: Step) -> Step:
    project_meta = getattr(project, "project", None)
    project_id = getattr(project_meta, "id", None)
    project_created_at = getattr(project_meta, "created_at", None)
    if not isinstance(project_id, str) or not project_id.strip():
        raise ExecuteContextCriticalError("project identity is missing")
    if not isinstance(project_created_at, str) or not project_created_at.strip():
        raise ExecuteContextCriticalError("project creation identity is missing")
    step_id = getattr(current_step, "id", None)
    step_created_at = getattr(current_step, "created_at", None)
    if not isinstance(step_id, str) or not step_id.strip():
        raise ExecuteContextCriticalError("current Step identity is missing")
    matches = [step for step in project.steps if step.id == step_id]
    if not matches:
        raise ExecuteContextCriticalError("current Step is absent from project")
    if len(matches) != 1:
        raise ExecuteContextCriticalError("current Step is duplicated in project")
    stored = matches[0]
    if stored.created_at != step_created_at:
        raise ExecuteContextCriticalError("current Step instance does not match project")
    return stored


def _render_working_context(
    *, project: ProjectDetail, current_step: Step, full_graph: FullGraphReread, byte_limit: int,
) -> str:
    if byte_limit <= _utf8_size(_HEADER) + 64:
        return ""

    diagnostics: set[str] = set()
    omissions = {
        "artifact_refs": 0,
        "assessments": 0,
        "condition_heads": 0,
        "facts": 0,
        "failures": 0,
        "goals": 0,
        "id_refs": 0,
        "relations": 0,
        "reviews": 0,
        "raw_fact_refs": 0,
        "reference_diagnostics": 0,
    }
    frozen_fact_ids = _frozen_graph_fact_ids(full_graph.graph_yaml, diagnostics)
    facts_by_id, duplicate_fact_ids = _unique_index(project.facts)
    steps_by_id, duplicate_step_ids = _unique_index(project.steps)
    goals_by_id, duplicate_goal_ids = _unique_index(project.goals)
    if duplicate_fact_ids:
        diagnostics.add("duplicate_fact_ids")
    if duplicate_step_ids - {current_step.id}:
        diagnostics.add("duplicate_noncurrent_step_ids")
    if duplicate_goal_ids:
        diagnostics.add("duplicate_goal_ids")

    direct_ids = list(dict.fromkeys(current_step.from_))
    direct_id_set = set(direct_ids)
    goal_lineage = _goal_lineage(
        current_step.goal_id, goals_by_id, duplicate_goal_ids, diagnostics,
    )
    provenance_ids, provenance_depth, reverse_ids = _provenance_neighborhood(
        direct_ids, facts_by_id, diagnostics,
    )
    relevant_failures = _relevant_failures(
        facts_by_id=facts_by_id,
        direct_ids=direct_id_set,
        provenance_depth=provenance_depth,
        reverse_ids=reverse_ids,
        goal_ids={goal.id for goal in goal_lineage},
        steps_by_id=steps_by_id,
        duplicate_step_ids=duplicate_step_ids,
    )
    evidence = project.evidence
    relations = _sorted_relations(evidence)
    relations_by_event = {relation.audit.event_seq: relation for relation in relations}
    assessments = sorted(
        getattr(evidence, "fact_assessments", []), key=lambda item: item.fact_id,
    )
    current_reviews = sorted(
        (
            review for review in getattr(evidence, "step_reviews", [])
            if review.step_id == current_step.id
        ),
        key=lambda review: (review.from_fact_id, tuple(review.cause.path_fact_ids)),
    )
    current_review = current_reviews[0] if current_reviews else None
    if len(current_reviews) > 1:
        diagnostics.add("multiple_current_step_reviews")
    provenance_id_set = set(provenance_ids)
    omissions["failures"] = len(relevant_failures)
    omissions["facts"] = len(provenance_id_set)
    omissions["goals"] = len(goal_lineage)
    omissions["reviews"] = len(current_reviews)

    payload: dict[str, Any] = {
        "advisory_fact_ids_not_in_frozen_graph": [],
        "current_step": _step_summary(current_step, direct_ids, omissions),
        "diagnostics": sorted(diagnostics),
        "entity_count": 1,
        "evidence": {
            "availability": "available" if evidence is not None else "unavailable",
            "assessments": [],
            "condition_heads": [],
            "current_step_reviews": [],
            "relations": [],
        },
        "facts": [],
        "frozen_graph_membership_unknown_fact_ids": [],
        "goals": [],
        "omissions": omissions,
        "policy": EXECUTE_WORKING_CONTEXT_POLICY,
        "project_identity": {
            "created_at": project.project.created_at,
            "id": project.project.id,
            "project_epoch": project.project.project_epoch,
            "title": _excerpt(project.project.title, _MAX_GOAL_EXCERPT_BYTES)[0],
        },
        "raw_reread": {
            "artifacts": [],
            "fact_ids": [],
            "full_graph": {"kind": full_graph.kind, "reference": full_graph.reference},
        },
        "relevant_failures": [],
        "unresolved_fact_ids": [],
    }
    if _utf8_size(_serialize(payload)) > byte_limit:
        _trim_optional_excerpts_to_fit(payload, byte_limit)
        if _utf8_size(_serialize(payload)) > byte_limit:
            return ""

    entity_count = 1
    selected_fact_ids: set[str] = set()
    emitted_relation_events: set[int] = set()
    omitted_relation_events: set[int] = set()
    relation_support_fact_ids: dict[str, None] = {}
    relation_support_artifact_ids: dict[str, None] = {}
    raw_fact_candidates: dict[str, None] = {}
    raw_artifact_candidates: dict[str, None] = {}
    unresolved_candidates: dict[str, None] = {}
    # Priority review/failure transactions use the real transport allowance. A reserve is
    # applied only after those signals have had a chance to enter the context.
    selection_limit = byte_limit

    def adopt(trial: dict[str, Any], entities: int) -> None:
        nonlocal payload, omissions, entity_count
        payload = trial
        omissions = payload["omissions"]
        entity_count += entities
        payload["entity_count"] = entity_count

    def try_add(mutate, *, entities: int, omission_key: str | None = None) -> bool:
        if entity_count + entities > MAX_WORKING_CONTEXT_ENTITIES:
            if omission_key is not None:
                omissions[omission_key] += 1
            return False
        trial = deepcopy(payload)
        mutate(trial)
        trial["entity_count"] = entity_count + entities
        if _utf8_size(_serialize(trial)) > selection_limit:
            if omission_key is not None:
                omissions[omission_key] += 1
            return False
        adopt(trial, entities)
        return True

    def select_fact(fact, *, omission_key: str | None = "facts") -> bool:
        if fact.id in selected_fact_ids:
            return True
        row = _fact_summary(fact, frozen_fact_ids)
        if row is None:
            if omission_key is not None:
                omissions[omission_key] += 1
            return False
        if not try_add(
            lambda value, item=row: value["facts"].append(item),
            entities=1,
            omission_key=omission_key,
        ):
            return False
        selected_fact_ids.add(fact.id)
        if fact.id in provenance_id_set:
            omissions["facts"] -= 1
        _collect_fact_refs(
            fact,
            facts_by_id=facts_by_id,
            raw_fact_candidates=raw_fact_candidates,
            raw_artifact_candidates=raw_artifact_candidates,
            unresolved_candidates=unresolved_candidates,
            omissions=omissions,
        )
        return True

    # 1. The current Step is in the base payload; its assigned Goal is first.
    assigned_goal_added = False
    if goal_lineage:
        assigned_goal_added = try_add(
            lambda value, row=_goal_summary(goal_lineage[0]): value["goals"].append(row),
            entities=1,
        )
        if assigned_goal_added:
            omissions["goals"] -= 1

    def relation_bundle(relation) -> list[Any] | None:
        bundle: list[Any] = [relation]
        if isinstance(relation, ConfirmConflictView):
            predecessor = relations_by_event.get(relation.candidate_event_seq)
            if not isinstance(predecessor, ConflictCandidateView):
                diagnostics.add("confirmation_predecessor_unresolved")
                return None
            bundle.insert(0, predecessor)
        unique: dict[int, Any] = {}
        for item in bundle:
            if item.audit.event_seq not in emitted_relation_events:
                unique[item.audit.event_seq] = item
        return list(unique.values())

    def bundle_facts(bundle, extra_ids=()) -> list[Any] | None:
        required: dict[str, None] = dict.fromkeys(extra_ids)
        for item in bundle:
            for fact_id in _relation_endpoints(item):
                required.setdefault(fact_id, None)
            if isinstance(item.evidence_ref, FactEvidenceRef):
                required.setdefault(item.evidence_ref.fact_id, None)
        facts = [facts_by_id.get(fact_id) for fact_id in required]
        if any(fact is None for fact in facts):
            diagnostics.add("relation_bundle_unresolved")
            return None
        if any(_fact_summary(fact, frozen_fact_ids) is None for fact in facts):
            diagnostics.add("relation_bundle_id_over_limit")
            omissions["id_refs"] += 1
            return None
        return facts

    def record_relation_refs(bundle) -> None:
        for item in bundle:
            emitted_relation_events.add(item.audit.event_seq)
            if isinstance(item.evidence_ref, ArtifactEvidenceRef):
                relation_support_artifact_ids.setdefault(item.evidence_ref.artifact_id, None)
            else:
                relation_support_fact_ids.setdefault(item.evidence_ref.fact_id, None)

    def add_relation_bundle(bundle, required_facts, *, review_row=None) -> bool:
        new_relations = [
            item for item in bundle if item.audit.event_seq not in emitted_relation_events
        ]
        new_facts = [fact for fact in required_facts if fact.id not in selected_fact_ids]
        fact_rows = [_fact_summary(fact, frozen_fact_ids) for fact in new_facts]
        if any(row is None for row in fact_rows):
            return False
        relation_rows = [
            _relation_summary(item, full_graph, frozen_fact_ids) for item in new_relations
        ]
        if any(row is None for row in relation_rows):
            omissions["id_refs"] += 1
            return False

        def mutate(value):
            value["facts"].extend(fact_rows)
            value["evidence"]["relations"].extend(relation_rows)
            if review_row is not None:
                value["evidence"]["current_step_reviews"].append(review_row)

        entities = len(fact_rows) + len(relation_rows) + int(review_row is not None)
        if not try_add(mutate, entities=entities):
            return False
        for fact in new_facts:
            selected_fact_ids.add(fact.id)
            if fact.id in provenance_id_set:
                omissions["facts"] -= 1
            _collect_fact_refs(
                fact,
                facts_by_id=facts_by_id,
                raw_fact_candidates=raw_fact_candidates,
                raw_artifact_candidates=raw_artifact_candidates,
                unresolved_candidates=unresolved_candidates,
                omissions=omissions,
            )
        record_relation_refs(new_relations)
        return True

    # 2. Attempt the sole current-Step review transaction before ordinary Fact detail.
    if current_review is not None:
        review_bundle = _relations_for_review(current_review, relations, relations_by_event)
        review_ids = list(dict.fromkeys([
            current_review.from_fact_id,
            *current_review.cause.path_fact_ids,
        ]))
        review_row = _review_summary(current_review)
        required_facts = (
            bundle_facts(review_bundle or [], review_ids)
            if review_bundle is not None and review_row is not None
            else None
        )
        if (
            required_facts is None
            or review_bundle is None
            or review_row is None
            or not add_relation_bundle(
                review_bundle, required_facts, review_row=review_row,
            )
        ):
            for item in review_bundle or []:
                if item.audit.event_seq not in emitted_relation_events:
                    omitted_relation_events.add(item.audit.event_seq)
        else:
            omissions["reviews"] -= 1

    # 3. Protect ranked failure signals before ordinary direct-Fact detail. If a full
    # Fact row cannot fit, the compact marker still points into the frozen graph.
    for index, (rank, fact) in enumerate(relevant_failures):
        if index >= _MAX_FAILURES:
            continue
        if not _id_fits(fact.id):
            omissions["id_refs"] += 1
            continue
        new_fact = fact.id not in selected_fact_ids
        row = _fact_summary(fact, frozen_fact_ids) if new_fact else None
        if new_fact and row is None:
            omissions["id_refs"] += 1
            continue
        signal = {"fact_id": fact.id, "kind": fact.kind, "relevance_rank": rank}

        def add_failure(value, fact_row=row, failure=signal):
            if fact_row is not None:
                value["facts"].append(fact_row)
            value["relevant_failures"].append(failure)

        admitted_full = try_add(
            add_failure,
            entities=1 + int(new_fact),
        )
        admitted_marker = False
        if not admitted_full:
            admitted_marker = try_add(
                lambda value, failure=signal: value["relevant_failures"].append(failure),
                entities=1,
            )
        if not (admitted_full or admitted_marker):
            continue
        omissions["failures"] -= 1
        if admitted_full and new_fact:
            selected_fact_ids.add(fact.id)
            if fact.id in provenance_id_set:
                omissions["facts"] -= 1
            _collect_fact_refs(
                fact,
                facts_by_id=facts_by_id,
                raw_fact_candidates=raw_fact_candidates,
                raw_artifact_candidates=raw_artifact_candidates,
                unresolved_candidates=unresolved_candidates,
                omissions=omissions,
            )

    # Lower-priority detail cannot consume the space protected for final bookkeeping.
    selection_limit = max(
        _utf8_size(_serialize(payload)),
        byte_limit - _FINAL_BOOKKEEPING_RESERVE,
    )

    # 4. Ordinary direct-Fact detail spends only the bytes left after review/failures.
    core_direct = 0
    for fact_id in direct_ids:
        if core_direct >= _MAX_CORE_DIRECT_FACTS:
            break
        fact = facts_by_id.get(fact_id)
        if fact is None:
            diagnostics.add("direct_fact_unresolved")
            unresolved_candidates.setdefault(fact_id, None)
            continue
        if select_fact(fact, omission_key=None):
            core_direct += 1

    # 5. Keep the displayed Goal lineage contiguous, or omit it after an assigned miss.
    if assigned_goal_added:
        for ancestor in goal_lineage[1:1 + _MAX_GOAL_ANCESTORS]:
            if not try_add(
                lambda value, row=_goal_summary(ancestor): value["goals"].append(row),
                entities=1,
            ):
                break
            omissions["goals"] -= 1

    # 6. A second small direct-Fact tranche may use remaining capacity.
    extra_direct = 0
    for fact_id in direct_ids:
        if fact_id in selected_fact_ids:
            continue
        fact = facts_by_id.get(fact_id)
        if fact is None:
            unresolved_candidates.setdefault(fact_id, None)
            continue
        if extra_direct >= _MAX_EXTRA_DIRECT_FACTS:
            continue
        if select_fact(fact, omission_key=None):
            extra_direct += 1

    # 7. At most two additional relation bundles may touch the retained neighborhood.
    additional_bundles = 0
    neighborhood = direct_id_set | selected_fact_ids
    for relation in reversed(relations):
        if relation.audit.event_seq in emitted_relation_events:
            continue
        if not neighborhood.intersection(_relation_endpoints(relation)):
            continue
        if additional_bundles >= _MAX_ADDITIONAL_RELATION_BUNDLES:
            omitted_relation_events.add(relation.audit.event_seq)
            continue
        bundle = relation_bundle(relation)
        if bundle is None:
            omitted_relation_events.add(relation.audit.event_seq)
            continue
        required_facts = bundle_facts(bundle)
        if required_facts is None or not add_relation_bundle(bundle, required_facts):
            omitted_relation_events.update(
                item.audit.event_seq for item in bundle
                if item.audit.event_seq not in emitted_relation_events
            )
            continue
        neighborhood.update(fact.id for fact in required_facts)
        additional_bundles += 1
    omissions["facts"] = sum(
        fact_id not in selected_fact_ids for fact_id in provenance_id_set
    )

    # 8. Assessments are local to retained Facts and require emitted relation coverage.
    heads_by_scope = {
        head.condition_ref.scope_id: head
        for head in getattr(evidence, "condition_heads", [])
    }
    eligible_head_scopes: set[str] = set()
    emitted_head_scopes: set[str] = set()
    assessment_count = 0
    for assessment in assessments:
        if assessment.fact_id not in selected_fact_ids:
            continue
        relation_reasons = set(assessment.reason_codes) & _RELATION_REASONS
        if not relation_reasons <= _covered_relation_reasons(
            assessment.fact_id, payload["evidence"]["relations"],
        ):
            omissions["assessments"] += 1
            continue
        if assessment.review is not None:
            review_relation_reasons = {assessment.review.reason_code} & _RELATION_REASONS
            if not review_relation_reasons <= _covered_relation_reasons(
                assessment.review.root_fact_id, payload["evidence"]["relations"],
            ) or not set(assessment.review.path_fact_ids) <= selected_fact_ids:
                omissions["assessments"] += 1
                continue
        head = None
        scope_id = None
        if assessment.current_ref is not None:
            scope_id = assessment.current_ref.scope_id
            if scope_id in heads_by_scope:
                eligible_head_scopes.add(scope_id)
                if scope_id not in emitted_head_scopes:
                    head = heads_by_scope[scope_id]
        if assessment_count >= _MAX_ASSESSMENTS:
            omissions["assessments"] += 1
            continue
        assessment_row = _model_json(assessment)
        head_row = _model_json(head) if head is not None else None

        def add_assessment(value, row=assessment_row, condition=head_row):
            value["evidence"]["assessments"].append(row)
            if condition is not None:
                value["evidence"]["condition_heads"].append(condition)

        if try_add(
            add_assessment,
            entities=1 + int(head_row is not None),
            omission_key="assessments",
        ):
            assessment_count += 1
            if head is not None:
                emitted_head_scopes.add(head.condition_ref.scope_id)
    omissions["condition_heads"] = len(
        eligible_head_scopes - emitted_head_scopes
    )

    # 9. A final small provenance tranche is enough to navigate into the frozen graph.
    provenance_count = 0
    for fact_id in provenance_ids:
        if fact_id in direct_id_set or fact_id in selected_fact_ids:
            continue
        if provenance_count >= _MAX_PROVENANCE_FACTS:
            continue
        if select_fact(facts_by_id[fact_id], omission_key=None):
            provenance_count += 1

    omissions["facts"] = sum(
        fact_id not in selected_fact_ids for fact_id in provenance_id_set
    )
    omissions["relations"] = len(omitted_relation_events - emitted_relation_events)
    payload["diagnostics"] = sorted(diagnostics)
    payload["entity_count"] = entity_count

    # 10. Reference rows are lowest priority. Final counters are present before fitting them.
    _fit_reference_rows(
        payload=payload,
        byte_limit=byte_limit,
        frozen_fact_ids=frozen_fact_ids,
        full_graph=full_graph,
        relation_support_fact_ids=relation_support_fact_ids,
        relation_support_artifact_ids=relation_support_artifact_ids,
        raw_fact_candidates=raw_fact_candidates,
        raw_artifact_candidates=raw_artifact_candidates,
        unresolved_candidates=unresolved_candidates,
    )
    if full_graph.kind == "staged":
        producer_ids = dict.fromkeys(
            facts_by_id[fact_id].producer_step_id for fact_id in direct_ids if fact_id in facts_by_id
        )
        paths = []
        for producer_id in producer_ids:
            if len(paths) >= _MAX_EXECUTE_STEP_EVIDENCE_REFS:
                break
            if producer_id == current_step.id or producer_id not in steps_by_id:
                continue
            if (path := step_evidence_path(producer_id)) is None:
                continue
            paths.append(path)
            payload["raw_reread"]["step_evidence_paths"] = paths
            if _utf8_size(_serialize(payload)) > byte_limit:
                paths.pop()
                if not paths:
                    del payload["raw_reread"]["step_evidence_paths"]
    rendered = _serialize(payload)
    # The reference fitter only removes low-priority reference rows. A selected core that fit
    # before reference bookkeeping is never discarded because references grew.
    if _utf8_size(rendered) > byte_limit:
        _evict_reference_diagnostics(payload, byte_limit)
        _trim_optional_excerpts_to_fit(payload, byte_limit)
        rendered = _serialize(payload)
    return rendered if _utf8_size(rendered) <= byte_limit else ""


def _relations_for_review(review, relations, relations_by_event):
    reason = review.cause.reason_code
    root = review.cause.root_fact_id
    if reason == "confirmed_conflict":
        matches = [
            relation for relation in relations
            if isinstance(relation, ConfirmConflictView)
            and root in relation.fact_ids
            and isinstance(
                relations_by_event.get(relation.candidate_event_seq),
                ConflictCandidateView,
            )
        ]
        if not matches:
            return None
        confirmation = max(matches, key=lambda item: item.audit.event_seq)
        return [relations_by_event[confirmation.candidate_event_seq], confirmation]
    if reason == "conflict_candidate":
        matches = [
            relation for relation in relations
            if isinstance(relation, ConflictCandidateView) and root in relation.fact_ids
        ]
        return [max(matches, key=lambda item: item.audit.event_seq)] if matches else None
    if reason == "superseded":
        matches = [
            relation for relation in relations
            if relation.command == "supersedes" and relation.replaced_fact_id == root
        ]
        return [max(matches, key=lambda item: item.audit.event_seq)] if matches else None
    return []


def _fit_reference_rows(
    *, payload, byte_limit, frozen_fact_ids, full_graph, relation_support_fact_ids,
    relation_support_artifact_ids, raw_fact_candidates, raw_artifact_candidates,
    unresolved_candidates,
):
    omissions = payload["omissions"]
    raw_rows: list[tuple[str, Any, str]] = []
    outside_rows: list[tuple[str, str]] = []
    ref_count = 0

    candidates = [
        *(("fact", fact_id) for fact_id in relation_support_fact_ids),
        *(("artifact", artifact_id) for artifact_id in relation_support_artifact_ids),
        *(("fact", fact_id) for fact_id in raw_fact_candidates
          if fact_id not in relation_support_fact_ids),
        *(("artifact", artifact_id) for artifact_id in raw_artifact_candidates
          if artifact_id not in relation_support_artifact_ids),
    ]
    for kind, identifier in candidates:
        omission_key = "raw_fact_refs" if kind == "fact" else "artifact_refs"
        if not _id_fits(identifier):
            omissions["id_refs"] += 1
            continue
        if kind == "fact" and frozen_fact_ids is None:
            outside_rows.append(("frozen_graph_membership_unknown_fact_ids", identifier))
            continue
        if kind == "fact" and identifier not in frozen_fact_ids:
            outside_rows.append(("advisory_fact_ids_not_in_frozen_graph", identifier))
            if "advisory_fact_not_in_frozen_graph" not in payload["diagnostics"]:
                payload["diagnostics"].append("advisory_fact_not_in_frozen_graph")
                payload["diagnostics"].sort()
            continue
        if ref_count >= MAX_RAW_REREAD_REFS:
            omissions[omission_key] += 1
            continue
        row = (
            identifier if kind == "fact"
            else _artifact_access_descriptor(identifier, full_graph)
        )
        raw_rows.append(("fact_ids" if kind == "fact" else "artifacts", row, omission_key))
        ref_count += 1

    for fact_id in unresolved_candidates:
        if not _id_fits(fact_id):
            omissions["id_refs"] += 1
            continue
        outside_rows.append(("unresolved_fact_ids", fact_id))

    for key, row in outside_rows:
        if len(payload[key]) < _MAX_REFERENCE_DIAGNOSTICS:
            payload[key].append(row)
        else:
            omissions["reference_diagnostics"] += 1
    for key, row, _omission_key in raw_rows:
        payload["raw_reread"][key].append(row)

    while _utf8_size(_serialize(payload)) > byte_limit and raw_rows:
        key, _row, omission_key = raw_rows.pop()
        payload["raw_reread"][key].pop()
        omissions[omission_key] += 1


def _evict_reference_diagnostics(payload, byte_limit):
    keys = [
        "unresolved_fact_ids",
        "frozen_graph_membership_unknown_fact_ids",
        "advisory_fact_ids_not_in_frozen_graph",
    ]
    while _utf8_size(_serialize(payload)) > byte_limit:
        removed = False
        for key in keys:
            if payload[key]:
                payload[key].pop()
                payload["omissions"]["reference_diagnostics"] += 1
                removed = True
                break
        if not removed:
            break


def _frozen_graph_fact_ids(graph_yaml: str, diagnostics: set[str]) -> set[str] | None:
    try:
        value = yaml.safe_load(graph_yaml)
        facts = value.get("facts") if isinstance(value, dict) else None
        if not isinstance(facts, list):
            raise ValueError("facts list missing")
        if any(
            not isinstance(row, dict) or not isinstance(row.get("id"), str)
            for row in facts
        ):
            raise ValueError("malformed fact row")
        return {row["id"] for row in facts}
    except (TypeError, ValueError, yaml.YAMLError):
        diagnostics.add("frozen_graph_index_unavailable")
        return None


def _unique_index(items) -> tuple[dict[str, Any], set[str]]:
    grouped: dict[str, list[Any]] = defaultdict(list)
    for item in items:
        grouped[item.id].append(item)
    duplicates = {item_id for item_id, rows in grouped.items() if len(rows) != 1}
    return ({item_id: rows[0] for item_id, rows in grouped.items() if len(rows) == 1}, duplicates)


def _goal_lineage(goal_id, goals_by_id, duplicate_goal_ids, diagnostics):
    if goal_id is None:
        return []
    lineage = []
    seen: set[str] = set()
    cursor = goal_id
    while cursor is not None:
        if cursor in seen:
            diagnostics.add("goal_cycle")
            break
        seen.add(cursor)
        if cursor in duplicate_goal_ids or cursor not in goals_by_id:
            diagnostics.add("goal_unresolved")
            break
        goal = goals_by_id[cursor]
        lineage.append(goal)
        cursor = goal.parent_goal_id
    return lineage


def _provenance_neighborhood(direct_ids, facts_by_id, diagnostics):
    valid_seeds = [fact_id for fact_id in direct_ids if fact_id in facts_by_id]
    if len(valid_seeds) != len(direct_ids):
        diagnostics.add("provenance_unresolved")
    visited: set[str] = set()
    depth: dict[str, int] = {}
    order: list[str] = []
    queue = deque((fact_id, 0) for fact_id in valid_seeds)
    while queue:
        fact_id, level = queue.popleft()
        if fact_id in visited:
            continue
        visited.add(fact_id)
        depth[fact_id] = level
        order.append(fact_id)
        for source_id in sorted(set(facts_by_id[fact_id].source_fact_ids)):
            if source_id not in facts_by_id:
                diagnostics.add("provenance_unresolved")
            elif source_id not in visited:
                queue.append((source_id, level + 1))

    indegree = {fact_id: 0 for fact_id in visited}
    edges: dict[str, set[str]] = {}
    for fact_id in visited:
        sources = set(facts_by_id[fact_id].source_fact_ids) & visited
        edges[fact_id] = sources
        for source_id in sources:
            indegree[source_id] += 1
    roots = deque(sorted(fact_id for fact_id, count in indegree.items() if count == 0))
    processed = 0
    while roots:
        fact_id = roots.popleft()
        processed += 1
        for source_id in sorted(edges[fact_id]):
            indegree[source_id] -= 1
            if indegree[source_id] == 0:
                roots.append(source_id)
    if processed != len(visited):
        diagnostics.add("provenance_cycle")

    reverse: dict[str, set[str]] = defaultdict(set)
    for fact in facts_by_id.values():
        for source_id in set(fact.source_fact_ids):
            if source_id in facts_by_id:
                reverse[source_id].add(fact.id)
    reverse_seen = set(valid_seeds)
    reverse_queue = deque(valid_seeds)
    reverse_ids: set[str] = set()
    while reverse_queue:
        fact_id = reverse_queue.popleft()
        for child_id in reverse.get(fact_id, set()):
            if child_id not in reverse_seen:
                reverse_seen.add(child_id)
                reverse_ids.add(child_id)
                reverse_queue.append(child_id)
    return order, depth, reverse_ids


def _relevant_failures(
    *, facts_by_id, direct_ids, provenance_depth, reverse_ids, goal_ids, steps_by_id,
    duplicate_step_ids,
):
    ranked: list[tuple[int, Any]] = []
    for fact in sorted(facts_by_id.values(), key=lambda item: item.id):
        if fact.kind not in {"negative_result", "execution_error"}:
            continue
        rank: int | None = None
        if fact.id in direct_ids:
            rank = 0
        elif fact.id in provenance_depth:
            rank = 1
        elif fact.id in reverse_ids:
            rank = 2
        elif fact.producer_step_id is not None:
            producer = steps_by_id.get(fact.producer_step_id)
            if (
                producer is not None
                and fact.producer_step_id not in duplicate_step_ids
                and producer.goal_id in goal_ids
            ):
                rank = 3
        if rank is not None:
            ranked.append((rank, fact))
    return sorted(ranked, key=lambda item: (item[0], item[1].id))


def _sorted_relations(evidence):
    if not isinstance(evidence, EvidenceViewV2):
        return []
    return sorted(
        evidence.relations,
        key=lambda relation: (
            relation.audit.event_seq,
            relation.command,
            tuple(_relation_endpoints(relation)),
        ),
    )


def _relation_endpoints(relation) -> list[str]:
    if isinstance(relation, (ConflictCandidateView, ConfirmConflictView)):
        return list(relation.fact_ids)
    return [relation.replaced_fact_id, relation.replacement_fact_id]


def _relation_summary(relation, full_graph: FullGraphReread, frozen_fact_ids):
    identifiers = [*_relation_endpoints(relation)]
    if isinstance(relation.evidence_ref, ArtifactEvidenceRef):
        identifiers.append(relation.evidence_ref.artifact_id)
    else:
        identifiers.append(relation.evidence_ref.fact_id)
    if not all(_id_fits(identifier) for identifier in identifiers):
        return None
    row = _model_json(relation)
    if isinstance(relation.evidence_ref, ArtifactEvidenceRef):
        row["support_access"] = _artifact_access_descriptor(
            relation.evidence_ref.artifact_id, full_graph,
        )
    else:
        row["support_access"] = {
            "fact_id": relation.evidence_ref.fact_id,
            "frozen_graph_membership": _membership(
                relation.evidence_ref.fact_id, frozen_fact_ids,
            ),
        }
    return row


def _covered_relation_reasons(fact_id: str, relations: list[dict[str, Any]]) -> set[str]:
    reasons: set[str] = set()
    for relation in relations:
        command = relation["command"]
        if command == "supersedes" and relation["replaced_fact_id"] == fact_id:
            reasons.add("superseded")
        elif command == "confirm_conflict" and fact_id in relation["fact_ids"]:
            reasons.add("confirmed_conflict")
        elif command == "conflict_candidate" and fact_id in relation["fact_ids"]:
            reasons.add("conflict_candidate")
    return reasons


def _review_summary(review):
    identifiers = [
        review.step_id,
        review.from_fact_id,
        review.cause.root_fact_id,
        *review.cause.path_fact_ids,
    ]
    if not all(_id_fits(identifier) for identifier in identifiers):
        return None
    return {
        "cause": _model_json(review.cause),
        "from_fact_id": review.from_fact_id,
        "reason_code": review.reason_code,
        "step_id": review.step_id,
    }


def _step_summary(step, direct_ids, omissions):
    description, truncated = _excerpt(step.description, _MAX_STEP_EXCERPT_BYTES)
    inline_from: list[str] = []
    for fact_id in direct_ids:
        if len(inline_from) >= _MAX_INLINE_FROM_IDS:
            break
        if _id_fits(fact_id):
            inline_from.append(fact_id)
        else:
            omissions["id_refs"] += 1
    step_id = step.id if _id_fits(step.id) else None
    goal_id = step.goal_id if step.goal_id is None or _id_fits(step.goal_id) else None
    omissions["id_refs"] += int(step_id is None) + int(step.goal_id is not None and goal_id is None)
    return {
        "created_at": step.created_at,
        "description": description,
        "description_truncated": truncated,
        "from": inline_from,
        "from_omitted": len(direct_ids) - len(inline_from),
        "from_total": len(direct_ids),
        "goal_id": goal_id,
        "goal_id_omitted": step.goal_id is not None and goal_id is None,
        "id": step_id,
        "id_omitted": step_id is None,
    }


def _goal_summary(goal):
    description, truncated = _excerpt(goal.description, _MAX_GOAL_EXCERPT_BYTES)
    completion, completion_truncated = _excerpt(
        goal.completion_description or "", _MAX_GOAL_EXCERPT_BYTES,
    )
    goal_id = goal.id if _id_fits(goal.id) else None
    parent_id = (
        goal.parent_goal_id
        if goal.parent_goal_id is None or _id_fits(goal.parent_goal_id)
        else None
    )
    return {
        "completion_condition": description,
        "completion_condition_truncated": truncated,
        "completion_description": completion or None,
        "completion_description_truncated": completion_truncated,
        "id": goal_id,
        "id_omitted": goal_id is None,
        "parent_goal_id": parent_id,
        "parent_goal_id_omitted": goal.parent_goal_id is not None and parent_id is None,
        "status": goal.status,
    }


def _fact_summary(fact, frozen_fact_ids):
    if not _id_fits(fact.id):
        return None
    description, truncated = _excerpt(fact.description, _MAX_FACT_EXCERPT_BYTES)
    source_ids = sorted(set(fact.source_fact_ids))
    artifact_ids = sorted(set(fact.artifact_ids))
    emitted_sources = [
        item for item in source_ids if _id_fits(item)
    ][:_MAX_FACT_LIST_IDS]
    emitted_artifacts = [
        item for item in artifact_ids if _id_fits(item)
    ][:_MAX_FACT_LIST_IDS]
    return {
        "artifact_ids": emitted_artifacts,
        "artifact_ids_omitted": len(artifact_ids) - len(emitted_artifacts),
        "artifact_ids_total": len(artifact_ids),
        "created_at": fact.created_at,
        "description": description,
        "description_truncated": truncated,
        "frozen_graph_membership": _membership(fact.id, frozen_fact_ids),
        "id": fact.id,
        "kind": fact.kind,
        "producer_execution_id": (
            fact.producer_execution_id
            if fact.producer_execution_id is None or _id_fits(fact.producer_execution_id)
            else None
        ),
        "producer_execution_id_omitted": (
            fact.producer_execution_id is not None
            and not _id_fits(fact.producer_execution_id)
        ),
        "producer_step_id": (
            fact.producer_step_id
            if fact.producer_step_id is None or _id_fits(fact.producer_step_id)
            else None
        ),
        "producer_step_id_omitted": (
            fact.producer_step_id is not None and not _id_fits(fact.producer_step_id)
        ),
        "source_fact_ids": emitted_sources,
        "source_fact_ids_omitted": len(source_ids) - len(emitted_sources),
        "source_fact_ids_total": len(source_ids),
    }


def _collect_fact_refs(
    fact, *, facts_by_id, raw_fact_candidates, raw_artifact_candidates,
    unresolved_candidates, omissions,
):
    if _id_fits(fact.id):
        raw_fact_candidates.setdefault(fact.id, None)
    else:
        omissions["id_refs"] += 1
    for fact_id in sorted(set(fact.source_fact_ids)):
        if not _id_fits(fact_id):
            omissions["id_refs"] += 1
        elif fact_id in facts_by_id:
            raw_fact_candidates.setdefault(fact_id, None)
        else:
            unresolved_candidates.setdefault(fact_id, None)
    for artifact_id in sorted(set(fact.artifact_ids)):
        if _id_fits(artifact_id):
            raw_artifact_candidates.setdefault(artifact_id, None)
        else:
            omissions["id_refs"] += 1


def _artifact_access_descriptor(artifact_id: str, full_graph: FullGraphReread):
    return {
        "canonical_id_syntax": bool(_ARTIFACT_ID.fullmatch(artifact_id)),
        "id": artifact_id,
        "managed_tool_available": full_graph.managed_artifact_tool_available,
        "read_success_guaranteed": False,
    }


def _membership(fact_id: str, frozen_fact_ids: set[str] | None) -> str:
    if frozen_fact_ids is None:
        return "unknown"
    return "present" if fact_id in frozen_fact_ids else "absent"


def _id_fits(value: str) -> bool:
    return _utf8_size(value) <= _MAX_ID_UTF8_BYTES


def _model_json(value):
    return value.model_dump(mode="json")


def _excerpt(value: str, maximum: int) -> tuple[str, bool]:
    encoded = value.encode("utf-8")
    if len(encoded) <= maximum:
        return value, False
    shortened = encoded[:maximum]
    while True:
        try:
            return shortened.decode("utf-8"), True
        except UnicodeDecodeError as exc:
            shortened = shortened[:exc.start]


def _trim_optional_excerpts_to_fit(payload: dict[str, Any], byte_limit: int) -> None:
    """Retain identity/reference core when final counters consume the byte boundary."""
    targets = [
        (payload["project_identity"], "title", None),
        (payload["current_step"], "description", "description_truncated"),
        *(
            (row, key, truncated)
            for row in [*payload["goals"], *payload["facts"]]
            for key, truncated in (
                ("description", "description_truncated"),
                ("completion_condition", "completion_condition_truncated"),
                ("completion_description", "completion_description_truncated"),
            )
            if key in row and row[key]
        ),
    ]
    for row, key, truncated_key in targets:
        if _utf8_size(_serialize(payload)) <= byte_limit:
            break
        row[key] = "" if key != "completion_description" else None
        if truncated_key is not None:
            row[truncated_key] = True

    # Empty excerpt keys are optional too. Removing them (with an explicit marker for
    # domain descriptions) handles exact boundaries where counter digits are the only
    # growth and there is no long text left to trim.
    for row, key, truncated_key in targets:
        if _utf8_size(_serialize(payload)) <= byte_limit:
            break
        row.pop(key, None)
        if truncated_key is not None:
            row.pop(truncated_key, None)
            row[f"{key}_omitted"] = True


def _serialize(payload: dict[str, Any]) -> str:
    return _HEADER + json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ) + "\n\n"


def _utf8_size(value: str) -> int:
    return len(value.encode("utf-8"))
