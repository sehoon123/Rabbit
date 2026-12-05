"""Decide resource and raw-output contract for replaying a *verified offline pin*.

The file map, graph and full card bindings are frozen inputs, not response members.
No claim, worker, journal, database or Apply path selects this contract.
"""

from __future__ import annotations

from collections.abc import Mapping
from hashlib import sha256
from importlib import resources
import json
import re

from cairn.dispatcher.contracts import (
    ParsedDecide, _validate_conflict_candidates, parse_json_output, validate_decide_payload,
    validate_frozen_candidate_authority,
)
from cairn.dispatcher.decision_context import DECISION_CONTEXT_POLICIES, FrozenDecisionSnapshot
from cairn.dispatcher.decision_context_selection import (
    DECISION_ANNEX_FILENAME, DECISION_CONTEXT_FILENAME, DECISION_FACT_ORIGINALS_INDEX_FILENAME, DECISION_INDEX_FILENAME,
)
from cairn.dispatcher.prompting import load_prompt, operator_context
from cairn.dispatcher.shadow_plan import (
    EvidenceCheck, EvidenceReview, ShadowPlanCompletion, ShadowPlanTerminalLimitation, bounded_text, require_citations,
)
from cairn.server.commands import canonical_json_bytes, strict_json_loads
from cairn.server.models import (
    ConcludeTestIdentity, EvidenceViewV2, ModelConflictCandidate,
    PlanStepUpdate, PlanSubGoalCreate, PlanSubGoalDelete, ProjectDetail,
)

SHADOW_POLICY = "rabbit:decision-context:selected-v5"
SHADOW_CONTRACT = "evidence-review-v1"
REVIEW_FILENAME = "decision-review.json"
_REVIEW_KEYS = ("goal_id", "window", "missing", "gap_ref")
_EFFECTS = {
    "supported": "scoped_support", "not_observed": "scoped_negative", "inconclusive": "unanswered",
    "execution_error": "no_test", "untyped": "unknown",
}
_UNUSABLE = {"superseded", "confirmed_conflict", "bound_generation_stale", "condition_retracted", "unusable_dependency"}
_RELATION_KEYS = {"first": (), "different_class": ("prior_step_id",), "changed_input": ("prior_step_id", "change_ref")}


def _shadow_contract(policy: str, contract: str | None) -> bool:
    if policy == SHADOW_POLICY and contract == SHADOW_CONTRACT:
        return True
    if policy in DECISION_CONTEXT_POLICIES and policy != SHADOW_POLICY and contract is None:
        return False
    raise ValueError("unsupported Decision policy/contract pin")


def load_pinned_decide_prompt(*, policy: str, contract: str | None, group: str, prompt_sha256: str | None) -> str:
    if not _shadow_contract(policy, contract):
        return load_prompt(group, "decide.legacy.md" if group == "default" else "decide.md")
    if group not in {"mock", "default"}:
        raise ValueError("unsupported evidence review prompt group")
    resource = resources.files("cairn.dispatcher.prompts").joinpath(group, "decide.v5.md").read_bytes()
    if sha256(resource).hexdigest() != prompt_sha256:
        raise ValueError("shadow prompt differs from frozen resource digest")
    return resource.decode("utf-8")


def render_shadow_decide_prompt(
    *, policy: str, contract: str, group: str, prompt_sha256: str, frozen: FrozenDecisionSnapshot,
    files: Mapping[str, bytes], decision_context_ref: str, max_steps: int,
) -> str:
    if not _shadow_contract(policy, contract):
        raise ValueError("expected a shadow pin")
    template = load_pinned_decide_prompt(policy=policy, contract=contract, group=group, prompt_sha256=prompt_sha256)
    review_json = files[REVIEW_FILENAME].decode("utf-8")
    if not isinstance(strict_json_loads(review_json), dict) or type(max_steps) is not int or max_steps < 1:
        raise ValueError("invalid pinned prompt inputs")
    values = {"review_json": review_json, "max_steps": str(max_steps), "decision_context_ref": decision_context_ref}
    if group == "mock":
        context = strict_json_loads(files[DECISION_CONTEXT_FILENAME])
        values.update({key: json.dumps(value, ensure_ascii=False, separators=(",", ":")) for key, value in {
            "fact_count": len(frozen.detail.facts),
            "fact_ids": sorted((row["id"] for row in context["facts"]), key=lambda fid: (fid != "origin", fid)),
            "active_goal_ids": sorted(goal.id for goal in frozen.detail.goals if goal.status == "active"),
            "open_steps": context["open_steps"],
        }.items()})
    # Substitute only tokens in the template, never in the inserted sheet, path, or hints.
    rendered = re.sub(r"\{([a-z_]+)\}", lambda match: values[match[1]], template)
    return rendered if group == "mock" else operator_context(frozen.detail) + rendered


def recent_echo(row: dict) -> dict:
    status = row["condition_status"]
    if status in _UNUSABLE:
        effect = "unusable"
    elif status in {"usable", "condition_unrecorded", "conflict_candidate"}:
        effect = _EFFECTS[row["result"]]
    else:
        raise ValueError("unknown frozen condition status")
    return {**{key: row[key] for key in ("step_id", "fact_id", "strategy_class", "result", "takeaway_ref")},
            "effect": effect}


def designated_check(card: dict) -> dict:
    conditional = _RELATION_KEYS[card["relation"]]
    if set(card) & {"prior_step_id", "change_ref"} != set(conditional):
        raise ValueError("invalid frozen relation")
    return {**{key: card[key] for key in ("card_ref", "strategy_class", "relation", *conditional)}, **card["cases"]}


class _ProposedStep(ShadowPlanCompletion):
    check: EvidenceCheck


def _check_review(data: dict, sheet: dict, frozen: FrozenDecisionSnapshot) -> EvidenceReview:
    review = EvidenceReview.model_validate(data["review"], strict=True)
    expected = {**{key: sheet[key] for key in _REVIEW_KEYS}, "recent": [recent_echo(row) for row in sheet["recent"]]}
    if canonical_json_bytes(review.model_dump(exclude={"statement"})) != canonical_json_bytes(expected):
        raise ValueError("review differs from the frozen window")
    if review.window.basis_seq != frozen.reference.event_seq or not any(
        goal.id == review.goal_id and goal.status == "active" for goal in frozen.detail.goals
    ):
        raise ValueError("stale basis or inactive focus")
    if (review.missing == 0) != bool(sheet["completion_witness_fact_ids"]):
        raise ValueError("missing count and completion witness disagree")
    return review


def _current_facts(detail: ProjectDetail) -> set[str]:
    current = {fact.id for fact in detail.facts}
    if detail.evidence is not None:
        current.difference_update(
            row.fact_id for row in detail.evidence.fact_assessments
            if (row.review is not None and row.review.reason_code != "conflict_candidate")
            or _UNUSABLE.intersection(row.reason_codes)
        )
    return current


def _steps(
    raw: list, *, sheet: dict, card_bindings: Mapping[str, dict], frozen: FrozenDecisionSnapshot, max_steps: int,
) -> tuple[list[dict], tuple[ConcludeTestIdentity, ...]]:
    if len(raw) > min(max_steps, 3, len(sheet["cards"])) or sheet["coverage"]["remaining_allowance"] == 0:
        raise ValueError("proposals exceed the offered cards/allowance")
    cards = {row["card_ref"]: row for row in sheet["cards"]}
    current = _current_facts(frozen.detail)
    step_ids = {step.id for step in frozen.detail.steps}
    obligations = set()
    identities = []
    proposals = []
    for item in raw:
        proposed = _ProposedStep.model_validate(item, strict=True)
        check = proposed.check
        card = cards[check.card_ref]
        if (proposed.goal_id != sheet["goal_id"] or proposed.goal_id != card["goal_id"]
            or proposed.from_ != card["from"] or proposed.description != card["description"]
            or check.model_dump(exclude={"why"}) != designated_check(card)):
            raise ValueError("proposal differs from its designated card")
        binding = card_bindings[check.card_ref]  # snapshot-only, never the inline abbreviation
        obligation = tuple(binding[key] for key in ("criterion_ref", "subject_ref", "slot_ref"))
        if not all(isinstance(ref, str) and ref.strip() for ref in obligation):
            raise ValueError("missing frozen obligation identity")
        if obligation in obligations:
            raise ValueError("duplicate evidence obligation")
        obligations.add(obligation)
        if check.relation != "first" and check.prior_step_id not in step_ids:
            raise ValueError("unknown prior Step")
        test = ConcludeTestIdentity.model_validate({
            "key": card["test_key"], "question": card["test_question"], "condition_fact_ids": card["test_condition_fact_ids"],
            **({"method": card["test_method"]} if card.get("test_method") is not None else {}),
        }, strict=True)
        if not current.issuperset([*proposed.from_, *test.condition_fact_ids]):
            raise ValueError("source or condition is not a current frozen Fact")
        identities.append(test)
        proposals.append(proposed.model_dump(by_alias=True))
    return proposals, tuple(identities)


def _administration(data: dict, *, detail: ProjectDetail, focus: str, useful: set[str]) -> set[str]:
    steps = {step.id: step for step in detail.steps}
    abandoned = set()
    seen_steps = set()
    for raw in data.get("step_updates", []):
        update = PlanStepUpdate.model_validate(raw, strict=True)
        step = steps[bounded_text(update.id, 256)]
        if (set(raw) not in ({"id", "priority"}, {"id", "action"}) or update.id not in useful
            or step.worker is not None or update.id in seen_steps or update.priority == step.priority):
            raise ValueError("ineligible Step update")
        seen_steps.add(update.id)
        if update.action == "abandon":
            abandoned.add(update.id)
    goals = {goal.id: goal for goal in detail.goals}
    deleted = set()
    for raw in data.get("sub_goals", []):
        if raw["action"] == "create":
            if "client_key" in raw:
                raise ValueError("client_key is generated")
            create = PlanSubGoalCreate.model_validate({**raw, "client_key": "shadow"}, strict=True)
            if create.parent_goal_id != focus:
                raise ValueError("parent outside focus")
        else:
            delete = PlanSubGoalDelete.model_validate(raw, strict=True)
            target = goals[bounded_text(delete.id, 256)]
            if (target.parent_goal_id != focus or target.status != "active" or delete.id in deleted
                or any(g.parent_goal_id == target.id for g in detail.goals)
                or any(s.goal_id == target.id for s in detail.steps)):
                raise ValueError("ineligible focus child deletion")
            deleted.add(delete.id)
    return useful - abandoned


def _visible_refs(files: Mapping[str, bytes], sheet: dict) -> tuple[set[str], set[str]]:
    # Read typed ID columns only: a test key, handle, file name, or excerpt is never a reference.
    context = strict_json_loads(files[DECISION_CONTEXT_FILENAME])
    annex = strict_json_loads(files[DECISION_ANNEX_FILENAME])
    index = strict_json_loads(files[DECISION_INDEX_FILENAME])
    facts = set(sheet["completion_witness_fact_ids"])
    artifacts = {row["artifact_id"] for row in index["artifacts"]}
    for row in (*context["facts"], *annex["facts"]):
        facts.add(row["id"])
        facts.update(row.get("source_fact_ids", []))
        facts.update(row.get("test_condition_fact_ids") or [])
        artifacts.update(row.get("artifact_ids", []))
        if review := (row.get("assessment") or {}).get("review"):
            facts.add(review["root_fact_id"])
    for row in (*sheet["cards"], *context["open_steps"], *context.get("top_level_goals", [])):
        facts.update(row["from"])
        facts.update(row.get("test_condition_fact_ids") or [])
    for row in (*sheet["recent"], *context.get("unresolved_failures", []), *context.get("inconclusive_tests", {}).get("rows", []),
                *index.get("annex_facts", []), *index.get("finding_summary", []), *index.get("test_results", [])):
        facts.add(row["fact_id"])
        facts.update(row.get("test_condition_fact_ids") or [])
    evidence = context.get("evidence") or {}
    for row in evidence.get("unresolved_conditions", []):
        facts.add(row["fact_id"])
    for row in evidence.get("open_step_reviews", []):
        facts.update([row["from_fact_id"], row["root_fact_id"]])
    for row in evidence.get("relations", []):
        if row["command"] == "supersedes":
            facts.update([row["replaced_fact_id"], row["replacement_fact_id"]])
        else:
            facts.update(row["fact_ids"])
        ref = row["evidence_ref"]
        if ref["kind"] == "artifact":
            artifacts.add(ref["artifact_id"])
        else:
            facts.add(ref["fact_id"])

    def history(groups: dict) -> None:
        for group in groups.values():
            for fact_id, _, _, _, conditions, _ in group["records"]:
                facts.add(fact_id)
                facts.update(conditions or [])

    history(context.get("test_history_initial", {}))
    for name, content in files.items():
        if re.fullmatch(r"decision-test-history-[0-9]+\.json", name):
            history(strict_json_loads(content)["groups"])
        elif name == DECISION_FACT_ORIGINALS_INDEX_FILENAME:
            facts.update(strict_json_loads(line)["fact_id"] for line in content.splitlines())
    return facts, artifacts


def _candidates(raw: list, sheet: dict, files: Mapping[str, bytes], detail: ProjectDetail) -> tuple[ModelConflictCandidate, ...]:
    candidates = _validate_conflict_candidates(raw)
    if not candidates:
        return ()
    validate_frozen_candidate_authority(detail, candidates)
    facts, artifacts = _visible_refs(files, sheet)
    existing = set()
    if isinstance(detail.evidence, EvidenceViewV2):
        for relation in detail.evidence.relations:
            pair = (relation.fact_ids if relation.command != "supersedes" else
                    (relation.replaced_fact_id, relation.replacement_fact_id))
            existing.add(tuple(sorted(pair)))
    for item in raw:
        ids = item["fact_ids"]
        ref = item["evidence_ref"]
        support = ref[ref["kind"] + "_id"]
        for identifier in (*ids, support):
            bounded_text(identifier, 256)
        bounded_text(item["reason"], 512)
        if (ids != sorted(ids) or tuple(ids) in existing or not facts.issuperset(ids)
            or support not in (facts if ref["kind"] == "fact" else artifacts)):
            raise ValueError("invalid frozen conflict pair or support")
    return candidates


def _parse_shadow(
    payload: dict, *, sheet: dict, files: Mapping[str, bytes], frozen: FrozenDecisionSnapshot,
    card_bindings: Mapping[str, dict], max_steps: int,
) -> ParsedDecide:
    if not isinstance(payload, dict) or set(payload) != {"accepted", "data"} or payload["accepted"] is not True:
        raise ValueError("expected one affirmative decision")
    data = payload["data"]
    ordinary_keys = {"steps", "complete", "terminal_limitation", "step_updates", "sub_goals"}
    if not isinstance(data, dict) or set(data) - ordinary_keys - {"review", "conflict_candidates"}:
        raise ValueError("unexpected decide data")
    review = _check_review(data, sheet, frozen)
    candidates = _candidates(data.get("conflict_candidates", []), sheet, files, frozen.detail)
    ordinary = {key: value for key, value in data.items() if key in ordinary_keys}
    if len(ordinary) != 1 and ordinary.keys() & {"complete", "terminal_limitation"}:
        raise ValueError("exclusive disposition")
    for key in ordinary.keys() & {"steps", "step_updates", "sub_goals"}:
        if not isinstance(ordinary[key], list) or not ordinary[key]:
            raise ValueError("expected nonempty mutation array")
    if sum(len(value) if isinstance(value, list) else 1 for value in ordinary.values()) + len(candidates) > 64:
        raise ValueError("too many operations")
    cognition = {"review": data["review"]}
    if "steps" in ordinary:
        cognition["checks"] = [s["check"] for s in ordinary["steps"]]
    if "terminal_limitation" in ordinary:
        cognition["terminal_limitation"] = ordinary["terminal_limitation"]
    if len(canonical_json_bytes(cognition)) > 8192:
        raise ValueError("review exceeds the canonical byte limit")

    useful = set(sheet["frontier"]["focus_open_step_ids"])
    if not useful <= {s.id for s in frozen.open_steps if s.goal_id == review.goal_id}:
        raise ValueError("invalid frozen focus frontier")
    witnesses = sheet["completion_witness_fact_ids"]
    if "complete" in ordinary:
        completion = ShadowPlanCompletion.model_validate(ordinary["complete"], strict=True)
        if (completion.goal_id != review.goal_id or completion.from_ != witnesses
            or not _current_facts(frozen.detail).issuperset(witnesses)
            or any(f.kind == "execution_error" and f.id in witnesses for f in frozen.detail.facts)):
            raise ValueError("invalid completion witness")
        return ParsedDecide("complete", completion.model_dump(by_alias=True), candidates, review)
    if witnesses:
        raise ValueError("a witnessed completion is required")
    if "terminal_limitation" in ordinary:
        raw = ordinary["terminal_limitation"]
        if not isinstance(raw, dict) or set(raw) != {"code", "blocker_ref", "resume_on", "description"}:
            raise ValueError("invalid limitation shape")
        limitation = ShadowPlanTerminalLimitation.model_validate({**raw, "kind": "terminal_limitation"}, strict=True)
        require_citations(limitation.description, review.gap_ref)
        coverage = sheet["coverage"]
        if (useful or limitation.model_dump(exclude={"kind", "description"}) not in sheet["blockers"]
            or (coverage["remaining_allowance"] != 0 and (sheet["cards"] or coverage["omitted_cards"]))
            or (limitation.code == "allowance_exhausted" and coverage["remaining_allowance"] != 0)
            or (limitation.code == "unchanged_inputs" and not (coverage["history_complete"] and coverage["inventory_complete"]))):
            raise ValueError("unwarranted focus limitation")
        return ParsedDecide("terminal_limitation", raw, candidates, review)

    remaining = _administration(ordinary, detail=frozen.detail, focus=review.goal_id, useful=useful)
    identities = ()
    if "steps" in ordinary:
        ordinary["steps"], identities = _steps(ordinary["steps"], sheet=sheet, card_bindings=card_bindings,
                                                frozen=frozen, max_steps=max_steps)
    elif not remaining:
        raise ValueError("wait or administration requires surviving admissible focus work")
    if not ordinary:
        return ParsedDecide("noop", None, candidates, review)
    kind = next(iter(ordinary)) if len(ordinary) == 1 else "mutations"
    return ParsedDecide(kind, ordinary, candidates, review, identities)


def parse_pinned_decide_output(
    stdout: str | None, *, policy: str, contract: str | None, frozen: FrozenDecisionSnapshot,
    files: Mapping[str, bytes], card_bindings: Mapping[str, dict], max_steps: int,
    timed_out: bool = False, provider_failed: bool = False,
) -> ParsedDecide:
    """Parse a recorded answer once. Failure yields no decision, never a limitation or retry."""
    if timed_out or provider_failed or not isinstance(stdout, str):
        raise ValueError("no Decision answer delivered")
    if not _shadow_contract(policy, contract):
        return validate_decide_payload(parse_json_output(stdout), open_steps_empty=not frozen.has_useful_work, max_steps=max_steps)
    try:
        if type(max_steps) is not int or max_steps < 1:
            raise ValueError("invalid pinned step limit")
        return _parse_shadow(strict_json_loads(stdout), sheet=strict_json_loads(files[REVIEW_FILENAME].decode("utf-8")),
                             files=files, frozen=frozen, card_bindings=card_bindings, max_steps=max_steps)
    except (TypeError, ValueError, KeyError, IndexError, RecursionError):
        pass
    # Do not retain untrusted model/evidence text in the diagnostic or its exception context.
    raise ValueError("invalid evidence-review-v1 Decision answer")
