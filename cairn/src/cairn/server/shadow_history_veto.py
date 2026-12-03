"""Non-actuating selected-v5 historical veto. No live route imports this module.

designate_history_relation(frame, card_ref) computes the P14 relation fields from
trusted full history, including for a rubric entry not yet offered on the sheet.
validate_fresh_history_delta checks *all creates or none* under the caller's offline
BEGIN IMMEDIATE. Its trusted loader reads the stored version, graph, history and
admission state with that connection. Neither result type is execution authority.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import hashlib
import sqlite3
from typing import Literal

from cairn.decision_review import (
    MAX_REVIEW_ATTEMPTS, MAX_REVIEW_CARDS, ReviewBlocker, ReviewCandidate, ReviewClaimBasis, ReviewConclusion,
    ReviewInputChange, ReviewRelation,
)
from cairn.dispatcher.shadow_plan import ShadowPlanDeltaRequest, ShadowPlanStepCreate
from cairn.server.decision_review_snapshot import UNUSABLE_REVIEW_CONDITIONS, review_condition_status
from cairn.server.models import Step
from cairn.server.shadow_history import (
    BoundComparison, EvidenceSlot, FrozenVetoFrame, HistoricalTrial, InputAttestation, RubricCheck,
)


@dataclass(frozen=True, slots=True)
class RelationDesignation:
    relation: ReviewRelation
    prior: ReviewConclusion | None = None
    change: ReviewInputChange | None = None

    def card_fields(self) -> dict[str, str]:
        fields = {"relation": self.relation}
        if self.prior is not None:
            fields["prior_step_id"] = self.prior.step_id
        if self.change is not None:
            fields["change_ref"] = self.change.change_ref
        return fields


DenialKind = Literal["repeat_denied", "review_required", "invalid_check", "stale", "needs_attention"]
DenialRule = Literal[
    "invalid_authority", "unknown_card", "unoffered_card", "card_binding", "relation_claim", "sheet_designation",
    "scoped_result_repeat", "unchanged_unanswered", "already_evidenced", "unchanged_covered_material",
    "open_duplicate", "quarantined_duplicate", "batch_duplicate", "uncertain_legacy", "history_incomplete",
    "invalidated_evidence", "independence_unproven", "change_unverified", "slot_not_unmet", "comparison_unmapped",
    "admission_closed", "open_comparison_pending", "stale_basis", "invalid_create_batch",
]


@dataclass(frozen=True, slots=True)
class VetoDenial:
    kind: DenialKind
    rule: DenialRule
    card_ref: str | None = None
    step_id: str | None = None


@dataclass(frozen=True, slots=True)
class CheckedCreateBatch:
    designations: tuple[RelationDesignation, ...]  # In create order. Not an Apply or a reviewed decision.


@dataclass(frozen=True, slots=True)
class RejectedDelta:
    denials: tuple[VetoDenial, ...]
    duplicate_only: bool = False
    next_result: Literal["explicit_wait", "checked_limitation", "review"] | None = None
    blockers: tuple[ReviewBlocker, ...] = ()


def _open(step: Step) -> bool:
    return step.to is None and step.concluded_at is None and not step.abandoned


class _HistoryAtBasis:
    def __init__(self, frame: FrozenVetoFrame):
        self.graph, self.history = frame.snapshot, frame.history
        self.review = self.graph.decision_review
        basis, project = self.review.basis, self.graph.project
        if (self.history.basis != basis or self.history.material_sha256() != self.review.binding_tip
            or (project.id, project.created_at, project.project_epoch) != (
                basis.project_id, basis.project_created_at, basis.project_epoch)):
            raise ValueError("unbound history frame")
        self.facts = {f.id: f for f in self.graph.facts}
        self.steps = {s.id: s for s in self.graph.steps}
        self.cards = {c.card.card_ref: c for c in self.review.cards}
        self.rubric = {c.card_ref: c for c in self.history.rubric}
        self.criteria = {c.criterion_ref: c.criterion_id for c in self.review.criteria}
        if (len(self.facts) != len(self.graph.facts) or len(self.steps) != len(self.graph.steps)
            or len(self.cards) != len(self.review.cards) or len(self.rubric) != len(self.history.rubric)
            or not self.cards.keys() <= self.rubric.keys()
            or len(self.criteria) != len(self.review.criteria) or len(set(self.criteria.values())) != len(self.criteria)):
            raise ValueError("ambiguous or missing authority mapping")
        evidence = self.graph.evidence
        self.assessments = {a.fact_id: a for a in evidence.fact_assessments} if evidence else {}
        self.heads = {h.condition_ref.scope_id: h for h in evidence.condition_heads} if evidence else {}
        trials = self.history.trials
        self.conclusions = {t.conclusion.step_id: t.conclusion for t in trials}
        if any(len({getattr(t.conclusion, key) for t in trials}) != len(trials)
               for key in ("step_id", "fact_id", "event_seq", "execution_id")):
            raise ValueError("ambiguous historical trial")
        for row in self.conclusions.values():
            step, fact = self.steps.get(row.step_id), self.facts.get(row.fact_id)
            if (step is None or fact is None or step.to != fact.id or step.abandoned or not step.concluded_at
                or step.concluded_at > basis.as_of or row.event_seq > basis.basis_seq
                or fact.producer_step_id != step.id or fact.producer_execution_id != row.execution_id):
                raise ValueError("attested trial does not join the committed graph")
        non_trials = set(self.history.non_trial_step_ids)
        terminal = {s.id for s in self.steps.values() if s.to is not None or s.concluded_at is not None}
        if (not non_trials <= terminal or non_trials & self.conclusions.keys()
            or any(f.producer_step_id in non_trials and f.producer_execution_id is not None
                   and self.steps[f.producer_step_id].to == f.id for f in self.facts.values())):
            raise ValueError("invalid non-trial disposition")
        focus = sorted((row for row in self.conclusions.values()
                        if (row.recorded_goal_id or self.steps[row.step_id].goal_id) == self.review.goal_id),
                       key=lambda row: row.event_seq, reverse=True)
        self.history_gap = (bool(terminal - non_trials - self.conclusions.keys())
                            or len(focus) != self.review.coverage.total_focus_concluded
                            or tuple(focus[:MAX_REVIEW_ATTEMPTS]) != self.review.recent)
        if (len({c.change.change_ref for c in self.history.changes}) != len(self.history.changes)
            or any(c.change.event_seq > basis.basis_seq for c in self.history.changes)
            or any(w.event_seq > basis.basis_seq for w in self.history.witnesses)):
            raise ValueError("ambiguous or post-basis attestation")
        if (len({o.step_id for o in self.history.open_checks}) != len(self.history.open_checks)
            or any(o.step_id not in self.steps or not _open(self.steps[o.step_id]) for o in self.history.open_checks)):
            raise ValueError("invalid open record binding")
        frontier = self.review.frontier
        self.focus_open = set(frontier.focus_open_step_ids)
        self.quarantine = set(self.graph.reconciliation_required_step_ids)
        if (self.focus_open & self.quarantine or len(self.focus_open) != frontier.focus_open_count
            or len(self.focus_open) != len(frontier.focus_open_step_ids) or len(self.focus_open) > frontier.project_open_count
            or len(self.quarantine) != frontier.project_quarantine_count
            or any(sid not in self.steps or not _open(self.steps[sid]) or self.steps[sid].goal_id != self.review.goal_id
                   for sid in self.focus_open)):
            raise ValueError("invalid focus frontier")
        if any(not self.bound_to_card(self.rubric[ref], offered) for ref, offered in self.cards.items()):
            raise ValueError("offered card differs from the trusted slot or comparator")

    def current(self, fid: str) -> bool:
        return fid in self.facts and review_condition_status(self.assessments.get(fid)) not in UNUSABLE_REVIEW_CONDITIONS

    def records_exist(self, q: BoundComparison) -> bool:
        return all(o.record.fact_id in self.facts and o.record.artifact_id in self.facts[o.record.fact_id].artifact_ids
                   for o in q.operands) and all(c.fact_id in self.facts for c in q.conditions)

    def usable(self, q: BoundComparison) -> bool:
        return (self.records_exist(q) and all(self.current(o.record.fact_id) and self.facts[o.record.fact_id].kind != "execution_error"
                                             for o in q.operands)
                and all(self.current(c.fact_id) and c.head.scope_id in self.heads
                        and self.heads[c.head.scope_id].condition_ref == c.head
                        and self.assessments.get(c.fact_id) is not None and self.assessments[c.fact_id].bound_ref == c.head
                        for c in q.conditions))

    def bound_to_card(self, rule: RubricCheck, offered: ReviewCandidate) -> bool:
        card, binding, q = offered.card, offered.binding, rule.comparison
        return (card.goal_id == self.review.goal_id and self.criteria.get(binding.criterion_ref) == rule.slot.criterion_id
                and (binding.subject_id, binding.slot_id) == (rule.slot.subject_id, rule.slot.slot_id)
                and card.strategy_class == q.strategy_class and binding.predicate == q.predicate
                and set(binding.operands) == {o.record for o in q.operands}
                and {(h.scope_id, h.generation) for h in binding.condition_heads}
                == {(c.head.scope_id, c.head.generation) for c in q.conditions}
                and set(card.test_condition_fact_ids) == {c.fact_id for c in q.conditions})

    def mapped(self, trial: HistoricalTrial) -> bool:
        q, row = trial.comparison, trial.conclusion
        step, fact = self.steps[row.step_id], self.facts[row.fact_id]
        return (q is not None and row.strategy_class == q.strategy_class and q.independent_operands()
                and self.records_exist(q) and {o.record.fact_id for o in q.operands} <= set(step.from_)
                and step.test_key is not None and fact.test_key == step.test_key and fact.test_result is not None
                and step.test_condition_fact_ids is not None and fact.test_condition_fact_ids is not None
                and set(step.test_condition_fact_ids) == set(fact.test_condition_fact_ids) == {c.fact_id for c in q.conditions})

    def witnessed(self, rule: RubricCheck) -> bool:
        return any(w.slot == rule.slot and w.current and w.issuer in ("operator", "verifier")
                   and w.comparison.same_inputs(rule.comparison) and self.usable(w.comparison) and self.current(w.fact_id)
                   and self.facts[w.fact_id].kind not in ("execution_error", "negative_result")
                   and self.facts[w.fact_id].test_result in (None, "supported") for w in self.history.witnesses)

    def open_match(self, rule: RubricCheck, offered: ReviewCandidate | None) -> VetoDenial | None:
        matches = set()
        pending = None
        for row in self.history.open_checks:
            if row.slot != rule.slot:
                continue
            step, q = self.steps[row.step_id], row.comparison
            if (step.test_key is None or step.test_condition_fact_ids is None or not self.records_exist(q)
                or set(step.test_condition_fact_ids) != {c.fact_id for c in q.conditions}
                or not {o.record.fact_id for o in q.operands} <= set(step.from_)):
                pending = VetoDenial("review_required", "uncertain_legacy", rule.card_ref, step.id)
            elif q.same_inputs(rule.comparison):
                matches.add(step.id)
            else:
                pending = VetoDenial("review_required", "open_comparison_pending", rule.card_ref, step.id)
        if offered:
            card = offered.card
            matches.update(s.id for s in self.steps.values() if _open(s) and (
                s.test_key == card.test_key or (s.goal_id == card.goal_id and s.description == card.description
                                               and tuple(sorted(s.from_)) == card.sources)))
        if not matches:
            return pending
        sid = min(matches & self.focus_open or matches)
        why = "quarantined_duplicate" if sid in self.quarantine else "open_duplicate"
        return VetoDenial("repeat_denied", why, rule.card_ref, sid)

    def verified_change(self, rule: RubricCheck, prior: HistoricalTrial, event: InputAttestation) -> bool:
        before, after = prior.comparison, rule.comparison
        record = event.change
        if (not event.current or event.slot != rule.slot or event.prior_step_id != prior.conclusion.step_id
            or not prior.conclusion.event_seq < record.event_seq <= self.review.basis.basis_seq
            or not self.current(record.fact_id) or record.fact_id == prior.conclusion.fact_id
            or not event.before.same_attestation(before) or not event.after.same_attestation(after)):
            return False
        roles = [role for role, o in after.roles.items() if (
            o.record.content_sha256, o.covered_value, o.lineage_id
        ) != (before.roles[role].record.content_sha256, before.roles[role].covered_value, before.roles[role].lineage_id)]
        scopes = [scope for scope, c in after.scopes.items() if (c.head, c.covered_value) != (
            before.scopes[scope].head, before.scopes[scope].covered_value)]
        if event.kind == "record_replacement" and event.issuer == "operator" and len(roles) == 1 and not scopes:
            old, new = before.roles[roles[0]], after.roles[roles[0]]
            source = self.facts[record.fact_id]
            return (new.record.fact_id == record.fact_id and old.record.fact_id != new.record.fact_id
                    and old.record.artifact_id != new.record.artifact_id and old.record.content_sha256 != new.record.content_sha256
                    and old.covered_value != new.covered_value and source.producer_step_id is None
                    and source.producer_execution_id is None and source.kind == "observation")
        if event.kind == "condition_advance" and event.issuer in ("operator", "verifier") and len(scopes) == 1 and not roles:
            scope = scopes[0]
            old, new = before.scopes[scope], after.scopes[scope]
            return (new.fact_id == record.fact_id and old.head.generation < new.head.generation
                    and old.covered_value != new.covered_value and self.heads[scope].version_event.event_seq == record.event_seq)
        return False

    def independent_followup(self, rule: RubricCheck, prior: HistoricalTrial) -> bool:
        q, old = rule.comparison, prior.comparison
        if (prior.slot.criterion_id != rule.slot.criterion_id or prior.slot.subject_id != rule.slot.subject_id
            or old.strategy_class == q.strategy_class or not self.usable(old) or not self.current(prior.conclusion.fact_id)
            or self.facts[prior.conclusion.fact_id].test_result not in ("supported", "not_observed")):
            return False
        # A second record must introduce an independent attested origin AND different contents.
        independent = any(o.lineage_id not in {p.lineage_id for p in old.operands}
                          and o.record.content_sha256 not in {p.record.content_sha256 for p in old.operands}
                          and self.facts[o.record.fact_id].producer_execution_id is None
                          and self.facts[o.record.fact_id].producer_step_id is None
                          and self.facts[o.record.fact_id].kind == "observation" for o in q.operands)
        if not independent or q.strategy_class != "cross_record":
            return independent
        return any(o.record.content_sha256 == p.record.content_sha256 and o.lineage_id == p.lineage_id
                   and o.record.field == p.record.field for o in q.operands for p in old.operands)

    def designate(self, ref: str) -> RelationDesignation | VetoDenial:
        rule = self.rubric.get(ref)
        if rule is None:
            return VetoDenial("invalid_check", "unknown_card", ref)
        q, offered = rule.comparison, self.cards.get(ref)
        if not self.usable(q) or offered and not all(self.current(fid) for fid in (*offered.card.sources, *offered.card.test_condition_fact_ids)):
            return VetoDenial("review_required", "invalidated_evidence", ref)
        if not q.independent_operands():
            return VetoDenial("review_required", "independence_unproven", ref)
        if self.witnessed(rule):
            return VetoDenial("repeat_denied", "already_evidenced", ref)
        if not rule.unmet or rule.slot.criterion_id not in self.criteria.values():
            return VetoDenial("review_required", "slot_not_unmet", ref)
        if (not self.history.admission_open or self.graph.project.status != "active"
            or not any(g.id == self.review.goal_id and g.status == "active" for g in self.graph.goals)):
            return VetoDenial("review_required", "admission_closed", ref)
        if duplicate := self.open_match(rule, offered):
            return duplicate
        if self.review.coverage.remaining_allowance == 0:
            return VetoDenial("review_required", "admission_closed", ref)
        predecessor = rule.independent_of
        related = [t for t in self.history.trials if t.slot in (None, rule.slot, predecessor.slot if predecessor else None)]
        mapped = [t for t in related if t.slot is not None and self.mapped(t)]
        same = sorted((t for t in mapped if t.slot == rule.slot and q.same_comparator(t.comparison)),
                      key=lambda t: t.conclusion.event_seq, reverse=True)
        # Any exact older match counts, not just the predecessor and never just recent[].
        for prior in same:
            if q.same_inputs(prior.comparison):
                row = prior.conclusion
                if not self.current(row.fact_id) or not self.usable(prior.comparison):
                    return VetoDenial("review_required", "invalidated_evidence", ref, row.step_id)
                settled = self.facts[row.fact_id].test_result in ("supported", "not_observed")
                return VetoDenial("repeat_denied", "scoped_result_repeat" if settled else "unchanged_unanswered", ref, row.step_id)
        if len(mapped) != len(related):
            return VetoDenial("review_required", "uncertain_legacy", ref)
        if self.history_gap or not rule.comparable_history_complete:
            return VetoDenial("review_required", "history_incomplete", ref)

        # 1. Previously used this slot/comparator: only a verified change can reopen it.
        if same:
            prior = same[0]
            old = prior.comparison
            if (all((o.covered_value, o.lineage_id) == (old.roles[o.role].covered_value, old.roles[o.role].lineage_id)
                    for o in q.operands)
                and all(c.head == old.scopes[c.head.scope_id].head and c.covered_value == old.scopes[c.head.scope_id].covered_value
                        for c in q.conditions)):
                return VetoDenial("repeat_denied", "unchanged_covered_material", ref, prior.conclusion.step_id)
            changes = [c.change for c in self.history.changes if self.verified_change(rule, prior, c)]
            if len(changes) != 1 or offered and changes[0].fact_id not in offered.card.sources:
                return VetoDenial("review_required", "change_unverified", ref, prior.conclusion.step_id)
            return RelationDesignation("changed_input", prior.conclusion, changes[0])

        # 2. The rubric, not a model-selected class or a coincident title, names the obligation being corroborated.
        if predecessor is not None:
            prior = max((t for t in mapped if t.slot == predecessor.slot and predecessor.comparison.same_comparator(t.comparison)),
                        key=lambda t: t.conclusion.event_seq, default=None)
            if prior is None or not predecessor.comparison.same_inputs(prior.comparison) or not self.independent_followup(rule, prior):
                return VetoDenial("review_required", "independence_unproven", ref, prior.conclusion.step_id if prior else None)
            return RelationDesignation("different_class", prior.conclusion)

        # 3. A truly untouched, predeclared slot with complete coverage. No fall-through from either predecessor.
        if mapped:
            return VetoDenial("review_required", "comparison_unmapped", ref)
        if not (self.review.coverage.history_complete and self.review.coverage.inventory_complete):
            return VetoDenial("review_required", "history_incomplete", ref)
        return RelationDesignation("first")


def designate_history_relation(frame: FrozenVetoFrame, card_ref: str) -> RelationDesignation | VetoDenial:
    """Return computed card/binding fields or a system denial. The relation on an offered card is not an input."""
    try:
        return _HistoryAtBasis(frame).designate(card_ref)
    except ValueError:
        return VetoDenial("needs_attention", "invalid_authority", card_ref)


def _check_create(history: _HistoryAtBasis, step: ShadowPlanStepCreate) -> RelationDesignation | VetoDenial:
    check = step.check
    ref = check.card_ref
    computed = history.designate(ref)
    if isinstance(computed, VetoDenial):
        return computed
    offered = history.cards.get(ref)
    if offered is None:
        return VetoDenial("invalid_check", "unoffered_card", ref)
    card = offered.card
    if (computed.relation != card.relation or computed.prior != offered.binding.prior or computed.change != offered.binding.change):
        return VetoDenial("needs_attention", "sheet_designation", ref)
    if computed.card_fields() != check.model_dump(include={"relation", "change_ref", "prior_step_id"}):
        return VetoDenial("invalid_check", "relation_claim", ref)
    if (step.goal_id != card.goal_id or tuple(step.from_) != card.sources or check.strategy_class != card.strategy_class
        or step.description != card.description or step.test_key != card.test_key or step.test_question != card.test_question
        or step.test_method != card.test_method or tuple(step.test_condition_fact_ids) != card.test_condition_fact_ids
        or check.model_dump(include={"expect_case", "falsify_case", "unknown_case"}) != card.cases.model_dump()):
        return VetoDenial("invalid_check", "card_binding", ref)
    return computed


def _check_batch(history: _HistoryAtBasis, delta: ShadowPlanDeltaRequest) -> CheckedCreateBatch | RejectedDelta:
    review, basis = history.review, history.review.basis
    if ((delta.basis.event_seq, delta.basis.knowledge_revision, delta.basis.planning_revision, delta.basis.snapshot_sha256)
        != (basis.basis_seq, basis.knowledge_revision, basis.planning_revision, hashlib.sha256(history.graph.canonical_bytes()).hexdigest())
        or delta.review.goal_id != review.goal_id):
        return RejectedDelta((VetoDenial("invalid_check", "card_binding"),))
    if not 1 <= len(delta.steps) <= min(MAX_REVIEW_CARDS, review.resources.max_steps):
        return RejectedDelta((VetoDenial("invalid_check", "invalid_create_batch"),))
    denials, designations = [], []
    slots: set[EvidenceSlot] = set()
    keys, open_identities = set(), set()
    for step in delta.steps:
        result = _check_create(history, step)
        if isinstance(result, VetoDenial):
            denials.append(result)
            continue
        slot = history.rubric[step.check.card_ref].slot
        identity = (step.goal_id, step.description, tuple(sorted(step.from_)))
        if slot in slots or step.test_key in keys or identity in open_identities:
            denials.append(VetoDenial("invalid_check", "batch_duplicate", step.check.card_ref))
        else:
            designations.append(result)
        slots.add(slot)
        keys.add(step.test_key)
        open_identities.add(identity)
    if not denials:
        return CheckedCreateBatch(tuple(designations))
    duplicates = (not designations and not (delta.step_updates or delta.sub_goals or delta.conflict_candidates)
                  and all(d.kind == "repeat_denied" for d in denials))
    if duplicates:
        if all(d.rule == "open_duplicate" and d.step_id in history.focus_open for d in denials):
            return RejectedDelta(tuple(denials), True, "explicit_wait")
        if not (history.focus_open or review.cards or review.coverage.omitted_cards) and review.blockers:
            # A held-only collision is a reconciliation issue, not evidence exhaustion. Never author a limitation.
            held = any(d.rule == "quarantined_duplicate" for d in denials)
            blockers = tuple(b for b in review.blockers if not held or b.code == "reconciliation_required")
            if blockers and not any(d.rule == "already_evidenced" for d in denials):
                return RejectedDelta(tuple(denials), True, "checked_limitation", blockers)
    review_needed = duplicates or any(d.kind == "review_required" for d in denials)
    return RejectedDelta(tuple(denials), duplicates, "review" if review_needed else None)


ReadCurrentVetoFrame = Callable[[sqlite3.Connection, ReviewClaimBasis], FrozenVetoFrame | None]


def validate_fresh_history_delta(
    conn: sqlite3.Connection, *, frozen: FrozenVetoFrame, delta: ShadowPlanDeltaRequest, read_current: ReadCurrentVetoFrame,
) -> CheckedCreateBatch | RejectedDelta:
    """Read-only preflight; caller retains BEGIN IMMEDIATE through its own all-or-nothing offline record write.

    The trusted source resolves (project ID, creation instant, execution ID), returning the current
    coherent frame or None for a no-longer-current claim. Corrupt storage raises, never looks empty.
    Only create-bearing deltas are accepted here; other shadow contract checks are separate.
    """
    if not conn.in_transaction:
        raise ValueError("fresh history veto requires a caller-owned BEGIN IMMEDIATE")
    try:
        _HistoryAtBasis(frozen)
        frozen_graph = frozen.snapshot.canonical_bytes()
        frozen_history = frozen.history.model_dump(mode="json")
        current = read_current(conn, frozen.history.basis)
        if current is None:
            return RejectedDelta((VetoDenial("stale", "stale_basis"),))
        checked = _HistoryAtBasis(current)
        if current.snapshot.canonical_bytes() != frozen_graph or current.history.model_dump(mode="json") != frozen_history:
            return RejectedDelta((VetoDenial("stale", "stale_basis"),))
    except (ValueError, sqlite3.Error):
        return RejectedDelta((VetoDenial("needs_attention", "invalid_authority"),))
    return _check_batch(checked, delta)
