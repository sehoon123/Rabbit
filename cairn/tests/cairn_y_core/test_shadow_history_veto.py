"""Cognition §7: offline checklist fixtures. No prompts, workers, Apply or target-facing output."""

from __future__ import annotations

import hashlib
import sqlite3

import pytest

from cairn.decision_review import ReviewBlocker, ReviewCandidate, ReviewInputChange, ReviewOperand, ReviewPredicate, ShadowDecisionSnapshot
from cairn.dispatcher.shadow_plan import ShadowPlanDeltaRequest
from cairn.server.decision_review_snapshot import project_frozen_decision_review
from cairn.server.models import (
    ConditionRef, EvidenceAuditRef, EvidenceConditionHead, EvidenceFactAssessment, EvidenceView, Fact, Finding,
)
from cairn.server.shadow_history import (
    BoundComparison, BoundCondition, ComparableHistory, EvidenceSlot, FrozenVetoFrame, HistoricalTrial, InputAttestation,
    OpenRecordCheck, PriorComparison, RoleOperand, RubricCheck, SlotWitness,
)
from cairn.server.shadow_history_veto import (
    CheckedCreateBatch, RejectedDelta, RelationDesignation, VetoDenial, designate_history_relation, validate_fresh_history_delta,
)

from conftest import make_project, make_step
from test_decision_review_sheet import (
    ACTIVATION, AS_OF, make_review_attempt, make_review_authority, make_review_candidate, review_resources,
)


SLOT = EvidenceSlot(criterion_id="checklist-approval-v1", subject_id="signed-checklist", slot_id="approval-field")
OTHER = SLOT.model_copy(update={"slot_id": "independent-approval"})
SCOPE = "ecs_" + "1" * 32


def operand(name="a", *, role="primary", field="approval", value="READY", contents=None, lineage="checklist"):
    return RoleOperand(role=role, covered_value=value, lineage_id=lineage, record=ReviewOperand(
        fact_id="input-" + name, artifact_id="artifact-" + name, content_sha256=hashlib.sha256((contents or name).encode()).hexdigest(),
        provenance_ref="source-" + name, field=field,
    ))


def comparison(*records, conditions=()):
    return BoundComparison(
        strategy_class="cross_record" if len(records) == 2 else "read_field", operands=records or (operand(),),
        predicate=ReviewPredicate(operator="fields_equal" if len(records) == 2 else "equals", value=None if len(records) == 2 else "READY"),
        conditions=conditions,
    )


class Inventory:
    def __init__(self):
        self.graph = make_project()
        self.graph.project.created_at = self.graph.goals[0].created_at = ACTIVATION
        self.foci = make_review_authority(self.graph)
        self.rules, self.trials, self.changes, self.witnesses, self.opens = [], [], [], [], []
        self.non_trials, self.admissible, self.blockers = (), (), ()
        self.history_complete = self.inventory_complete = self.admission = True

    def records(self, q):
        for o in q.operands:
            if not any(f.id == o.record.fact_id for f in self.graph.facts):
                self.graph.facts.append(Fact(id=o.record.fact_id, artifact_ids=[o.record.artifact_id], description="signed record"))
        for c in q.conditions:
            if not any(f.id == c.fact_id for f in self.graph.facts):
                self.graph.facts.append(Fact(id=c.fact_id, description="operator condition"))

    def rule(self, *, ref="r1", q=None, slot=SLOT, **kwargs):
        q = q or comparison()
        self.records(q)
        r = RubricCheck(card_ref=ref, slot=slot, comparison=q, **({"unmet": True, "comparable_history_complete": True} | kwargs))
        self.rules.append(r)
        return r

    def trial(self, seq, *, q=None, slot=SLOT, result="supported", goal="g001"):
        q = q or comparison()
        self.records(q)
        row, step, fact = make_review_attempt(seq, result=result, goal_id=goal)
        step.from_ = [o.record.fact_id for o in q.operands]
        step.test_key, step.test_question = fact.test_key, fact.test_question
        fact.test_condition_fact_ids = step.test_condition_fact_ids = [c.fact_id for c in q.conditions] if fact.test_key else None
        self.graph.steps.append(step)
        self.graph.facts.append(fact)
        t = HistoricalTrial(conclusion=row.model_copy(update={"strategy_class": q.strategy_class}), slot=slot, comparison=q)
        self.trials.append(t)
        return t

    def replace(self, prior, rule, *, seq=19, fact_id=None, kind="record_replacement", **kwargs):
        attestation = InputAttestation(
            slot=rule.slot, prior_step_id=prior.conclusion.step_id, before=prior.comparison, after=rule.comparison,
            change=ReviewInputChange(change_ref="w2", event_seq=seq, fact_id=fact_id or rule.comparison.operands[0].record.fact_id,
                                    description="The named input changed."), kind=kind,
            **({"issuer": "operator", "current": True} | kwargs),
        )
        self.changes.append(attestation)
        return attestation

    def offer(self, rule, designation=None):
        q = rule.comparison
        seed = make_review_candidate()
        d = designation or RelationDesignation("first")
        card = seed.card.model_copy(update={
            "card_ref": rule.card_ref, "strategy_class": q.strategy_class, "sources": tuple(sorted({o.record.fact_id for o in q.operands}
                | {c.fact_id for c in q.conditions})), "test_key": "rotated-key-" + rule.card_ref, "description": "rephrased " + rule.card_ref,
            "test_condition_fact_ids": tuple(sorted(c.fact_id for c in q.conditions)), **d.card_fields(),
        })
        binding = seed.binding.model_copy(update={
            "subject_ref": "renamed-subject", "slot_ref": "renumbered-" + rule.card_ref,
            "subject_id": rule.slot.subject_id, "slot_id": rule.slot.slot_id, "predicate": q.predicate,
            "operands": tuple(o.record for o in q.operands), "condition_heads": tuple(c.head for c in q.conditions),
            "prior": d.prior, "change": d.change,
        })
        return ReviewCandidate(card=card, binding=binding)

    def frame(self, *offers):
        h = ComparableHistory(basis=self.foci.basis, rubric=tuple(self.rules), trials=tuple(self.trials),
                              changes=tuple(self.changes), witnesses=tuple(self.witnesses), open_checks=tuple(self.opens),
                              non_trial_step_ids=self.non_trials, admission_open=self.admission)
        focus = self.foci.eligible_foci[0].model_copy(update={
            "candidates": offers, "blockers": self.blockers, "history_complete": self.history_complete,
            "inventory_complete": self.inventory_complete,
        })
        authority = self.foci.model_copy(update={"eligible_foci": (focus,), "conclusions": tuple(t.conclusion for t in self.trials),
                                                  "admissible_step_ids": self.admissible, "binding_tip": h.material_sha256()})
        review = project_frozen_decision_review(self.graph, authority, review_resources())
        return FrozenVetoFrame(snapshot=ShadowDecisionSnapshot(**dict(self.graph), decision_review=review), history=h)


def outcome(inv, ref="r1"):
    return designate_history_relation(inv.frame(), ref)


def assert_denied(out, kind, rule):
    assert isinstance(out, VetoDenial)
    assert (out.kind, out.rule) == (kind, rule)


def delta(frame, *cards, **other):
    review = frame.snapshot.decision_review
    latest = review.recent[:1]
    # Only the create veto is under test. Construct a strict normalized shadow delta, not a prompt.
    review_fields = dict(goal_id=review.goal_id, window=review.window.model_dump(), missing=review.missing, gap_ref=review.gap_ref,
                         recent=[], statement=f"{review.gap_ref} remains unverified" + "".join(" " + r.fact_id for r in latest))
    return ShadowPlanDeltaRequest.model_validate({"basis": {
        "snapshot_sha256": hashlib.sha256(frame.snapshot.canonical_bytes()).hexdigest(), "event_seq": review.basis.basis_seq,
        "knowledge_revision": review.basis.knowledge_revision, "planning_revision": review.basis.planning_revision,
    }, "review": review_fields, "steps": [{
        "client_key": f"c{i}", "goal_id": c.goal_id, "from": list(c.sources), "description": c.description,
        "test_key": c.test_key, "test_question": c.test_question, "test_condition_fact_ids": list(c.test_condition_fact_ids),
        "check": {**c.model_dump(include={"card_ref", "strategy_class", "relation", "prior_step_id", "change_ref"}),
                  **c.cases.model_dump(), "why": " ".join(x for x in (c.card_ref, c.prior_step_id, c.change_ref) if x)},
    } for i, c in enumerate(cards)], **other}, strict=True)


@pytest.mark.parametrize("result,reason", [("supported", "scoped_result_repeat"), ("not_observed", "scoped_result_repeat"),
                                            ("inconclusive", "unchanged_unanswered"), ("execution_error", "unchanged_unanswered")])
def test_designate_history_relation_rejects_oldest_concluded_rephrase(result, reason):
    inv = Inventory()
    inv.graph.goals.append(inv.graph.goals[0].model_copy(update={"id": "child", "parent_goal_id": "g001"}))
    old = inv.trial(4, result=result, goal="child")
    for seq in range(5, 11):
        inv.trial(seq, slot=OTHER)
    inv.graph.facts.append(Fact(id="late", description="a later unrelated Fact", created_at=AS_OF))
    # Different display IDs and premises, same content and stable role/slot. The prior predates every visible row.
    rule = inv.rule(q=comparison(operand("copy", contents="a", lineage="renamed-copy")))
    card = inv.offer(rule)
    card = card.model_copy(update={"card": card.card.model_copy(update={"sources": tuple(sorted((*card.card.sources, "late")))})})
    frame = inv.frame(card)
    assert [r.event_seq for r in frame.snapshot.decision_review.recent] == [10, 9, 8, 7]
    denied = designate_history_relation(frame, rule.card_ref)
    assert_denied(denied, "repeat_denied", reason)
    assert denied.step_id == old.conclusion.step_id
    assert old.conclusion.fact_id in {f.id for f in inv.graph.facts}  # No merging or deleting old evidence.


def test_designate_history_relation_first_is_for_the_stable_obligation_not_title_key_class_or_finding():
    inv = Inventory()
    inv.trial(7, slot=OTHER)
    inv.graph.findings.append(Finding(id="finding", title="approval", description="same endpoint and title", fact_id="f010", created_at=AS_OF))
    rule = inv.rule()
    assert designate_history_relation(inv.frame(inv.offer(rule)), rule.card_ref).card_fields() == {"relation": "first"}


@pytest.mark.parametrize("gap", ["history_complete", "inventory_complete", "slot_history", "missing_trial", "unmapped_slot",
                                 "unmapped_comparator", "step_identity", "fact_identity", "conditions", "untyped_result"])
def test_designate_history_relation_missing_is_not_known_empty_or_a_repeat(gap):
    inv = Inventory()
    inv.rule(comparable_history_complete=gap != "slot_history")
    if gap in ("history_complete", "inventory_complete"):
        setattr(inv, gap, False)
    if gap not in ("history_complete", "inventory_complete", "slot_history"):
        t = inv.trial(8)
        if gap == "missing_trial":
            inv.trials.clear()  # Graph still contains the terminal Step/Fact.
        elif gap.startswith("unmapped"):
            inv.trials[0] = t.model_copy(update={"slot" if gap == "unmapped_slot" else "comparison": None})
        else:
            record = inv.graph.steps[0] if gap == "step_identity" else next(f for f in inv.graph.facts if f.id == t.conclusion.fact_id)
            if gap == "conditions":
                record.test_condition_fact_ids = ["origin"]  # Not the Step's known empty set.
            elif gap == "untyped_result":
                record.test_result = None
            else:
                record.test_key = record.test_question = record.test_condition_fact_ids = None
    out = outcome(inv)
    assert_denied(out, "review_required", "history_incomplete" if gap in (
        "history_complete", "inventory_complete", "slot_history", "missing_trial") else "uncertain_legacy")


def test_designate_history_relation_return_to_old_inputs_checks_more_than_the_latest_predecessor():
    inv = Inventory()
    first = inv.trial(8, result="not_observed")
    later = inv.trial(15, q=comparison(operand("b", value="PENDING")))
    r = inv.rule()
    inv.replace(later, r)
    assert outcome(inv) == VetoDenial("repeat_denied", "scoped_result_repeat", r.card_ref, first.conclusion.step_id)


def test_designate_history_relation_uncertain_legacy_with_a_proven_distinct_slot_does_not_ban():
    inv = Inventory()
    inv.rule()
    t = inv.trial(8, slot=OTHER, result=None)
    inv.trials[0] = t.model_copy(update={"comparison": None})
    assert outcome(inv).card_fields() == {"relation": "first"}


def test_designate_history_relation_current_alias_does_not_make_an_invalidated_historical_source_proof():
    inv = Inventory()
    inv.trial(9, result="supported")
    inv.rule(q=comparison(operand("alias", contents="a")))
    invalid_fact(inv, "input-a")
    assert_denied(outcome(inv), "review_required", "invalidated_evidence")


def test_designate_history_relation_role_order_is_not_operand_identity_and_swap_is_not_new():
    inv = Inventory()
    a, b = operand(), operand("b", role="witness", lineage="log")
    old = inv.trial(4, q=comparison(a, b))
    inv.rule(q=comparison(b, a))
    assert_denied(outcome(inv), "repeat_denied", "scoped_result_repeat")
    inv.rules.clear()
    inv.rule(q=comparison(a.model_copy(update={"role": "witness"}), b.model_copy(update={"role": "primary"})))
    out = outcome(inv)
    assert_denied(out, "review_required", "change_unverified")
    assert out.step_id == old.conclusion.step_id


def test_designate_history_relation_independent_comparison_of_an_answer_uses_latest_comparable_step():
    inv = Inventory()
    inv.trial(12)
    expected = inv.trial(18)
    inv.trial(22, q=comparison(operand("c", field="release")))  # Different question on the same slot.
    inv.trial(5)  # Input order is not committed order.
    q = comparison(operand(), operand("b", role="audit", lineage="ledger"))
    rule = inv.rule(slot=OTHER, q=q, independent_of=PriorComparison(slot=SLOT, comparison=comparison()))
    d = outcome(inv)
    assert d.card_fields() == {"relation": "different_class", "prior_step_id": expected.conclusion.step_id}
    assert inv.frame(inv.offer(rule, d)).snapshot.decision_review.cards[0].binding.prior == expected.conclusion
    inv.trial(23, q=q, slot=OTHER, result="execution_error")  # Same comparison now wins over the independent predecessor.
    assert_denied(outcome(inv), "repeat_denied", "unchanged_unanswered")


@pytest.mark.parametrize("unproved", ["same_file", "same_lineage", "no_independent_role", "no_predecessor", "no_answer",
                                      "unmet_unknown", "wrong_criterion", "unrelated_record", "self_published", "not_predeclared"])
def test_designate_history_relation_different_class_is_not_a_label(unproved):
    inv = Inventory()
    q = comparison(operand(), operand("b", role="audit", lineage="checklist" if unproved == "same_lineage" else "ledger",
                                      contents="a" if unproved == "same_file" else "b"))
    if unproved == "no_independent_role":
        q = q.model_copy(update={"operands": q.operands[:1]})
    if unproved == "unrelated_record":
        q = comparison(operand("unrelated"), q.operands[1])
    mapped_slot = SLOT if unproved != "wrong_criterion" else SLOT.model_copy(update={"criterion_id": "other-criterion"})
    if unproved != "no_predecessor":
        inv.trial(9, slot=mapped_slot, result="inconclusive" if unproved == "no_answer" else "supported")
    inv.rule(slot=OTHER if unproved != "not_predeclared" else SLOT, q=q, unmet=unproved != "unmet_unknown",
             independent_of=None if unproved == "not_predeclared" else PriorComparison(slot=mapped_slot, comparison=comparison()))
    if unproved == "self_published":
        next(f for f in inv.graph.facts if f.id == "input-b").producer_step_id = "publisher"
    assert_denied(outcome(inv), "review_required", {"unmet_unknown": "slot_not_unmet", "not_predeclared": "comparison_unmapped"}.get(
        unproved, "independence_unproven"))


def changed_fixture():
    inv = Inventory()
    prior = inv.trial(14, q=comparison(operand("a", value=None)), result="inconclusive")
    rule = inv.rule(q=comparison(operand("b", value="READY")))
    return inv, prior, rule


def test_designate_history_relation_exactly_one_changed_input_and_never_model_selected():
    inv, prior, rule = changed_fixture()
    attestation = inv.replace(prior, rule)
    draft = inv.frame(inv.offer(rule))  # The seed says first. The designation algorithm does not consult that field.
    computed = designate_history_relation(draft, rule.card_ref)
    assert computed.card_fields() == {"relation": "changed_input", "prior_step_id": "s014", "change_ref": "w2"}
    assert computed.change == attestation.change
    frame = inv.frame(inv.offer(rule, computed))
    accepted = validate_in_store(frame, delta(frame, frame.snapshot.decision_review.cards[0].card))
    assert accepted == CheckedCreateBatch((computed,))
    bad_sheet_delta = delta(draft, draft.snapshot.decision_review.cards[0].card)
    assert_denied(validate_in_store(draft, bad_sheet_delta).denials[0], "needs_attention", "sheet_designation")
    for wrong in (inv.offer(rule).card, inv.offer(rule, computed).card.model_copy(update={"change_ref": "other"}),
                  inv.offer(rule, computed).card.model_copy(update={"prior_step_id": "s999"})):
        assert_denied(validate_in_store(frame, delta(frame, wrong)).denials[0], "invalid_check", "relation_claim")
    inv.trial(22, q=rule.comparison, result="execution_error")
    assert_denied(outcome(inv), "repeat_denied", "unchanged_unanswered")


@pytest.mark.parametrize("fault", ["absent_change", "same_event", "older_event", "worker", "unverified", "publication", "result_rewrite",
                                   "revoked", "unrelated_fact", "other_slot", "different_pre", "different_post", "wrong_prior", "self_published",
                                   "metadata_only", "same_bytes_new_id", "invalidated", "later_same_comparison", "unproved_second_change"])
def test_designate_history_relation_changed_input_requires_causal_relevant_bound_material(fault):
    inv, prior, rule = changed_fixture()
    if fault in ("metadata_only", "same_bytes_new_id", "unproved_second_change"):
        inv.rules.clear()
        q = (comparison(operand("b", value=None, contents="a" if fault == "same_bytes_new_id" else "b"))
             if fault != "unproved_second_change" else comparison(operand("b"), operand("d", role="audit", lineage="other")))
        rule = inv.rule(q=q)
        if fault == "unproved_second_change":
            inv.trials.clear()
            inv.graph.steps.clear()
            inv.graph.facts = [f for f in inv.graph.facts if not f.producer_execution_id]
            prior = inv.trial(14, q=comparison(operand("a", value=None), operand("c", role="audit", lineage="other")), result="inconclusive")
    a = inv.replace(prior, rule, seq={"same_event": 14, "older_event": 13}.get(fault, 19),
                    issuer=fault if fault in ("worker", "unverified") else "operator",
                    kind=fault if fault in ("publication", "result_rewrite") else "record_replacement", current=fault != "revoked",
                    fact_id="origin" if fault == "unrelated_fact" else None)
    if fault == "invalidated":
        invalid_fact(inv, "input-b")
    if fault == "self_published":
        next(f for f in inv.graph.facts if f.id == "input-b").producer_execution_id = prior.conclusion.execution_id
    if fault == "absent_change":
        inv.changes.clear()
    if fault == "later_same_comparison":
        inv.trial(18, q=prior.comparison, result="execution_error")
    if fault in ("other_slot", "different_pre", "different_post", "wrong_prior"):
        inv.changes[0] = a.model_copy(update={"other_slot": {"slot": OTHER}, "different_pre": {"before": rule.comparison},
                                              "different_post": {"after": prior.comparison}, "wrong_prior": {"prior_step_id": "s002"}}[fault])
    out = outcome(inv)
    if fault in ("metadata_only", "same_bytes_new_id"):
        assert_denied(out, "repeat_denied", "unchanged_covered_material" if fault == "metadata_only" else "unchanged_unanswered")
    else:
        assert_denied(out, "review_required", "invalidated_evidence" if fault == "invalidated" else "change_unverified")


def condition(gen, material, *, scope=SCOPE):
    return BoundCondition(fact_id=f"condition-{gen}", head=ConditionRef(scope_id=scope, generation=gen), covered_value=material)


def condition_audit(kind, seq):
    return EvidenceAuditRef(event_seq=seq, event_type=f"evidence.condition.{kind}", actor_id="operator:review", created_at=AS_OF)


def invalid_fact(inv, fid):
    old, new = condition(1, "old"), condition(2, "new")
    inv.graph.evidence = EvidenceView(policy="rabbit:evidence-current-use:v1", condition_heads=[], step_reviews=[],
                                      fact_assessments=[EvidenceFactAssessment(fact_id=fid, status="needs_review", reason_codes=["bound_generation_stale"],
                                          bound_ref=old.head, current_ref=new.head, assertion_event=condition_audit("bound", 5))])


@pytest.mark.parametrize("fault", [None, "generation_only", "wrong_event", "different_scope", "wrong_source", "unchanged_head"])
def test_designate_history_relation_authenticated_condition_advance_compares_covered_scope(fault):
    inv = Inventory()
    old, new = condition(1, "before"), condition(2, "before" if fault == "generation_only" else "after",
                                                 scope="ecs_" + "2" * 32 if fault == "different_scope" else SCOPE)
    if fault == "unchanged_head":
        new = new.model_copy(update={"head": old.head})
    t = inv.trial(12, q=comparison(conditions=(old,)))
    rule = inv.rule(q=comparison(conditions=(new,)))
    inv.replace(t, rule, kind="condition_advance", issuer="verifier", fact_id="origin" if fault == "wrong_source" else new.fact_id)
    inv.graph.evidence = EvidenceView(policy="rabbit:evidence-current-use:v1", step_reviews=[],
        condition_heads=[EvidenceConditionHead(condition_ref=new.head, scope_label="release", version_event=condition_audit(
            "bound" if new.head.generation == 1 else "advanced", 20 if fault == "wrong_event" else 19))],
        fact_assessments=[EvidenceFactAssessment(fact_id=new.fact_id, status="usable", reason_codes=["current_generation_match"],
                                                 bound_ref=new.head, current_ref=new.head, assertion_event=condition_audit("bound", 19))])
    d = outcome(inv)
    if fault is None:
        assert d.card_fields() == {"relation": "changed_input", "prior_step_id": "s012", "change_ref": "w2"}
        assert inv.frame(inv.offer(rule, d)).snapshot.decision_review.cards[0].binding.change == d.change
    else:
        assert isinstance(d, VetoDenial)


@pytest.mark.parametrize("fault", [None, "operator", "worker", "finding", "revoked", "other_slot", "other_criterion", "other_material",
                                   "other_predicate", "other_scope", "invalid_fact", "error", "inconclusive"])
def test_designate_history_relation_only_current_trusted_exact_witness_is_already_evidenced(fault):
    inv = Inventory()
    r = inv.rule()
    q = {"other_material": comparison(operand("b")), "other_scope": comparison(conditions=(condition(1, "release"),)),
         "other_predicate": comparison().model_copy(update={"predicate": ReviewPredicate(operator="equals", value="PENDING")})}.get(fault, r.comparison)
    t = inv.trial(9, slot=OTHER, result={"error": "execution_error", "inconclusive": "inconclusive"}.get(fault, "supported"))
    inv.witnesses.append(SlotWitness(slot=(OTHER if fault == "other_slot" else
        SLOT.model_copy(update={"criterion_id": "other"}) if fault == "other_criterion" else SLOT), comparison=q,
        fact_id=t.conclusion.fact_id, event_seq=11, issuer=fault if fault in ("operator", "worker", "finding") else "verifier", current=fault != "revoked"))
    if fault == "invalid_fact":
        invalid_fact(inv, t.conclusion.fact_id)
    d = outcome(inv)
    if fault in (None, "operator"):
        assert_denied(d, "repeat_denied", "already_evidenced")
    else:
        assert d.card_fields() == {"relation": "first"}


# Test-only offline state owner. All queries use the supplied connection and a lifetime key, not a display Step/Fact ID.
def store(conn, frame):
    b = frame.history.basis
    conn.execute("INSERT OR REPLACE INTO states VALUES (?,?,?,?)", (b.project_id, b.project_created_at, b.execution_id,
                                                                      frame.model_dump_json(by_alias=True)))


def read_current(conn, basis):
    assert conn.in_transaction
    row = conn.execute("SELECT frame FROM states WHERE id=? AND created=? AND execution=?",
                       (basis.project_id, basis.project_created_at, basis.execution_id)).fetchone()
    return FrozenVetoFrame.model_validate_json(row[0], strict=True) if row else None


def schema(conn):
    conn.execute("CREATE TABLE states(id, created, execution, frame, PRIMARY KEY(id,created,execution))")


def validate_in_store(frame, plan):
    with sqlite3.connect(":memory:", isolation_level=None) as conn:
        schema(conn)
        store(conn, frame)
        conn.execute("BEGIN IMMEDIATE")
        before = conn.total_changes
        result = validate_fresh_history_delta(conn, frozen=frame, delta=plan, read_current=read_current)
        assert conn.total_changes == before and conn.in_transaction
        return result


@pytest.mark.parametrize("fault", ["unoffered", "unknown", "from", "test_key", "cases", "stable_binding", "closed"])
def test_validate_fresh_history_delta_rechecks_the_normalized_create_against_the_frozen_offer(fault):
    inv = Inventory()
    rule = inv.rule()
    offer = inv.offer(rule)
    inv.admission = fault != "closed"
    if fault == "stable_binding":
        offer = offer.model_copy(update={"binding": offer.binding.model_copy(update={"slot_id": "substituted-slot"})})
    frame = inv.frame(*(() if fault == "unoffered" else (offer,)))
    plan = delta(frame, offer.card)
    wire = plan.model_dump(mode="json", by_alias=True)
    step = wire["steps"][0]
    if fault == "unknown":
        step["check"].update(card_ref="forged", why="forged check")
    if fault == "from":
        step["from"] = ["origin"]
    if fault == "test_key":
        step["test_key"] = "injected"
    if fault == "cases":
        check = step["check"]
        check["falsify_case"], check["unknown_case"] = check["unknown_case"], check["falsify_case"]
    out = validate_in_store(frame, ShadowPlanDeltaRequest.model_validate(wire, strict=True))
    assert_denied(out.denials[0], {"closed": "review_required", "stable_binding": "needs_attention"}.get(fault, "invalid_check"),
                  {"unoffered": "unoffered_card", "unknown": "unknown_card", "stable_binding": "invalid_authority",
                   "closed": "admission_closed"}.get(fault, "card_binding"))


def test_validate_fresh_history_delta_rejects_entire_mixed_plan_in_either_order_without_partial_output():
    inv = Inventory()
    inv.trial(11, result="not_observed")
    barred, legal = inv.offer(inv.rule()), inv.offer(inv.rule(ref="r2", slot=OTHER))
    frame = inv.frame(barred, legal)
    assert isinstance(validate_in_store(frame, delta(frame, legal.card)), CheckedCreateBatch)
    for cards in ((barred.card, legal.card), (legal.card, barred.card)):
        plan = delta(frame, *cards, sub_goals=[{"action": "create", "client_key": "admin", "description": "unapplied", "parent_goal_id": "g001"}])
        rejected = validate_in_store(frame, plan)
        assert isinstance(rejected, RejectedDelta) and not rejected.duplicate_only and rejected.next_result is None
        assert rejected.denials == (VetoDenial("repeat_denied", "scoped_result_repeat", "r1", "s011"),)


@pytest.mark.parametrize("collision", ["slot", "open_identity", "test_key"])
def test_validate_fresh_history_delta_retains_within_batch_guards(collision):
    inv = Inventory()
    a = inv.offer(inv.rule())
    b = inv.offer(inv.rule(ref="r2", slot=SLOT if collision == "slot" else OTHER))
    if collision != "slot":
        b = b.model_copy(update={"card": b.card.model_copy(update=({"description": a.card.description} if collision == "open_identity" else
                                                                   {"test_key": a.card.test_key}))})
    f = inv.frame(a, b)
    out = validate_in_store(f, delta(f, a.card, b.card))
    assert isinstance(out, RejectedDelta) and out.denials == (VetoDenial("invalid_check", "batch_duplicate", "r2"),)


@pytest.mark.parametrize("mode", ["historical", "quarantine", "open_key", "legacy_open_identity", "other_goal", "unknown", "no_blocker"])
def test_validate_fresh_history_delta_duplicate_only_never_becomes_work_remains(mode):
    inv = Inventory()
    r = inv.rule()
    offer = inv.offer(r)
    if mode in ("historical", "unknown", "no_blocker"):
        inv.trial(11, result=None if mode == "unknown" else "execution_error")
        if mode != "no_blocker":
            inv.blockers = (ReviewBlocker(code="unchanged_inputs", blocker_ref="b", resume_on="material_input_change"),)
        frame = inv.frame()
    else:
        s = make_step().model_copy(update={"goal_id": "g001", "test_key": offer.card.test_key, "test_question": "fixture?",
                                          "test_condition_fact_ids": [], "from_": list(offer.card.sources)})
        if mode == "legacy_open_identity":
            s.test_key = s.test_question = s.test_condition_fact_ids = None
            s.description = offer.card.description
        if mode == "other_goal":
            s.goal_id = None
        inv.graph.steps.append(s)
        if mode == "quarantine":
            inv.graph.reconciliation_required_step_ids = [s.id]
            inv.opens.append(OpenRecordCheck(slot=SLOT, comparison=r.comparison, step_id=s.id))
            inv.blockers = (ReviewBlocker(code="reconciliation_required", blocker_ref="b", resume_on="operator_reconciliation"),)
            frame = inv.frame()
        else:
            inv.admissible = (s.id,)
            frame = inv.frame(offer)
    out = validate_in_store(frame, delta(frame, offer.card))
    assert isinstance(out, RejectedDelta) and out.duplicate_only == (mode != "unknown")
    expected = {"historical": "checked_limitation", "quarantine": "checked_limitation", "open_key": "explicit_wait",
                "legacy_open_identity": "explicit_wait"}.get(mode, "review")
    assert out.next_result == expected
    assert out.blockers == (inv.blockers if expected == "checked_limitation" else ())


def test_validate_fresh_history_delta_no_cross_instance_match_with_reused_display_ids():
    inv = Inventory()
    inv.trial(12)
    a = inv.frame(inv.offer(inv.rule()))
    other = Inventory()
    other.graph.project.created_at = "2025-12-31T00:00:00Z"
    other.foci = make_review_authority(other.graph)
    other.trial(12, slot=OTHER)
    b = other.frame(other.offer(other.rule()))
    with sqlite3.connect(":memory:", isolation_level=None) as conn:
        schema(conn)
        for frame in (a, b):
            store(conn, frame)
        conn.execute("BEGIN IMMEDIATE")
        def validate(frame):
            return validate_fresh_history_delta(conn, frozen=frame, delta=delta(frame, frame.snapshot.decision_review.cards[0].card), read_current=read_current)
        assert isinstance(validate(a), RejectedDelta)
        assert validate(b) == CheckedCreateBatch((RelationDesignation("first"),))
    mixed = b.model_copy(update={"history": a.history})
    assert_denied(designate_history_relation(mixed, "r1"), "needs_attention", "invalid_authority")


def test_validate_fresh_history_delta_retains_caller_write_fence_through_checked_return(tmp_path):
    inv = Inventory()
    offer = inv.offer(inv.rule())
    frame = inv.frame(offer)
    db = tmp_path / "shadow.sqlite"
    with sqlite3.connect(db, isolation_level=None) as conn, sqlite3.connect(db, isolation_level=None, timeout=0) as other:
        schema(conn)
        store(conn, frame)
        conn.execute("BEGIN IMMEDIATE")
        result = validate_fresh_history_delta(conn, frozen=frame, delta=delta(frame, offer.card), read_current=read_current)
        assert result == CheckedCreateBatch((RelationDesignation("first"),))
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            other.execute("BEGIN IMMEDIATE")
        conn.rollback()
        other.execute("BEGIN IMMEDIATE")  # No extra transaction or commit by the veto.


@pytest.mark.parametrize("change", ["history", "frontier", "admission", "stored_version", "basis", "binding", "project", "missing", "corrupt"])
def test_validate_fresh_history_delta_committed_post_freeze_change_is_stale_without_writes(tmp_path, change):
    inv = Inventory()
    offered = inv.offer(inv.rule())
    path = tmp_path / "shadow.sqlite"
    with sqlite3.connect(path, isolation_level=None) as reader, sqlite3.connect(path, isolation_level=None) as writer:
        schema(writer)
        store(writer, inv.frame(offered))
        reader.execute("BEGIN IMMEDIATE")
        frozen = read_current(reader, inv.foci.basis)
        reader.commit()
        request = delta(frozen, offered.card)
        with pytest.raises(ValueError, match="BEGIN IMMEDIATE"):
            validate_fresh_history_delta(reader, frozen=frozen, delta=request, read_current=read_current)
        writer.execute("BEGIN IMMEDIATE")
        if change == "history":
            inv.trial(17, result="execution_error")
        if change == "frontier":
            inv.graph.steps.append(make_step().model_copy(update={"goal_id": "g001"}))
            inv.admissible = (inv.graph.steps[-1].id,)
        if change == "admission":
            inv.admission = False
        if change == "basis":
            inv.foci = inv.foci.model_copy(update={"basis": inv.foci.basis.model_copy(update={"generation": 2})})
        if change == "binding":
            inv.rules[0] = inv.rules[0].model_copy(update={"unmet": False})
        if change == "project":
            inv.graph.project.status = "stopped"
        current = inv.frame(offered)
        if change == "stored_version":
            review = current.snapshot.decision_review
            current.snapshot.decision_review = review.model_copy(update={"resources": review_resources(group="mock", prompt=b"mock resource")})
        if change == "corrupt":
            current.snapshot.decision_review = current.snapshot.decision_review.model_copy(update={"binding_tip": "0" * 64})
        if change == "missing":
            writer.execute("DELETE FROM states")
        else:
            store(writer, current)
        writer.commit()
        reader.execute("BEGIN IMMEDIATE")
        before = list(reader.iterdump())
        denied = validate_fresh_history_delta(reader, frozen=frozen, delta=request, read_current=read_current)
        assert denied == RejectedDelta((VetoDenial("needs_attention", "invalid_authority") if change == "corrupt" else
                                        VetoDenial("stale", "stale_basis"),))
        assert reader.total_changes == 0 and list(reader.iterdump()) == before and reader.in_transaction
