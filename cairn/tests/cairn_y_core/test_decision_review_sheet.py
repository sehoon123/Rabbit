from dataclasses import replace
import hashlib
import json
import uuid

import pytest
import rfc8785

from cairn.context_capacity import MAX_DECISION_RETRIEVAL_UTF8_BYTES, MAX_DECISION_REVIEW_UTF8_BYTES
from cairn.decision_review import (
    REVIEW_SHEET_DECISION_CONTEXT_POLICY,
    ReviewAnchor,
    ReviewCandidate,
    ReviewCard,
    ReviewCardBinding,
    ReviewCaseMeanings,
    ReviewCases,
    ReviewClaimBasis,
    ReviewConclusion,
    ReviewCriterion,
    ReviewDispositions,
    ReviewInputChange,
    ReviewOperand,
    ReviewPredicate,
    ReviewResourcePin,
    ShadowDecisionSnapshot,
)
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import (
    DECISION_REVIEW_FILENAME,
    DecisionContextBudgetError,
    DecisionContextPackage,
    decision_context_budget_inputs_sha256,
)
from cairn.server.decision_review_snapshot import ReviewClaimAuthority, ReviewFocusAuthority, project_frozen_decision_review
from cairn.server.models import (
    ConditionRef, EvidenceAuditRef, EvidenceFactAssessment, EvidenceView, Fact, Step, fact_kind_for_test_result,
)

from conftest import make_decision_identity, make_project, make_step


ACTIVATION = "2026-01-01T10:00:00Z"
CONCLUDED = "2026-01-02T09:00:00Z"
AS_OF = "2026-01-02T10:00:00Z"
PROMPT_BYTES = b"default evidence-review resource fixture"
CONTRACT_BYTES = b"evidence-review-v1 contract fixture"


def make_review_attempt(n, *, goal_id="g001", result="inconclusive", takeaway=True):
    step_id, fact_id, execution_id = f"s{n:03d}", f"f{n + 3:03d}", str(uuid.UUID(int=n + 1_000))
    attempt = ReviewConclusion(
        step_id=step_id, fact_id=fact_id, execution_id=execution_id, event_seq=n,
        strategy_class="read_field" if result is not None else "unclassified",
        takeaway_ref=f"h{n + 3}" if takeaway else "not_recorded",
        takeaway="이 개정판에는 승인란이 없다." if takeaway else None,
    )
    step = Step(
        id=step_id, goal_id=goal_id, from_=["origin"], to=fact_id, creator="offline-fixture",
        description="등록된 체크리스트에 승인란이 있는가?", created_at=ACTIVATION, concluded_at=CONCLUDED,
    )
    fact = Fact(
        id=fact_id, description="이 개정판은 승인란이 없으므로 값을 확인할 수 없다.",
        kind=fact_kind_for_test_result(result), test_result=result, created_at=CONCLUDED,
        producer_step_id=step_id, producer_execution_id=execution_id, source_fact_ids=["origin"],
        test_key="fixture-ready" if result else None, test_question="승인란의 값은 READY인가?" if result else None,
        test_condition_fact_ids=[] if result else None,
    )
    return attempt, step, fact


def review_basis(project, *, generation=1, basis_seq=29, as_of=AS_OF):
    return ReviewClaimBasis(
        project_id=project.project.id, project_created_at=project.project.created_at,
        execution_id=make_decision_identity().execution_id, project_epoch=project.project.project_epoch,
        generation=generation, knowledge_revision=1, planning_revision=2, basis_seq=basis_seq, as_of=as_of,
    )


def review_identity(basis, snapshot_sha256):
    return replace(
        make_decision_identity(), execution_id=basis.execution_id, generation=basis.generation,
        event_seq=basis.basis_seq, project_epoch=basis.project_epoch, snapshot_sha256=snapshot_sha256,
        knowledge_revision=basis.knowledge_revision, planning_revision=basis.planning_revision,
    )


def review_resources(*, max_steps=3, group="default", prompt=PROMPT_BYTES):
    return ReviewResourcePin.from_resources(
        prompt_group=group, max_steps=max_steps, prompt=prompt, contract=CONTRACT_BYTES,
    )


def make_review_candidate(attempt=None, *, n=2, source_id="f019"):
    card = ReviewCard(
        card_ref=f"r{n}", goal_id="g001", **{"from": (source_id,)},
        description="등록된 체크리스트의 승인란을 읽는다.", strategy_class="read_field",
        cases=ReviewCases(expect_case="case-c", falsify_case="case-a", unknown_case="case-b"),
        relation="changed_input" if attempt else "first", prior_step_id=attempt.step_id if attempt else None,
        change_ref=f"w{n}" if attempt else None, test_key="fixture-ready",
        test_question="승인란의 값은 READY인가?", test_condition_fact_ids=(),
    )
    return ReviewCandidate(
        card=card,
        binding=ReviewCardBinding(
            criterion_ref="m1", subject_ref="checklist", slot_ref=f"approval-{n:02d}",
            subject_id="signed-checklist-approval", slot_id=f"approval-slot-{n:02d}",
            operands=(ReviewOperand(
                fact_id=source_id, artifact_id=f"artifact-{source_id}", content_sha256="2" * 64,
                provenance_ref="signed-copy", field="approval",
            ),),
            predicate=ReviewPredicate(operator="equals", value="READY"), condition_heads=(),
            case_meanings=ReviewCaseMeanings(
                expect_case="complete field explicitly equals READY", falsify_case="complete field has a contrary value",
                unknown_case="field or record is missing, partial, or ambiguous",
            ),
            prior=attempt, change=ReviewInputChange(
                change_ref=f"w{n}", event_seq=19, fact_id=source_id, description="Authenticated replacement supplies the approval field.",
            ) if attempt else None,
        ),
    )


def make_review_authority(project, *, basis=None, conclusions=(), candidates=()):
    anchor = ReviewAnchor(kind="activation", event_seq=3, at=project.goals[0].created_at)
    return ReviewClaimAuthority(
        basis=basis or review_basis(project), binding_tip="a" * 64,
        eligible_foci=(ReviewFocusAuthority(
            goal_id="g001", anchor=anchor, unverified_criteria=(ReviewCriterion(
                criterion_ref="m1", criterion_id="checklist-approval-v1",
            ),), completion_witness_fact_ids=(),
            candidates=candidates, blockers=(), history_complete=True, inventory_complete=True, unknown_since=0,
        ),),
        conclusions=conclusions, admissible_step_ids=(), remaining_allowance=None,
        dispositions=ReviewDispositions(released=2, expired=1, cancelled=0, retired=1, abandoned=0, feedback=1, incremental=1),
    )


def make_review_fixture():
    project = make_project()
    project.project.created_at = project.goals[0].created_at = ACTIVATION
    [origin, _] = project.facts
    attempt, step, fact = make_review_attempt(14)
    project.facts = [origin, fact, Fact(
        id="f019", description="The signed replacement checklist is available.", artifact_ids=["artifact-f019"],
    )]
    project.steps = [step]
    project.goals[0].from_ = ["f019"]
    return project, make_review_authority(project, conclusions=(attempt,), candidates=(make_review_candidate(attempt),))


def shadow_snapshot(project, authority, resources=None):
    frozen = project_frozen_decision_review(project, authority, resources or review_resources())
    snapshot = ShadowDecisionSnapshot(**dict(project), decision_review=frozen).canonical_bytes()
    return snapshot, review_identity(authority.basis, hashlib.sha256(snapshot).hexdigest())


def review_pin(project, authority, resources=None):
    snapshot, identity = shadow_snapshot(project, authority, resources)
    return derive_decision_context_pin(
        snapshot, identity, project_id=project.project.id, project_created_at=project.project.created_at,
        policy=REVIEW_SHEET_DECISION_CONTEXT_POLICY,
    )


def _with_focus(authority, **changes):
    return authority.model_copy(update={"eligible_foci": (authority.eligible_foci[0].model_copy(update=changes),)})


def test_selected_v5_review_sheet_contract_and_determinism():
    project, authority = make_review_fixture()
    pin = review_pin(project, authority)
    data = pin.model_package().review_sheet
    assert review_pin(project, authority).model_package().review_sheet == data
    assert dict(pin.model_package().files())[DECISION_REVIEW_FILENAME] == data
    sheet = json.loads(data)
    assert data == rfc8785.dumps(sheet)
    assert set(sheet) == {
        "goal_id", "window", "missing", "gap_ref", "recent", "cards", "completion_witness_fact_ids", "blockers",
        "frontier", "coverage",
    }
    assert sheet["goal_id"] == "g001" and sheet["missing"] == 1 and sheet["gap_ref"] == "m1"
    assert sheet["window"] == {
        "basis_seq": 29, "as_of": AS_OF, "root_goal_id": "g001", "anchor_kind": "activation",
        "anchor_seq": 3, "anchor_at": ACTIVATION, "attempts_since": 1,
    }
    [row] = sheet["recent"]
    assert row.keys() == {
        "step_id", "fact_id", "event_seq", "execution_id", "question", "observation", "strategy_class", "result",
        "takeaway_ref", "takeaway", "condition_status",
    }
    assert [row[k] for k in ("step_id", "fact_id", "strategy_class", "result", "takeaway_ref")] == [
        "s014", "f017", "read_field", "inconclusive", "h17",
    ]
    [card] = sheet["cards"]
    assert card == {
        "card_ref": "r2", "goal_id": "g001", "from": ["f019"], "description": "등록된 체크리스트의 승인란을 읽는다.",
        "strategy_class": "read_field", "cases": {"expect_case": "case-c", "falsify_case": "case-a", "unknown_case": "case-b"},
        "relation": "changed_input", "prior_step_id": "s014", "change_ref": "w2", "test_key": "fixture-ready",
        "test_question": "승인란의 값은 READY인가?", "test_condition_fact_ids": [],
    }
    binding = sheet["coverage"]["card_bindings"]["r2"]
    assert binding["operands"][0]["content_sha256"] == "2" * 64
    assert "subject_id" not in binding and pin.frozen.review.cards[0].binding.subject_id == "signed-checklist-approval"
    assert pin.frozen.review.criteria[0].criterion_id == "checklist-approval-v1"
    assert binding["prior"]["fact_id"] == "f017" and binding["change"]["change_ref"] == "w2"
    context = json.loads(pin.model_package().context)
    assert DECISION_REVIEW_FILENAME not in pin.model_package().context.decode()
    assert "step_evidence" not in context and "producer_question" not in pin.model_package().context.decode()


def test_selected_v5_review_sheet_uses_four_latest_attested_conclusions_and_older_mandatory_prior():
    project, authority = make_review_fixture()
    child = project.goals[0].model_copy(update={"id": "g002", "parent_goal_id": "g001", "created_at": CONCLUDED})
    project.goals.append(child)
    terminal = []
    for seq, goal_id, result in (
        (17, "g001", "not_observed"), (20, "g001", None), (23, "g001", "supported"),
        (24, "g001", "execution_error"), (26, "g001", "inconclusive"), (27, "g002", "supported"),
        (28, None, "inconclusive"),
    ):
        attempt, step, fact = make_review_attempt(seq, goal_id=goal_id, result=result, takeaway=False)
        if fact.id == "f019":
            raise AssertionError("fixture uses distinct Fact IDs")
        terminal.append(attempt)
        project.steps.append(step)
        project.facts.append(fact)
    # Stale evidence remains an execution_error in the historical result field.
    fact_id = "f027"
    scope_id = "ecs_" + "1" * 32
    project.evidence = EvidenceView(
        policy="rabbit:evidence-current-use:v1", condition_heads=[], step_reviews=[], fact_assessments=[
            EvidenceFactAssessment(
                fact_id=fact_id, status="needs_review", reason_codes=["bound_generation_stale"],
                bound_ref=ConditionRef(scope_id=scope_id, generation=1), current_ref=ConditionRef(scope_id=scope_id, generation=2),
                assertion_event=EvidenceAuditRef(
                    event_seq=2, event_type="evidence.condition.bound", actor_id="operator:test", created_at=ACTIVATION,
                ),
            ),
        ],
    )
    authority = authority.model_copy(update={"conclusions": (*reversed(terminal), *authority.conclusions)})
    sheet = json.loads(review_pin(project, authority).model_package().review_sheet)
    assert [row["event_seq"] for row in sheet["recent"]] == [26, 24, 23, 20]
    assert [row["result"] for row in sheet["recent"]] == ["inconclusive", "execution_error", "supported", "untyped"]
    assert sheet["recent"][1]["condition_status"] == "bound_generation_stale"
    assert sheet["recent"][3]["strategy_class"] == "unclassified"
    assert all(row["takeaway"] is None and row["takeaway_ref"] == "not_recorded" for row in sheet["recent"])
    assert sheet["window"]["attempts_since"] == 7
    assert sheet["coverage"]["unassigned_since"] == 1 and sheet["coverage"]["older_focus_concluded"] == 2
    assert sheet["coverage"]["legacy_untyped_focus"] == 1
    assert sheet["coverage"]["card_bindings"]["r2"]["prior"]["step_id"] == "s014"
    assert sheet["coverage"]["dispositions"]["retired"] == 1


def test_project_frozen_decision_review_rotates_only_eligible_goals_without_resetting_root_window():
    project, authority = make_review_fixture()
    root, = project.goals
    child = root.model_copy(update={"id": "g002", "parent_goal_id": root.id, "created_at": CONCLUDED})
    held = root.model_copy(update={"id": "g000"})
    project.goals = [child, held, root]
    root_focus, = authority.eligible_foci
    child_focus = root_focus.model_copy(update={"goal_id": child.id, "candidates": ()})
    for generation, goal_id in [(1, root.id), (2, child.id), (3, root.id)]:
        changing = authority.model_copy(update={
            "basis": authority.basis.model_copy(update={"generation": generation}), "eligible_foci": (child_focus, root_focus),
        })
        sheet = json.loads(review_pin(project, changing).model_package().review_sheet)
        assert sheet["goal_id"] == goal_id
        assert sheet["window"]["root_goal_id"] == root.id
        assert sheet["window"]["anchor_at"] == ACTIVATION and sheet["window"]["attempts_since"] == 1
    with pytest.raises(ValueError, match="no eligible active focus"):
        project_frozen_decision_review(project, authority.model_copy(update={"eligible_foci": ()}), review_resources())


def test_removed_subgoal_does_not_reset_root_attempt_count_when_lineage_was_attested():
    project, authority = make_review_fixture()
    attempt, step, fact = make_review_attempt(22, goal_id=None)
    attempt = attempt.model_copy(update={"recorded_goal_id": "g002-removed", "recorded_root_goal_id": "g001"})
    project.steps.append(step)
    project.facts.append(fact)
    authority = authority.model_copy(update={"conclusions": (*authority.conclusions, attempt)})
    sheet = json.loads(review_pin(project, authority).model_package().review_sheet)
    assert sheet["window"]["attempts_since"] == 2
    assert sheet["coverage"]["unassigned_since"] == 0
    assert sheet["coverage"]["total_focus_concluded"] == 1


@pytest.mark.parametrize("bad_link", ["same_event_seq", "fact_not_terminal", "wrong_execution_id"])
def test_project_frozen_decision_review_refuses_ambiguous_conclusion(bad_link):
    project, authority = make_review_fixture()
    other, step, fact = make_review_attempt(20)
    if bad_link == "same_event_seq":
        other = other.model_copy(update={"event_seq": authority.conclusions[0].event_seq})
    if bad_link == "fact_not_terminal":
        step.to = "f019"
    if bad_link == "wrong_execution_id":
        fact.producer_execution_id = authority.conclusions[0].execution_id
    project.steps.append(step)
    project.facts.append(fact)
    with pytest.raises(ValueError, match="ambiguous review conclusion|does not join"):
        project_frozen_decision_review(project, authority.model_copy(update={
            "conclusions": (*authority.conclusions, other),
        }), review_resources())


def test_selected_v5_review_sheet_coverage_start_unbound_and_admissible_frontier():
    project, authority = make_review_fixture()
    project.steps.extend([make_step("sopen"), make_step("sheld"), make_step("sother")])
    for step in project.steps[1:3]:
        step.goal_id = "g001"
    project.reconciliation_required_step_ids = ["sheld"]
    authority = _with_focus(
        authority, anchor=ReviewAnchor(kind="coverage_start", event_seq=10, at="2026-01-02T00:00:00Z"),
        candidates=(), unverified_criteria=None, history_complete=False, inventory_complete=False, unknown_since=5,
    )
    sheet = json.loads(review_pin(project, authority).model_package().review_sheet)
    assert sheet["gap_ref"] == "unbound" and sheet["missing"] is None
    assert sheet["blockers"] == [{"code": "review_required", "blocker_ref": "review-required", "resume_on": "operator_disposition"}]
    assert sheet["window"]["attempts_since"] == 1 and sheet["coverage"]["attempts_since_lower_bound"] is True
    assert sheet["coverage"]["unknown_since"] == 5
    assert sheet["frontier"] == {
        "focus_open_step_ids": [], "focus_open_count": 0, "project_open_count": 0,
        "focus_quarantine_count": 1, "project_quarantine_count": 1,
    }
    admitted = authority.model_copy(update={"admissible_step_ids": ("sopen",)})
    sheet = json.loads(review_pin(project, admitted).model_package().review_sheet)
    assert sheet["blockers"] == [] and sheet["frontier"]["focus_open_step_ids"] == ["sopen"]
    with pytest.raises(ValueError, match="frozen admissible open Steps"):
        review_pin(project, authority.model_copy(update={"admissible_step_ids": ("sheld",)}))


@pytest.mark.parametrize("max_steps,refs", [(0, []), (2, ["r1", "r2"]), (5, ["r1", "r2", "r3"])])
def test_selected_v5_review_sheet_orders_cards_and_counts_unshown_eligible_cards(max_steps, refs):
    project, authority = make_review_fixture()
    authority = _with_focus(authority, candidates=tuple(make_review_candidate(n=n) for n in (4, 2, 1, 3)))
    sheet = json.loads(review_pin(project, authority, review_resources(max_steps=max_steps)).model_package().review_sheet)
    assert [card["card_ref"] for card in sheet["cards"]] == refs
    assert set(sheet["coverage"]["card_bindings"]) == set(refs)
    assert sheet["coverage"]["omitted_cards"] == 4 - len(refs)


def test_selected_v5_review_sheet_requires_canonical_completion_witness():
    project, authority = make_review_fixture()
    authority = _with_focus(authority, candidates=(), unverified_criteria=())
    with pytest.raises(ValueError, match="completion witness"):
        review_pin(project, authority)
    project.facts.append(Fact(id="f005", description="The independent verifier attested the checklist revision."))
    complete = _with_focus(authority, completion_witness_fact_ids=("f019", "f005"))
    sheet = json.loads(review_pin(project, complete).model_package().review_sheet)
    assert sheet["missing"] == 0 and sheet["gap_ref"] is None
    assert sheet["completion_witness_fact_ids"] == ["f005", "f019"]
    assert not sheet["cards"] and not sheet["blockers"]


def test_fit_decision_review_sheet_counts_utf8_after_escaping_and_marks_character_prefixes():
    project, authority = make_review_fixture()
    authority = _with_focus(authority, candidates=())
    fact = project.facts[1]
    fact.description = "x" * (2 * MAX_DECISION_REVIEW_UTF8_BYTES)
    package = review_pin(project, authority).model_package()
    assert len(package.review_sheet) == MAX_DECISION_REVIEW_UTF8_BYTES
    assert len(package.review_sheet + package.annex + package.index) <= MAX_DECISION_RETRIEVAL_UTF8_BYTES
    fact.description = '가"\n\\😀' * MAX_DECISION_REVIEW_UTF8_BYTES
    fact.test_question = None
    fact.test_key = fact.test_condition_fact_ids = None
    project.steps[0].description = '"\t한🙂' * MAX_DECISION_REVIEW_UTF8_BYTES
    package = review_pin(project, authority).model_package()
    sheet = json.loads(package.review_sheet)
    [row] = sheet["recent"]
    assert row["observation_truncated"] is True and row["question_truncated"] is True
    assert fact.description.startswith(row["observation"]) and row["observation"]
    assert project.steps[0].description.startswith(row["question"]) and row["question"]
    assert row["takeaway"] == authority.conclusions[0].takeaway
    assert len(package.review_sheet) == len(rfc8785.dumps(sheet)) <= MAX_DECISION_REVIEW_UTF8_BYTES
    assert len(package.review_sheet) > len(package.review_sheet.decode())
    assert len(package.review_sheet + package.annex + package.index) <= MAX_DECISION_RETRIEVAL_UTF8_BYTES


def oversized_witness_fixture():
    project, authority = make_review_fixture()
    ids = [f"f{i:02}-" + "가" * 80 for i in range(26)]
    project.facts.extend(Fact(id=fact_id, description="attested witness") for fact_id in ids)
    return project, _with_focus(authority, candidates=(), unverified_criteria=(), completion_witness_fact_ids=tuple(ids))


def test_selected_v5_review_sheet_required_ids_refuse_instead_of_truncating():
    project, authority = oversized_witness_fixture()
    with pytest.raises(DecisionContextBudgetError, match="required decision-review.json") as raised:
        review_pin(project, authority)
    measurement = raised.value.measurement
    assert measurement.component == "decision_review" and measurement.item_count == 27
    assert measurement.observed_value > measurement.limit == MAX_DECISION_REVIEW_UTF8_BYTES
    assert measurement.unit == "utf8_bytes" and measurement.is_lower_bound is False


def test_decision_context_package_review_shares_the_exact_retrieval_cap():
    review = b"x" * MAX_DECISION_REVIEW_UTF8_BYTES
    index = b"x" * (MAX_DECISION_RETRIEVAL_UTF8_BYTES - len(review) - 1)
    DecisionContextPackage(b"{}", b"x", index, review_sheet=review)
    with pytest.raises(DecisionContextBudgetError, match="annex and index"):
        DecisionContextPackage(b"{}", b"xx", index, review_sheet=review)


def test_review_capacity_cache_key_binds_material_and_limits_not_claim_time():
    project, authority = make_review_fixture()
    pin = review_pin(project, authority)
    same_material = review_pin(project, authority.model_copy(update={"basis": review_basis(
        project, generation=2, basis_seq=30, as_of="2026-01-02T11:00:00Z",
    )}))
    key = decision_context_budget_inputs_sha256(project, review=pin.frozen.review)
    assert decision_context_budget_inputs_sha256(project, review=same_material.frozen.review) == key
    changed_tip = review_pin(project, authority.model_copy(update={"binding_tip": "b" * 64}))
    assert decision_context_budget_inputs_sha256(project, review=changed_tip.frozen.review) != key
    changed_limit = review_pin(project, authority, review_resources(max_steps=2))
    assert decision_context_budget_inputs_sha256(project, review=changed_limit.frozen.review) != key
    project.facts[1].description = "changed frozen excerpt at the same graph revisions"
    assert decision_context_budget_inputs_sha256(project, review=pin.frozen.review) != key
