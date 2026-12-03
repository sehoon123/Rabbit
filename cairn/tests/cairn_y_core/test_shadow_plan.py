"""Ordinary dispositions, administrative scope and legacy/shadow wire isolation."""

from copy import deepcopy
import json
import re

import pytest

from cairn.dispatcher.prompting import load_prompt
from cairn.dispatcher.shadow_plan import ChangedInputCheck, DifferentClassCheck, EvidenceReview, FirstCheck, RecentAttemptReview
from cairn.dispatcher.tasks.decide import normalize_plan_delta
from cairn.server import db
from cairn.server.commands import canonical_json_bytes
from cairn.server.models import EvidenceViewV2, Fact, Goal
from test_decision_automation import _apply, _claim, _create_project, client
from test_shadow_decide import _CHANGED, _LIMITED, _case, _completion, _pair, _wait


def test_literal_prompt_field_lists_and_strict_types_agree_in_both_directions():
    template = load_prompt("default", "decide.v5.md")

    def declared(after):
        text = template.split(after, 1)[1].split(".", 1)[0]
        return set(re.findall(r"[a-z_]+", text))

    assert declared("review with exactly: ") == set(EvidenceReview.model_fields)
    assert declared("displayed order, with exactly ") == set(RecentAttemptReview.model_fields)
    common = declared("check requires ")
    assert common == set(FirstCheck.model_fields)
    assert common | {"prior_step_id"} == set(DifferentClassCheck.model_fields)
    assert common | {"prior_step_id", "change_ref"} == set(ChangedInputCheck.model_fields)
    assert declared("terminal_limitation with exactly ") == set(json.loads(_LIMITED)["data"]["terminal_limitation"])


@pytest.mark.parametrize("code,resume", [("unchanged_inputs", "material_input_change"), ("missing_evidence", "material_input_change"),
                                        ("review_required", "operator_disposition"), ("allowance_exhausted", "operator_disposition"),
                                        ("reconciliation_required", "operator_reconciliation")])
def test_only_designated_blocker_with_gap_and_matching_resume_condition_reaches_wire(code, resume):
    case = _case(limited=True)
    case.sheet["blockers"][0].update(code=code, resume_on=resume)
    obj = json.loads(_LIMITED)
    limitation = obj["data"]["terminal_limitation"]
    limitation.update(code=code, resume_on=resume)
    if code == "allowance_exhausted":
        case.sheet["coverage"]["remaining_allowance"] = 0
    if code == "reconciliation_required":
        case.open(quarantine=True)
    if code == "review_required":
        case.sheet.update(missing=None, gap_ref="unbound")
        case.sheet["coverage"].update(inventory_complete=False, history_complete=False, attempts_since_lower_bound=True)
        case.sheet["window"]["anchor_kind"] = obj["data"]["review"]["window"]["anchor_kind"] = "coverage_start"
        obj["data"]["review"].update(missing=None, gap_ref="unbound", statement="f017에서 unbound 기준을 판정할 수 없다.")
        limitation["description"] = "unbound : 검토가 필요하다."
    assert case.normalize(case.parse(json.dumps(obj))).no_op.model_dump() == {"kind": "terminal_limitation", **limitation}
    for change in [{"code": "blocked"}, {"blocker_ref": "another"}, {"blocker_ref": "별칭"}, {"resume_on": "retry"},
                   {"description": "차단"}, {"description": "m1 unbound\u0080"}, {"description": "m1 unbound" + "가" * 128}]:
        bad = deepcopy(obj)
        bad["data"]["terminal_limitation"].update(change)
        with pytest.raises(ValueError):
            case.parse(json.dumps(bad))
    if code == "unchanged_inputs":
        for key in ("history_complete", "inventory_complete"):
            case.sheet["coverage"][key] = False
            with pytest.raises(ValueError):
                case.parse(json.dumps(obj))
            case.sheet["coverage"][key] = True
    if code == "allowance_exhausted":
        case.sheet["coverage"]["remaining_allowance"] = 1
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
        case.sheet["coverage"]["remaining_allowance"] = 0
    case.open("s101")
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))


def test_exclusive_witness_and_canonical_sources_and_nonempty_work_are_not_model_choices():
    case = _case()
    complete = _completion(case)
    assert case.normalize(case.parse(json.dumps(complete))).completion.from_ == ["f019"]
    for bad in [{"goal_id": "g099"}, {"from": ["origin"]}, {"from": []}, {"from": ["f019", "f019"]}]:
        obj = deepcopy(complete)
        obj["data"]["complete"].update(bad)
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
    for side in ("steps", "step_updates", "sub_goals", "terminal_limitation"):
        obj = deepcopy(complete)
        obj["data"][side] = [] if side != "terminal_limitation" else json.loads(_LIMITED)["data"][side]
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
    stale = _case(limited=True)
    for side in ("steps", "step_updates", "sub_goals", "complete"):
        obj = json.loads(_LIMITED)
        obj["data"][side] = [] if side != "complete" else complete["data"][side]
        with pytest.raises(ValueError):
            stale.parse(json.dumps(obj))
    # A truthful witness cannot be ignored in favour of waiting, a card or a cheap stop.
    for only in (_wait(), json.loads(_CHANGED), json.loads(_LIMITED)):
        only["data"]["review"] = complete["data"]["review"]
        with pytest.raises(ValueError):
            case.parse(json.dumps(only))
    case.sheet["completion_witness_fact_ids"] = []
    with pytest.raises(ValueError):
        case.parse(json.dumps(complete))


def test_empty_recent_and_no_gap_are_real_frozen_states_not_shorthand_for_no_progress():
    case = _case()
    obj = _completion(case)
    case.sheet["recent"] = obj["data"]["review"]["recent"] = []
    case.sheet["window"]["attempts_since"] = 0
    case.sheet["coverage"]["total_focus_concluded"] = 0
    obj["data"]["review"]["statement"] = "g001을 충족한다."
    assert case.parse(json.dumps(obj)).review.recent == []
    for missing, gap in [(None, None), (1, None), (0, "m1")]:
        case.sheet.update(missing=missing, gap_ref=gap)
        obj["data"]["review"].update(missing=missing, gap_ref=gap)
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))


def _child(case, goal="g-child", parent="g001"):
    case.detail.goals.append(Goal(id=goal, parent_goal_id=parent, description="승인 기록 확인", created_at="2026-01-01T10:00:00Z"))


def test_focus_administration_shapes_ownership_and_surviving_work():
    case = _case()
    case.open()
    case.open("s101")
    _child(case)
    _child(case, "g-other", None)
    obj = _wait()
    create = {"action": "create", "description": "근거 확인", "parent_goal_id": "g001", "priority": 2}
    delete = {"action": "delete", "id": "g-child"}
    obj["data"].update(sub_goals=[create, delete], step_updates=[{"id": "s100", "priority": -1}, {"id": "s101", "action": "abandon"}])
    delta = case.normalize(case.parse(json.dumps(obj)))
    wire = delta.model_dump(by_alias=True)
    assert wire["sub_goals"] == [{**create, "client_key": "goal-000"}, delete]
    assert wire["step_updates"] == [{"action": None, "id": "s100", "priority": -1}, {"action": "abandon", "id": "s101", "priority": None}]
    for bad in [{"id": "s100", "priority": 0}, {"id": "s100", "priority": True}, {"id": "s100", "action": None, "priority": 2},
                {"id": "s014", "priority": 1}, {"id": "s101", "priority": 1}, {"id": "s100", "action": "abandon"}]:
        obj["data"]["step_updates"][0] = bad
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
    del obj["data"]["step_updates"]
    for bad in [dict(create, parent_goal_id="g-other"), dict(create, parent_goal_id=None), dict(create, priority=True),
                dict(create, priority=None), dict(create, client_key="guessed"), {"action": "delete", "id": "g001"},
                {"action": "delete", "id": "g-other"}, {"action": "delete", "id": "g-missing"}, {"action": "delete", "id": "g-child", "priority": 1}]:
        obj["data"]["sub_goals"] = [bad]
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
    obj["data"]["sub_goals"] = [delete, delete]
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))
    obj["data"]["sub_goals"] = [delete]
    _child(case, "g-grandchild", "g-child")
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))
    case.detail.goals.pop()
    case.open("s200", goal="g-child")
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))


def test_wait_means_useful_focus_only_not_held_history_other_goal_or_empty_mutation():
    case = _case()
    case.open(quarantine=True)
    _child(case)
    case.open("s102", goal="g-child")
    obj = _wait()
    for extra in [{}, {"step_updates": [{"id": "s100", "priority": 3}]}, {"step_updates": [{"id": "s102", "priority": 3}]},
                  {"sub_goals": [{"action": "create", "parent_goal_id": "g001", "description": "검토"}]}]:
        with pytest.raises(ValueError):
            case.parse(json.dumps({"accepted": True, "data": {**obj["data"], **extra}}))
    case.open("s103", worker="already-reading")
    assert case.parse(json.dumps(obj)).kind == "noop"
    for extra in [{"step_updates": [{"id": "s103", "priority": 1}]}, {"step_updates": []}, {"sub_goals": []}, {"steps": []}]:
        with pytest.raises(ValueError):
            case.parse(json.dumps({"accepted": True, "data": {**obj["data"], **extra}}))


def test_snapshot_only_obligation_uniqueness_and_only_preexisting_sources_and_conditions():
    case = _case()
    obj = json.loads(_CHANGED)
    step = obj["data"]["steps"][0]
    other = deepcopy(step)
    other["check"].update(card_ref="r3", why="r3 s014 w2에서 판정한다.")
    card = dict(case.sheet["cards"][0], card_ref="r3", test_key="second-obligation")
    case.sheet["cards"].append(card)
    obj["data"]["steps"].append(other)
    case.sheet["coverage"]["card_bindings"]["r3"] = dict(case.sheet["coverage"]["card_bindings"]["r2"], slot_ref="looks-different")
    # No full binding, or a new local handle for the *same* trusted obligation, cannot create a sibling.
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))
    case.bindings["r3"] = deepcopy(case.bindings["r2"])
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))
    case.bindings["r3"]["slot_ref"] = "independent-slot"
    wire = case.normalize(case.parse(json.dumps(obj))).model_dump(by_alias=True)
    assert [(s["client_key"], s["test_key"]) for s in wire["steps"]] == [("step-000", "check-approval"), ("step-001", "second-obligation")]
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj), max_steps=1)
    case.sheet["coverage"]["remaining_allowance"] = 0
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))
    case.sheet["coverage"]["remaining_allowance"] = None
    card["test_condition_fact_ids"] = ["not-a-frozen-fact"]
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))
    card["test_condition_fact_ids"] = []
    card["from"] = other["from"] = ["step-000"]
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))


def _frozen_relation(case, command):
    ids = ["f017", "f019"]
    reason, status, actor = {"conflict_candidate": ("conflict_candidate", "needs_review", "operator_report"),
                             "supersedes": ("superseded", "superseded", "operator_correction"),
                             "confirm_conflict": ("confirmed_conflict", "conflicted", "operator_confirmation")}[command]
    affected = ids[:1] if command == "supersedes" else ids
    rows = []
    for fact in sorted(case.detail.facts, key=lambda f: f.id):
        row = {"fact_id": fact.id, "status": "condition_unrecorded", "reason_codes": ["condition_never_bound"]}
        if fact.id in affected:
            row.update(status=status, reason_codes=[reason, "condition_never_bound"],
                       review={"root_fact_id": fact.id, "path_fact_ids": [fact.id], "reason_code": reason})
        rows.append(row)
    relation = {"command": command, "evidence_ref": {"kind": "fact", "fact_id": "origin"}, "reason": "동결된 관계",
                "audit": {"actor_id": "user:test", "actor_kind": "operator", "event_seq": 17,
                          "authority": actor, "event_type": "evidence.relation." + ("conflict_confirmed" if command == "confirm_conflict" else command),
                          "created_at": "2026-01-01T11:00:00Z"}}
    if command == "supersedes":
        relation.update(replaced_fact_id=ids[0], replacement_fact_id=ids[1])
    else:
        relation["fact_ids"] = ids
    case.detail.evidence = EvidenceViewV2.model_validate({"policy": "rabbit:evidence-current-use:v2", "condition_heads": [],
        "condition_history": [], "fact_assessments": rows, "step_reviews": [], "relations": [relation]})
    return reason


@pytest.mark.parametrize("command", ["supersedes", "conflict_candidate", "confirm_conflict"])
def test_existing_relation_pair_rejected_and_only_authoritative_correction_blocks_condition_sources(command):
    case = _case()
    obj = json.loads(_CHANGED)
    case.sheet["recent"][0]["condition_status"] = _frozen_relation(case, command)
    if command != "conflict_candidate":
        obj["data"]["review"]["recent"][0]["effect"] = "unusable"
    case.sheet["cards"][0]["test_condition_fact_ids"] = ["f017"]
    if command == "conflict_candidate":
        assert case.parse(json.dumps(obj)).kind == "steps"
    else:
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
    case.open()
    del obj["data"]["steps"]
    assert case.parse(json.dumps(obj)).kind == "noop"
    obj["data"]["conflict_candidates"] = [_pair()]
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))


@pytest.mark.parametrize("branch", ["steps", "complete", "wait", "terminal_limitation"])
def test_conflict_sidecar_is_independent_and_retains_provenance_on_wire(branch):
    case = _case(limited=branch == "terminal_limitation")
    obj = json.loads(_LIMITED if branch == "terminal_limitation" else _CHANGED)
    if branch == "complete":
        obj = _completion(case)
    elif branch == "wait":
        case.open()
        obj = _wait()
    candidates = [_pair(support={"kind": "artifact", "artifact_id": "record-19"}), dict(_pair(), fact_ids=["f017", "origin"])]
    obj["data"]["conflict_candidates"] = candidates
    parsed = case.parse(json.dumps(obj))
    wire = case.normalize(parsed).model_dump(by_alias=True)
    assert wire["conflict_candidates"] == candidates
    assert wire["candidate_model"] == {"driver": "mock", "configured_model_id": None}
    assert wire["review"] == obj["data"]["review"]
    with pytest.raises(ValueError):
        normalize_plan_delta(parsed, identity=case.inputs()[0])  # missing model provenance


def test_conflict_sidecar_strict_canonical_unique_visible_refs_and_total_operation_boundaries():
    case = _case()
    case.open()
    obj = _wait()
    case.detail.facts.extend(Fact(id=f"f04{i}", description="기록") for i in range(8))
    candidates = [dict(_pair(), fact_ids=["f019", f"f04{i}"]) for i in range(8)]
    obj["data"].update(conflict_candidates=candidates, sub_goals=[{"action": "create", "parent_goal_id": "g001",
                      "priority": 0, "description": "검토"} for _ in range(56)])
    wire = case.normalize(case.parse(json.dumps(obj))).model_dump(by_alias=True)
    assert len(wire["sub_goals"]) + len(wire["conflict_candidates"]) == 64
    obj["data"]["sub_goals"].append(obj["data"]["sub_goals"][0])
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))
    del obj["data"]["sub_goals"]
    for batch in [candidates + [_pair()], [_pair(), _pair()], [dict(_pair(), fact_ids=["f019", "f017"])],
                  [dict(_pair(), fact_ids=["f017", "f017"])], [dict(_pair(), fact_ids=["f017", "foreign"])],
                  [_pair(support={"kind": "fact", "fact_id": "f001"})], [_pair(support={"kind": "artifact", "artifact_id": "hidden-artifact"})],
                  [dict(_pair(), reason="가" * 171)], [dict(_pair(), reason="x\x7fy")], [dict(_pair(), fact_ids=["가" * 86, "origin"])],
                  [dict(_pair(), evidence_ref=None)], [_pair(support={"kind": "fact", "fact_id": "f017", "artifact_id": "record-19"})], None]:
        obj["data"]["conflict_candidates"] = batch
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
    obj["data"]["conflict_candidates"] = [dict(_pair(), reason="가" * 170 + "ok")]
    assert len(case.parse(json.dumps(obj)).conflict_candidates[0].reason.encode()) == 512


def test_quoted_escaped_and_multibyte_citations_roundtrip_exactly_and_respect_utf8_limits():
    case = _case()
    obj = json.loads(_CHANGED)
    review = obj["data"]["review"]
    punctuation = 'm1 f017 "\\{review_json}. '
    statement = punctuation + "가" * ((384 - len(punctuation)) // 3)
    review["statement"] = statement + "x" * (384 - len(statement.encode()))
    step = obj["data"]["steps"][0]
    step["description"] = case.sheet["cards"][0]["description"] = '판정란: "READY"\\같음 {max_steps}'
    step["check"]["why"] = 's014 w2 r2 "\\" ' + "가" * 121
    wire = case.normalize(case.parse(json.dumps(obj, ensure_ascii=True))).model_dump(by_alias=True)
    assert wire["review"]["statement"] == review["statement"] and len(wire["review"]["statement"].encode()) == 384
    assert wire["steps"][0]["check"]["why"] == step["check"]["why"] and wire["steps"][0]["description"] == step["description"]
    review["statement"] += "x"
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))


def test_live_apply_body_still_refuses_review_check_or_v5_limitation_without_any_graph_effect(client):
    pid = _create_project(client)
    claim = _claim(client, pid)  # Ordinary legacy fixture only, no v5 worker or claim.
    assert claim.status_code == 200
    create = _case()
    plan = create.normalize(create.parse(_CHANGED)).model_dump(by_alias=True)
    stop = _case(limited=True)
    limitation = stop.normalize(stop.parse(_LIMITED)).model_dump(by_alias=True)
    with db.get_conn() as conn:
        before = list(conn.iterdump())
    for body in [plan, {"review": plan["review"], "no_op": {"kind": "work_remains"}}, {"steps": plan["steps"]},
                 {"no_op": limitation["no_op"]}, limitation]:
        response = _apply(client, pid, claim, body)
        assert response.status_code == 422 and response.json()["detail"]["code"] == "INVALID_PLAN_DELTA"
    with db.get_conn() as conn:
        assert list(conn.iterdump()) == before


def test_review_checks_group_has_an_independent_8192_canonical_byte_boundary():
    # Stress the parser's independent cap with a synthetic unfitted projection. The upstream
    # selector must separately refuse an oversized sheet, never trim it to make this answer legal.
    case = _case()
    obj = json.loads(_CHANGED)
    review = obj["data"]["review"]
    rows, echoes = [], []
    for index in range(4):
        sid, fid = f"s{index}" + "\\" * 222, f"f{index}" + '"' * 222
        rows.append(dict(case.sheet["recent"][0], step_id=sid, fact_id=fid, event_seq=20 - index, execution_id=f"exec-{index}"))
        echoes.append(dict(review["recent"][0], step_id=sid, fact_id=fid))
        case.detail.steps.append(case.detail.steps[0].model_copy(update={"id": sid, "to": fid}))
        case.detail.facts.append(Fact(id=fid, description="기록", producer_step_id=sid))
    review.update(recent=echoes, statement=f"m1 {echoes[0]['fact_id']} 근거 불충분.")
    case.sheet["recent"] = rows
    case.sheet["coverage"]["total_focus_concluded"] = 4
    steps, cards, bindings = [], [], {}
    for index in range(3):
        ref = f"r{index}"
        prior = rows[0]["step_id"]
        proposal = deepcopy(obj["data"]["steps"][0])
        proposal["check"].update(card_ref=ref, prior_step_id=prior, why=f"{prior} {ref} w2 근거 확인.")
        steps.append(proposal)
        cards.append(dict(case.sheet["cards"][0], card_ref=ref, prior_step_id=prior, test_key=f"key-{index}"))
        bindings[ref] = dict(case.bindings["r2"], slot_ref=f"slot-{index}", prior_step_id=prior)
    case.sheet["cards"], case.bindings = cards, bindings
    case.sheet["coverage"]["card_bindings"] = {ref: {k: v for k, v in binding.items() if k not in {"operands", "condition_heads", "predicate"}}
                                              for ref, binding in bindings.items()}
    obj["data"]["steps"] = steps
    group = {"review": review, "checks": [s["check"] for s in steps]}
    room = 8192 - len(canonical_json_bytes(group))
    check = steps[-1]["check"]
    check["why"] += "\\" * (room // 2) + "x" * (room % 2)
    assert len(check["why"].encode()) < 384 and len(canonical_json_bytes(group)) == 8192
    assert len(case.normalize(case.parse(json.dumps(obj))).steps) == 3
    check["why"] += "x"
    assert len(canonical_json_bytes(group)) == 8193
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))
