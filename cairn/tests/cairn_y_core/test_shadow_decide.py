"""Frozen sheet/reply contract controls. No worker, provider, or live v5 claim."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, replace
import hashlib
import json

from pydantic import ValidationError
import pytest

from cairn.dispatcher.contracts import ParsedDecide
from cairn.dispatcher.decision_context import DECISION_CONTEXT_POLICIES, _load_frozen_decision_snapshot
from cairn.dispatcher.prompting import load_prompt
from cairn.dispatcher.shadow_decide import (
    REVIEW_FILENAME, SHADOW_CONTRACT, SHADOW_POLICY, load_pinned_decide_prompt,
    parse_pinned_decide_output, render_shadow_decide_prompt,
)
from cairn.dispatcher.shadow_plan import EvidenceReview, ShadowPlanDeltaRequest, ShadowPlanStepCreate, ShadowPlanTerminalLimitation
from cairn.dispatcher.tasks.decide import normalize_plan_delta
from cairn.dispatcher.workers.adapters.mock import mock_shadow_decide_output
from cairn.server.commands import canonical_json_bytes
from cairn.server.models import CandidateModelSource, Fact, PlanDeltaRequest, ProjectDetail
from conftest import make_decision_identity, make_project, make_step

# Both entire legal provider replies from cognition §3; deliberately not produced by the mock/validator.
_CHANGED = '''{"accepted":true,"data":{"review":{"goal_id":"g001","window":{"basis_seq":29,"as_of":"2026-01-02T10:00:00Z","root_goal_id":"g001","anchor_kind":"activation","anchor_seq":3,"anchor_at":"2026-01-01T10:00:00Z","attempts_since":1},"missing":1,"gap_ref":"m1","recent":[{"step_id":"s014","fact_id":"f017","strategy_class":"read_field","result":"inconclusive","takeaway_ref":"h17","effect":"unanswered"}],"statement":"f017에는 승인란이 없어 m1은 아직 입증되지 않았다."},"steps":[{"goal_id":"g001","from":["f019"],"description":"등록된 체크리스트의 승인란을 읽는다.","check":{"card_ref":"r2","strategy_class":"read_field","relation":"changed_input","prior_step_id":"s014","change_ref":"w2","expect_case":"case-c","falsify_case":"case-a","unknown_case":"case-b","why":"s014에서 누락된 승인란이 w2의 새 기록에 포함되어 r2를 판정할 수 있다."}}]}}'''
_LIMITED = '''{"accepted":true,"data":{"review":{"goal_id":"g001","window":{"basis_seq":42,"as_of":"2026-01-04T04:00:00Z","root_goal_id":"g001","anchor_kind":"activation","anchor_seq":3,"anchor_at":"2026-01-01T10:00:00Z","attempts_since":1},"missing":1,"gap_ref":"m1","recent":[{"step_id":"s014","fact_id":"f017","strategy_class":"read_field","result":"inconclusive","takeaway_ref":"h17","effect":"unanswered"}],"statement":"f017로는 m1의 승인 상태를 판단할 수 없으며 이후 확인된 변경도 없다."},"terminal_limitation":{"code":"unchanged_inputs","blocker_ref":"b1","resume_on":"material_input_change","description":"m1의 승인란이 있는 새 기록 없이는 같은 결론만 반복된다."}}}'''
_DIGESTS = {"default": "d3d98fdd9039c13b1f104b025ed1cba202121754e61e529cf50a0f7c09d700dc",
            "mock": "594c348c2f16767ac995164e8c0a84bd87ef431b650aa96b23673f2d09ab84b4"}
_LEGACY_DIGESTS = {"default": "dd8179a8b5e38eec5d8f471d3d3988f59eab5ea88a0830e740b6ca5736e682d2",
                   "mock": "5a8f7bf905d042d8e6bfaea10382ce4ef4148a3c19b57d59653c77ed6fb45bd7"}


@dataclass
class FrozenCase:
    detail: ProjectDetail
    sheet: dict
    bindings: dict

    def inputs(self):
        snapshot = canonical_json_bytes(self.detail.model_dump(mode="json", by_alias=True))
        identity = replace(make_decision_identity(), event_seq=self.sheet["window"]["basis_seq"],
                           snapshot_sha256=hashlib.sha256(snapshot).hexdigest())
        frozen = _load_frozen_decision_snapshot(snapshot, identity, project_id=self.detail.project.id,
                                                project_created_at=self.detail.project.created_at)
        # f001 and its artifact exist, but neither is on the model's read surface.
        context = {"facts": [f.model_dump() for f in self.detail.facts if f.id != "f001"],
                   "open_steps": [s.model_dump(by_alias=True) for s in frozen.open_steps]}
        files = {"decision-context.json": canonical_json_bytes(context), REVIEW_FILENAME: canonical_json_bytes(self.sheet),
                 "decision-index.json": b'{"artifacts":[]}', "decision-evidence-annex.json": b'{"facts":[]}'}
        return identity, frozen, files

    def parse(self, raw, *, max_steps=3, **kwargs):
        _, frozen, files = self.inputs()
        before = frozen.detail.model_dump_json(by_alias=True)
        try:
            return parse_pinned_decide_output(raw, frozen=frozen, files=files, policy=SHADOW_POLICY, contract=SHADOW_CONTRACT,
                                              card_bindings=self.bindings, max_steps=max_steps, **kwargs)
        finally:
            assert frozen.detail.model_dump_json(by_alias=True) == before

    def normalize(self, parsed):
        identity, _, _ = self.inputs()
        return normalize_plan_delta(parsed, identity=identity,
                                    candidate_model=CandidateModelSource(driver="mock") if parsed.conflict_candidates else None)

    def prompt(self, group):
        _, frozen, files = self.inputs()
        return render_shadow_decide_prompt(policy=SHADOW_POLICY, contract=SHADOW_CONTRACT, group=group,
                                          prompt_sha256=_DIGESTS[group], frozen=frozen, files=files,
                                          max_steps=3, decision_context_ref="inert:{max_steps}")

    def open(self, sid="s100", *, goal="g001", worker=None, quarantine=False):
        step = make_step(sid).model_copy(update={"goal_id": goal, "worker": worker, "from_": ["origin"]})
        self.detail.steps.append(step)
        frontier = self.sheet["frontier"]
        suffix = "quarantine_count" if quarantine else "open_count"
        frontier["project_" + suffix] += 1
        if quarantine:
            self.detail.reconciliation_required_step_ids.append(sid)
        if goal == self.sheet["goal_id"]:
            frontier["focus_" + suffix] += 1
            if not quarantine:
                frontier["focus_open_step_ids"].append(sid)


def _case(*, limited=False):
    detail = make_project(steps=[make_step("s014").model_copy(update={"goal_id": "g001", "to": "f017",
                          "concluded_at": "2026-01-01T12:00:00Z", "worker": None})])
    detail.facts.extend([Fact(id="f017", description="승인란 없음", producer_step_id="s014", test_result="inconclusive"),
                         Fact(id="f019", description="교체 체크리스트", artifact_ids=["record-19"])])
    detail.facts[1].artifact_ids = ["hidden-artifact"]
    window = {"basis_seq": 42 if limited else 29, "as_of": "2026-01-04T04:00:00Z" if limited else "2026-01-02T10:00:00Z",
              "root_goal_id": "g001", "anchor_kind": "activation", "anchor_seq": 3,
              "anchor_at": "2026-01-01T10:00:00Z", "attempts_since": 1}
    recent = {"step_id": "s014", "fact_id": "f017", "event_seq": 15, "execution_id": "execution-14", "question": "승인 여부?",
              "observation": "승인란 없음", "strategy_class": "read_field", "result": "inconclusive", "takeaway_ref": "h17",
              "takeaway": "이 버전에는 승인란이 없다.", "condition_status": "usable"}
    card = {"card_ref": "r2", "goal_id": "g001", "from": ["f019"], "description": "등록된 체크리스트의 승인란을 읽는다.",
            "strategy_class": "read_field", "cases": {"expect_case": "case-c", "falsify_case": "case-a", "unknown_case": "case-b"},
            "relation": "changed_input", "prior_step_id": "s014", "change_ref": "w2", "test_key": "check-approval",
            "test_question": "승인란이 READY인가?", "test_method": "서명된 체크리스트", "test_condition_fact_ids": []}
    display = {"criterion_ref": "m1", "subject_ref": "sub1", "slot_ref": "approval", "case_meanings":
               {"case-a": "contrary", "case-b": "absent", "case-c": "ready"}, "prior_step_id": "s014", "change_ref": "w2"}
    binding = {**display, "operands": [{"fact_id": "f019", "artifact_id": "record-19", "content_sha256": "9" * 64,
               "provenance_id": "signed-checklist"}], "predicate": "ready", "condition_heads": []}
    coverage = {"history_complete": True, "inventory_complete": True, "attempts_since_lower_bound": False, "total_focus_concluded": 1,
                "older_focus_concluded": 0, "unassigned_since": 0, "unknown_since": 0, "legacy_untyped_focus": 0, "omitted_cards": 0,
                "remaining_allowance": None, "dispositions": {}, "card_bindings": {} if limited else {"r2": display}}
    sheet = {"goal_id": "g001", "window": window, "missing": 1, "gap_ref": "m1", "recent": [recent], "cards": [] if limited else [card],
             "completion_witness_fact_ids": [], "blockers": [{"code": "unchanged_inputs", "blocker_ref": "b1",
             "resume_on": "material_input_change"}] if limited else [], "coverage": coverage,
             "frontier": {"focus_open_step_ids": [], "focus_open_count": 0, "project_open_count": 0,
                          "focus_quarantine_count": 0, "project_quarantine_count": 0}}
    return FrozenCase(detail, sheet, {} if limited else {"r2": binding})


def _completion(case):
    case.sheet.update(missing=0, gap_ref=None, cards=[], blockers=[], completion_witness_fact_ids=["f019"])
    review = json.loads(_LIMITED)["data"]["review"]
    review.update(window=case.sheet["window"], missing=0, gap_ref=None, statement="f017 이후 g001 기준을 충족했다.")
    return {"accepted": True, "data": {"review": review, "complete": {"goal_id": "g001", "from": ["f019"], "description": "기준 충족"}}}


def _wait():
    return {"accepted": True, "data": {"review": json.loads(_CHANGED)["data"]["review"]}}


def _pair(*, support=None):
    return {"fact_ids": ["f017", "f019"], "evidence_ref": support or {"kind": "fact", "fact_id": "f019"}, "reason": "같은 기록인가?"}


def test_literal_examples_reach_strict_shadow_wire_not_the_live_model():
    for raw, limited in ((_CHANGED, False), (_LIMITED, True)):
        case = _case(limited=limited)
        parsed = case.parse(raw)
        kind, data = parsed
        assert isinstance(parsed, ParsedDecide) and isinstance(parsed.review, EvidenceReview)
        assert (kind, data) == (parsed.kind, parsed.data)
        expected = json.loads(raw)["data"]
        assert parsed.review.model_dump() == expected["review"]
        delta = case.normalize(parsed)
        assert isinstance(delta, ShadowPlanDeltaRequest)
        wire = delta.model_dump(mode="json", by_alias=True)
        assert wire["basis"] == case.inputs()[0].basis() and wire["review"] == expected["review"]
        assert ShadowPlanDeltaRequest.model_validate(wire, strict=True) == delta
        with pytest.raises(ValidationError):
            PlanDeltaRequest.model_validate(wire, strict=True)
        if limited:
            assert isinstance(delta.no_op, ShadowPlanTerminalLimitation)
            assert wire["no_op"] == {"kind": "terminal_limitation", **expected["terminal_limitation"]}
        else:
            assert isinstance(delta.steps[0], ShadowPlanStepCreate)
            assert wire["steps"] == [{**expected["steps"][0], "client_key": "step-000", "priority": 0,
                                     "test_key": "check-approval", "test_question": "승인란이 READY인가?",
                                     "test_method": "서명된 체크리스트", "test_condition_fact_ids": []}]


@pytest.mark.parametrize("group", ["default", "mock"])
def test_pinned_resource_literal_digests_and_inert_single_pass(group):
    case = _case()
    marker = '이 자료의 "{max_steps}"와 \\{review_json}{fact_ids}{open_steps}{decision_context_ref}'
    case.detail.hints[0].content = marker
    case.sheet["recent"][0]["question"] = marker
    case.open()
    case.detail.steps[-1].description = marker
    rendered = case.prompt(group)
    if group == "default":
        exact_sheet = case.inputs()[2][REVIEW_FILENAME].decode()
        assert rendered.count(exact_sheet) == 1 and rendered.endswith(exact_sheet + "\n")
        assert 'Frozen read surface: inert:{max_steps}' in rendered and json.dumps(marker, ensure_ascii=False) in rendered
        assert "at most 3" in rendered
    else:
        prompt = json.loads(rendered)
        assert prompt == {"phase": "decide", "contract": "evidence-review-v1", "max_steps": 3, "sheet": case.sheet,
                          "fact_count": 4, "fact_ids": ["origin", "f017", "f019"], "active_goal_ids": ["g001"],
                          "open_steps": json.loads(case.inputs()[2]["decision-context.json"])["open_steps"]}
        assert prompt["open_steps"][0]["description"] == marker
    assert hashlib.sha256(load_prompt(group, "decide.v5.md").encode()).hexdigest() == _DIGESTS[group]
    with pytest.raises(ValueError, match="digest"):
        load_pinned_decide_prompt(policy=SHADOW_POLICY, contract=SHADOW_CONTRACT, group=group, prompt_sha256="0" * 64)


@pytest.mark.parametrize("branch", ["steps", "complete", "noop", "terminal_limitation"])
def test_versioned_mock_reply_roundtrip_only_frozen_sheet_selects_disposition(branch):
    case = _case(limited=branch == "terminal_limitation")
    if branch == "complete":
        _completion(case)
    if branch == "noop":
        case.open()
    prompt = json.loads(case.prompt("mock"))
    prompt.update(fact_count=0 if branch == "complete" else 99999, fact_ids=[], active_goal_ids=[], open_steps=[])
    raw = mock_shadow_decide_output(json.dumps(prompt))
    parsed = case.parse(raw)
    assert parsed.kind == branch and case.normalize(parsed).review == parsed.review
    if branch == "noop":
        assert set(json.loads(raw)["data"]) == {"review"}
        assert case.normalize(parsed).no_op.kind == "work_remains"


def test_unknown_pins_no_downgrade_and_old_pins_still_accept_their_own_grammar():
    case = _case()
    case.open()
    _, frozen, files = case.inputs()
    for policy in DECISION_CONTEXT_POLICIES:
        for group in ("default", "mock"):
            template = load_pinned_decide_prompt(policy=policy, contract=None, group=group, prompt_sha256=None)
            assert hashlib.sha256(template.encode()).hexdigest() == _LEGACY_DIGESTS[group]
        args = dict(policy=policy, contract=None, frozen=frozen, files=files, card_bindings={}, max_steps=1)
        assert parse_pinned_decide_output('historical: {} ok', **args).review is None
        assert parse_pinned_decide_output('{"accepted":false,"reason":"unavailable"}', **args).kind == "rejected"
        with pytest.raises(ValueError):
            parse_pinned_decide_output(_CHANGED, **args)
    for policy, contract in [(SHADOW_POLICY, None), (SHADOW_POLICY, "unknown"), ("unrecognized", SHADOW_CONTRACT),
                             ("rabbit:decision-context:selected-v4", SHADOW_CONTRACT)]:
        with pytest.raises(ValueError, match="pin"):
            parse_pinned_decide_output(_CHANGED, policy=policy, contract=contract, frozen=frozen,
                                       files=files, card_bindings={}, max_steps=1)
    old = normalize_plan_delta("terminal_limitation", {"code": "old", "description": "unchanged"}, case.inputs()[0])
    assert type(old) is PlanDeltaRequest and "review" not in old.model_dump()
    assert old.no_op.model_dump() == {"kind": "terminal_limitation", "code": "old", "description": "unchanged"}


def _dict_paths(obj, path=()):
    if isinstance(obj, dict):
        yield path, obj
        for key, value in obj.items():
            yield from _dict_paths(value, (*path, key))
    if isinstance(obj, list):
        for index, value in enumerate(obj):
            yield from _dict_paths(value, (*path, index))


def _at(obj, path):
    for key in path:
        obj = obj[key]
    return obj


@pytest.mark.parametrize("branch", ["steps", "terminal_limitation", "complete", "wait", "administration", "conflict_candidate"])
def test_each_requested_field_is_accepted_and_every_required_member_extra_and_duplicate_is_checked(branch):
    case = _case(limited=branch == "terminal_limitation")
    obj = json.loads(_LIMITED if branch == "terminal_limitation" else _CHANGED)
    if branch == "complete":
        obj = _completion(case)
    elif branch in {"wait", "administration", "conflict_candidate"}:
        case.open()
        obj = _wait()
        if branch == "administration":
            obj["data"].update(step_updates=[{"id": "s100", "priority": 5}], sub_goals=[{"action": "create",
                                "description": "기록 확인", "parent_goal_id": "g001", "priority": 1}])
        if branch == "conflict_candidate":
            obj["data"]["conflict_candidates"] = [_pair()]
    assert case.normalize(case.parse(json.dumps(obj))).review.model_dump() == obj["data"]["review"]
    for path, node in _dict_paths(obj):
        extra = deepcopy(obj)
        _at(extra, path)["not_requested"] = "never executable"
        with pytest.raises(ValueError):
            case.parse(json.dumps(extra))
        for key in node:
            # Removing an optional sidecar/admin branch can itself be a legal decision.
            optional = (path == ("data",) and key in {"step_updates", "sub_goals", "conflict_candidates"}
                        or path == ("data", "sub_goals", 0) and key == "priority")
            if not optional:
                missing = deepcopy(obj)
                del _at(missing, path)[key]
                with pytest.raises(ValueError):
                    case.parse(json.dumps(missing))
            # Inject a real duplicate at exactly this object, not just the root.
            duplicate = deepcopy(obj)
            _at(duplicate, path)["__duplicate__"] = node[key]
            with pytest.raises(ValueError):
                case.parse(json.dumps(duplicate).replace('"__duplicate__":', json.dumps(key) + ":"))


@pytest.mark.parametrize("raw", [None, "", " \t", "not a response", "[]", "null", "{}", '{"accepted":false}',
                                  '{"accepted":1,"data":{}}', '{"accepted":"true","data":{}}',
                                  "```json\n" + _LIMITED + "\n```", "preface: " + _CHANGED,
                                  _LIMITED + " disclaimers", _LIMITED + "{}", _CHANGED.replace('"missing":1', '"missing":NaN')])
def test_refusal_silence_garbage_extra_text_are_non_decisions(raw):
    with pytest.raises(ValueError) as raised:
        _case(limited=True).parse(raw)
    assert raised.value.__context__ is None


@pytest.mark.parametrize("failure", ["timed_out", "provider_failed"])
def test_a_failed_provider_cannot_submit_even_a_complete_valid_limitation(failure):
    with pytest.raises(ValueError, match="no Decision"):
        _case(limited=True).parse(_LIMITED, **{failure: True})


@pytest.mark.parametrize("path,bad", [
    ("goal_id", "g999"), ("window.basis_seq", 30), ("window.as_of", "2026-01-02T10:00:01Z"),
    ("window.root_goal_id", "g002"), ("window.anchor_kind", "coverage_start"), ("window.anchor_seq", 4),
    ("window.anchor_at", "2026-01-01T10:00:01Z"), ("window.attempts_since", True), ("missing", True),
    ("missing", 1.0), ("missing", "1"), ("missing", 2), ("gap_ref", "m2"), ("recent", []),
    ("recent.0.strategy_class", "unclassified"), ("recent.0.result", "execution_error"),
    ("recent.0.effect", "unusable"), ("recent.0.takeaway_ref", "not_recorded"),
    ("recent.0.step_id", "s013"), ("recent.0.fact_id", "f018"), ("statement", ""),
    ("statement", "f017 m10"), ("statement", "af017 m1"), ("statement", "f017.v2 m1"),
    ("statement", "f017 m1\x00"), ("statement", "m1\nf017"), ("statement", "m1 f017" + "가" * 128),
])
def test_review_matches_exact_values_identifiers_tokens_and_bytes(path, bad):
    obj = json.loads(_CHANGED)
    parts = [int(k) if k.isdigit() else k for k in path.split(".")]
    _at(obj["data"]["review"], parts[:-1])[parts[-1]] = bad
    with pytest.raises(ValueError):
        _case().parse(json.dumps(obj))


@pytest.mark.parametrize("key,bad", [("anchor_seq", -1), ("anchor_seq", True), ("anchor_seq", 30), ("attempts_since", 2**53),
                                      ("attempts_since", 1.0), ("attempts_since", "1"), ("anchor_kind", "model_progress"),
                                      ("as_of", "2026-02-30T10:00:00Z"), ("as_of", "2026-01-02T10:00:00+00:00"),
                                      ("anchor_at", "2026-01-01T10:00:00.0Z"), ("anchor_at", "2026-01-02T10:01:00Z")])
def test_window_rejects_equal_but_invalid_frozen_fields(key, bad):
    case = _case()
    obj = json.loads(_CHANGED)
    case.sheet["window"][key] = obj["data"]["review"]["window"][key] = bad
    with pytest.raises(ValueError):
        case.parse(json.dumps(obj))


@pytest.mark.parametrize("status", ["usable", "condition_unrecorded", "conflict_candidate", "superseded", "confirmed_conflict",
                                     "bound_generation_stale", "condition_retracted", "unusable_dependency"])
def test_recent_echo_preserves_all_four_ordered_historic_results_fact_bound_takeaway_and_current_effect(status):
    case = _case()
    obj = json.loads(_CHANGED)
    rows = []
    echo = []
    for i, (result, effect) in enumerate([("supported", "scoped_support"), ("not_observed", "scoped_negative"),
                                          ("execution_error", "no_test"), ("untyped", "unknown")]):
        sid, fid, ref = f"s0{14-i}", f"f0{17-i}", f"h{17-i}" if i != 3 else "not_recorded"
        common = {"fact_id": fid, "step_id": sid, "takeaway_ref": ref, "strategy_class": "unclassified", "result": result}
        rows.append({**case.sheet["recent"][0], **common, "takeaway": None if i == 3 else "확인한 값", "condition_status": status,
                     "event_seq": 20 - i, "execution_id": f"exec-{i}", "question_truncated": True})
        echo.append({**common, "effect": effect if status in {"usable", "condition_unrecorded", "conflict_candidate"} else "unusable"})
    case.sheet.update(recent=rows)
    case.sheet["coverage"].update(total_focus_concluded=7, older_focus_concluded=3, legacy_untyped_focus=1)
    obj["data"]["review"]["recent"] = echo
    assert case.parse(json.dumps(obj)).review.recent[-1].result == "untyped"
    for bad in [echo[:-1], echo[::-1], echo[1:] + echo[:1], [dict(echo[0], takeaway_ref=echo[1]["takeaway_ref"]), *echo[1:]],
                [dict(echo[0], effect="unanswered"), *echo[1:]], [dict(echo[0], condition_status=status), *echo[1:]]]:
        obj["data"]["review"]["recent"] = bad
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))


@pytest.mark.parametrize("relation", ["first", "different_class", "changed_input"])
def test_check_exact_conditional_shape_designated_class_case_roles_and_source_order(relation):
    case = _case()
    obj = json.loads(_CHANGED)
    card, step = case.sheet["cards"][0], obj["data"]["steps"][0]
    check = step["check"]
    card["relation"] = check["relation"] = relation
    if relation != "changed_input":
        del check["change_ref"], card["change_ref"]
    if relation == "first":
        del check["prior_step_id"], card["prior_step_id"]
    if relation == "different_class":
        card["from"] = step["from"] = ["f017", "f019"]
        card["strategy_class"] = check["strategy_class"] = "cross_record"
    case.sheet["cards"][0].pop("test_method")
    case.sheet["cards"][0]["test_condition_fact_ids"] = ["f017"]
    wire = case.normalize(case.parse(json.dumps(obj))).model_dump(by_alias=True)
    assert wire["steps"][0]["check"] == check and "test_method" not in wire["steps"][0]
    assert wire["steps"][0]["test_condition_fact_ids"] == ["f017"]
    bad_checks = [dict(check, falsify_case=check["unknown_case"], unknown_case=check["falsify_case"]),
                  dict(check, falsify_case=check["expect_case"]), dict(check, unknown_case="other-card-case"),
                  dict(check, card_ref="r9"), dict(check, card_ref="x" * 65), dict(check, strategy_class="other"),
                  dict(check, relation="none"), dict(check, why="s014 w2 but not r20"), dict(check, why="r2\x7f s014 w2"),
                  dict(check, why="r2 s014 w2" + "가" * 128)]
    # Even an internally coherent alternate relation cannot replace the designated one.
    alternate = {k: v for k, v in check.items() if k not in {"prior_step_id", "change_ref"}}
    alternate["relation"] = "first" if relation != "first" else "changed_input"
    if relation == "first":
        alternate.update(prior_step_id="s014", change_ref="w2")
    bad_checks.append(alternate)
    for key in ("prior_step_id", "change_ref"):
        bad_checks.append(dict(check, **{key: None}))
        if key in check:
            bad_checks += [{k: v for k, v in check.items() if k != key}, dict(check, **{key: "wrong"}),
                           dict(check, why=check["why"].replace(check[key], "wrong"))]
        else:
            bad_checks.append(dict(check, **{key: "s014" if key == "prior_step_id" else "w2"}))
    for bad in bad_checks:
        step["check"] = bad
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
    step["check"] = check
    for bad in [dict(step, goal_id="g002"), dict(step, description=step["description"] + "!"), dict(step, **{"from": []}),
                dict(step, priority=0), dict(step, test_key="client-key"), dict(step, test_condition_fact_ids=[]),
                dict(step, **{"from": ["f020"]})]:
        obj["data"]["steps"] = [bad]
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))
    if relation == "different_class":
        obj["data"]["steps"] = [dict(step, **{"from": step["from"][::-1]})]
        with pytest.raises(ValueError):
            case.parse(json.dumps(obj))


def test_resource_digest_covers_bytes_not_just_normalized_template_text(tmp_path, monkeypatch):
    from cairn.dispatcher import shadow_decide

    directory = tmp_path / "default"
    directory.mkdir()
    template = load_prompt("default", "decide.v5.md")
    (directory / "decide.v5.md").write_bytes(template.replace("\n", "\r\n").encode())
    monkeypatch.setattr(shadow_decide.resources, "files", lambda _: tmp_path)
    with pytest.raises(ValueError, match="digest"):
        load_pinned_decide_prompt(policy=SHADOW_POLICY, contract=SHADOW_CONTRACT, group="default", prompt_sha256=_DIGESTS["default"])
