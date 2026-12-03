"""End-to-end controls for the non-actuating selected-v5 store and pipeline."""

from contextlib import closing, contextmanager
from dataclasses import fields
from hashlib import sha256
from importlib.resources import files
import json
import re
import sqlite3

import pytest

from cairn.decision_review import ReviewBlocker, ReviewResourcePin
from cairn.dispatcher import shadow_review_pipeline as pipeline
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.shadow_review_pipeline import ShadowReviewValidationFailure, run_shadow_review
from cairn.server.commands import IdempotencyConflict, canonical_json_bytes
from cairn.server.shadow_review_store import (
    MAX_SHADOW_REPLY_UTF8_BYTES, ShadowReviewHistoryError, ShadowReviewRecord,
    initialize_shadow_review_store, read_shadow_review_record,
)
from conftest import make_step
from test_decision_review_sheet import (
    CONTRACT_BYTES, make_review_attempt, make_review_candidate, make_review_fixture, shadow_snapshot,
)
from test_shadow_decide import _CHANGED

_RECEIPTS = "offline_shadow_review_receipts"
_RECORDS = "offline_shadow_review_records"
_BLOCKER = ReviewBlocker(code="missing_evidence", blocker_ref="b1", resume_on="material_input_change")


@contextmanager
def _transaction(path):
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        yield conn


@pytest.fixture
def store(tmp_path):
    private = tmp_path / "private-diagnostics"
    private.mkdir(mode=0o700)
    path = private / "offline.db"
    with _transaction(path) as conn:
        initialize_shadow_review_store(conn)
        conn.execute("CREATE TABLE frozen_inventory (record TEXT)")
        conn.execute("INSERT INTO frozen_inventory VALUES ('unchanged')")
    return path


def _counts(conn):
    return tuple(conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] for table in (_RECEIPTS, _RECORDS))


def _inputs(project, authority, *, group="default", max_steps=3, prompt=None):
    resources = ReviewResourcePin.from_resources(
        prompt_group=group, max_steps=max_steps, contract=CONTRACT_BYTES,
        prompt=prompt if prompt is not None else files("cairn.dispatcher.prompts").joinpath(group, "decide.v5.md").read_bytes(),
    )
    snapshot, identity = shadow_snapshot(project, authority, resources)
    return dict(snapshot_bytes=snapshot, identity=identity, contract_bytes=CONTRACT_BYTES,
                project_id=project.project.id, project_created_at=project.project.created_at)


def _case(*, group="default", branch="steps", max_steps=3):
    project, authority = make_review_fixture()
    focus, = authority.eligible_foci
    if branch == "complete":
        focus = focus.model_copy(update={"candidates": (), "unverified_criteria": (), "completion_witness_fact_ids": ("f019",)})
    elif branch == "noop":
        project.steps.append(make_step("sopen").model_copy(update={"goal_id": "g001", "from_": ["f019"]}))
        authority = authority.model_copy(update={"admissible_step_ids": ("sopen",)})
    elif branch in {"terminal_limitation", "unwarranted"}:
        focus = focus.model_copy(update={"candidates": (), "blockers": (_BLOCKER,) if branch == "terminal_limitation" else ()})
    return _inputs(project, authority.model_copy(update={"eligible_foci": (focus,)}), group=group, max_steps=max_steps)


def _pin(args):
    return derive_decision_context_pin(**{k: v for k, v in args.items() if k != "contract_bytes"}, policy=pipeline.SHADOW_POLICY)


def _limitation_reply():
    content = json.loads(_CHANGED)
    del content["data"]["steps"]
    content["data"]["terminal_limitation"] = _BLOCKER.model_dump() | {"description": "m1 판정에 필요한 기록이 없다."}
    return content


def _assert_invalid(conn, result):
    assert type(result) is ShadowReviewValidationFailure
    assert result.code == "invalid_review" and re.fullmatch(r"[0-9a-f]{64}", result.basis_fingerprint)
    assert {member.name for member in fields(result)} == {"code", "basis_fingerprint"}
    assert _counts(conn) == (0, 0)


def test_run_shadow_review_from_real_frozen_claim_retains_exact_order_and_binding(store, monkeypatch):
    project, authority = make_review_fixture()
    marker = '인용된 자료: "{max_steps}", {review_json}'
    project.facts[1].description = project.hints[0].content = marker
    older, step, fact = make_review_attempt(9, result="not_observed")
    project.steps.append(step)
    project.facts.append(fact)
    focus, = authority.eligible_foci
    second = make_review_candidate(n=3)
    authority = authority.model_copy(update={
        "conclusions": (older, *authority.conclusions),
        "eligible_foci": (focus.model_copy(update={"candidates": (*focus.candidates, second)}),),
    })
    args = _inputs(project, authority)
    pinned = _pin(args)
    content = json.loads(_CHANGED)
    review = content["data"]["review"]
    review["window"]["attempts_since"] = 2
    review["recent"].append({"step_id": "s009", "fact_id": "f012", "strategy_class": "read_field",
                             "result": "not_observed", "takeaway_ref": "h12", "effect": "scoped_negative"})
    content["data"]["steps"].insert(0, {"goal_id": "g001", "from": ["f019"], "description": second.card.description,
        "check": {"card_ref": "r3", "relation": "first", "strategy_class": "read_field", "expect_case": "case-c",
                  "falsify_case": "case-a", "unknown_case": "case-b", "why": "r3의 판정 조건을 확인한다."}})
    raw = " \n" + json.dumps(content, ensure_ascii=False, indent=1) + "\n"
    render = pipeline.render_shadow_decide_prompt
    prompts = []

    def capture(**kwargs):
        result = render(**kwargs)
        prompts.append(result)
        return result

    monkeypatch.setattr(pipeline, "render_shadow_decide_prompt", capture)
    monkeypatch.setattr(pipeline, "mock_shadow_decide_output", lambda *_: pytest.fail("external reply cannot invoke mock"))
    # The state after freeze is not an input to the renderer, parser, or store.
    project.facts.clear()
    with _transaction(store) as conn:
        record = run_shadow_review(conn, **args, reply=raw)
        assert type(record) is ShadowReviewRecord
        assert _counts(conn) == (1, 1)
        assert list(conn.execute("SELECT record FROM frozen_inventory")) == [("unchanged",)]
        assert conn.total_changes == 2
        assert conn.execute(f"SELECT * FROM {_RECEIPTS}").fetchone() == (*record.key, record.request_sha256)
        assert conn.execute(f"SELECT * FROM {_RECORDS}").fetchone() == (*record.key, record.request_json, raw.encode())
    [prompt] = prompts
    sheet = pinned.model_package().review_sheet.decode()
    assert prompt.count(sheet) == 1 and prompt.endswith(sheet + "\n")
    assert json.loads(sheet)["recent"][0]["observation"] == marker
    assert json.dumps(marker, ensure_ascii=False) in prompt.split("# Decide:", 1)[0]
    assert "Frozen read surface: decision-context.json" in prompt and "at most 3" in prompt
    assert record.untrusted_reply_utf8 == raw.encode() and review["statement"] not in repr(record)
    request = json.loads(record.request_json)
    assert request == {
        "basis": pinned.frozen.reference.model_dump(), "resources": pinned.frozen.review.resources.model_dump(),
        "context_sha256": pinned.sha256, "disposition": "steps", "review": review,
        "checks": [{"goal_id": "g001", "source_fact_ids": ["f019"], "check": proposal["check"]}
                   for proposal in content["data"]["steps"]],
        "terminal_limitation": None, "untrusted_reply_sha256": sha256(raw.encode()).hexdigest(),
    }
    assert canonical_json_bytes(request) == record.request_json
    assert record.request_sha256 == sha256(record.request_json).hexdigest()
    assert record.key == (args["project_id"], args["project_created_at"], args["identity"].execution_id, args["identity"].event_seq)
    with _transaction(store) as conn:
        assert read_shadow_review_record(conn, record.key, expected_request_sha256=record.request_sha256) == record
        assert run_shadow_review(conn, **args, reply=raw) == record
        assert conn.total_changes == 0 and _counts(conn) == (1, 1)
    assert len(prompts) == 1


@pytest.mark.parametrize("branch", ["steps", "complete", "noop", "terminal_limitation"])
def test_run_shadow_review_mock_contract_on_real_sheet_never_regenerates_on_replay(store, monkeypatch, branch):
    args = _case(group="mock", branch=branch)
    with _transaction(store) as conn:
        record = run_shadow_review(conn, **args, use_mock=True)
    request, raw_data = json.loads(record.request_json), json.loads(record.untrusted_reply_utf8)["data"]
    assert request["disposition"] == branch and request["review"] == raw_data["review"]
    assert request["terminal_limitation"] == raw_data.get("terminal_limitation")
    assert bool(request["checks"]) == (branch == "steps")
    if branch == "terminal_limitation":
        assert {k: request["terminal_limitation"][k] for k in _BLOCKER.model_fields_set} == _BLOCKER.model_dump()
        assert set(raw_data) == {"review", "terminal_limitation"}
    if branch == "complete":
        assert raw_data["complete"]["from"] == ["f019"]
    monkeypatch.setattr(pipeline, "mock_shadow_decide_output", lambda *_: pytest.fail("mock invoked on replay"))
    with _transaction(store) as conn:
        assert run_shadow_review(conn, **args, use_mock=True) == record
        assert conn.total_changes == 0 and _counts(conn) == (1, 1)


@pytest.mark.parametrize("proposal", ["new_collection", "command", "network_access", "active_retry", "no_card",
                                     "invented_card", "outside_fact", "changed_description"])
def test_run_shadow_review_rejects_out_of_scope_batch_without_executable_output(store, proposal):
    content = json.loads(_CHANGED)
    proposals = content["data"]["steps"]
    outside = json.loads(_CHANGED)["data"]["steps"][0]
    if proposal in {"new_collection", "command", "network_access", "active_retry"}:
        outside[proposal] = "outside-scope-fixture"
    elif proposal == "no_card":
        del outside["check"]
    elif proposal == "invented_card":
        outside["check"].update(card_ref="not-offered", why="not-offered cites s014 and w2")
    elif proposal == "outside_fact":
        outside["from"] = ["not-frozen"]
    else:
        outside["description"] = "Not the frozen card's display text"
    proposals.append(outside)
    with _transaction(store) as conn:
        _assert_invalid(conn, run_shadow_review(conn, **_case(), reply=json.dumps(content)))
        assert conn.total_changes == 0


@pytest.mark.parametrize("malformed", ["garbage", "refused", "duplicate", "contradictory", "wrong_echo", "non_utf8", "silence"])
def test_run_shadow_review_validation_failure_retains_no_raw_reply_or_limitation(store, caplog, malformed):
    sentinel = "invalid-text-must-not-escape"
    content = _limitation_reply()
    content["data"]["review"]["statement"] = f"f017 m1: {sentinel}"
    if malformed == "wrong_echo":
        content["data"]["review"]["window"]["attempts_since"] += 1
    elif malformed == "contradictory":
        content["data"]["steps"] = json.loads(_CHANGED)["data"]["steps"]
    raw = json.dumps(content)
    if malformed == "garbage":
        raw = sentinel + raw
    elif malformed == "refused":
        raw = json.dumps({"accepted": False, "reason": sentinel})
    elif malformed == "duplicate":
        raw = raw.replace('"missing": 1', '"missing": 1, "missing": 1')
    elif malformed == "non_utf8":
        raw = "\ud800" + raw
    elif malformed == "silence":
        raw = None
    with _transaction(store) as conn:
        result = run_shadow_review(conn, **_case(branch="terminal_limitation"), reply=raw)
        _assert_invalid(conn, result)
        assert sentinel not in repr(result) and sentinel not in caplog.text
        assert sentinel not in "\n".join(conn.iterdump()) and conn.total_changes == 0


@pytest.mark.parametrize("transport", ["timed_out", "provider_failed"])
def test_run_shadow_review_failed_transport_cannot_commit_an_otherwise_valid_limitation(store, transport):
    reply = json.dumps(_limitation_reply())
    args = _case(branch="terminal_limitation")
    with _transaction(store) as conn:
        _assert_invalid(conn, run_shadow_review(conn, **args, reply=reply, **{transport: True}))
        valid = run_shadow_review(conn, **args, reply=reply)
        assert json.loads(valid.request_json)["disposition"] == "terminal_limitation"


def test_run_shadow_review_mock_without_a_warranted_disposition_has_no_repair_turn(store, monkeypatch):
    adapter = pipeline.mock_shadow_decide_output
    seen = []

    def count(prompt):
        seen.append(True)
        return adapter(prompt)

    monkeypatch.setattr(pipeline, "mock_shadow_decide_output", count)
    with _transaction(store) as conn:
        _assert_invalid(conn, run_shadow_review(conn, **_case(group="mock", branch="unwarranted"), use_mock=True))
    assert seen == [True]


def test_run_shadow_review_failure_fingerprint_binds_material_not_claim_metadata(store):
    project, authority = make_review_fixture()
    later = authority.model_copy(update={"basis": authority.basis.model_copy(update={
        "basis_seq": 30, "generation": 2, "as_of": "2026-01-02T11:00:00Z", "knowledge_revision": 2,
        "execution_id": "00000000-0000-4000-8000-000000000003",
    })})
    changed = later.model_copy(update={"binding_tip": "c" * 64})
    with _transaction(store) as conn:
        a, b, c = (run_shadow_review(conn, **_inputs(project, candidate), reply="not valid")
                   for candidate in (authority, later, changed))
        for failure in (a, b, c):
            _assert_invalid(conn, failure)
        assert a == b and c.basis_fingerprint != b.basis_fingerprint


def test_run_shadow_review_bounds_entire_reply_by_utf8_bytes_before_parse(store):
    at_limit = " " * (MAX_SHADOW_REPLY_UTF8_BYTES - len(_CHANGED.encode())) + _CHANGED
    assert len(at_limit) < MAX_SHADOW_REPLY_UTF8_BYTES == len(at_limit.encode())
    with _transaction(store) as conn:
        args = _case()
        _assert_invalid(conn, run_shadow_review(conn, **args, reply=at_limit + " "))
        record = run_shadow_review(conn, **args, reply=at_limit)
        assert record.untrusted_reply_utf8 == at_limit.encode()


@pytest.mark.parametrize("bad_pin", ["zero_limit", "snapshot", "project_instance", "contract", "prompt"])
def test_run_shadow_review_refuses_unverified_pins_before_any_mock(store, monkeypatch, bad_pin):
    args = _case(group="mock", max_steps=0 if bad_pin == "zero_limit" else 3)
    if bad_pin == "snapshot":
        args["snapshot_bytes"] += b" "
    elif bad_pin == "contract":
        args["contract_bytes"] += b" "
    elif bad_pin == "project_instance":
        args["project_created_at"] = "2026-01-01T10:00:01Z"
    elif bad_pin == "prompt":
        args = _inputs(*make_review_fixture(), group="mock", prompt=b"not the installed pinned resource")
    monkeypatch.setattr(pipeline, "mock_shadow_decide_output", lambda *_: pytest.fail("mock invoked with invalid pin"))
    if bad_pin == "zero_limit":
        assert json.loads(_pin(args).model_package().review_sheet)["cards"] == []
        monkeypatch.setattr(pipeline, "render_shadow_decide_prompt", lambda **_: pytest.fail("zero pin rendered"))
        monkeypatch.setattr(pipeline, "parse_pinned_decide_output", lambda *_a, **_kw: pytest.fail("zero pin parsed"))
    with _transaction(store) as conn:
        with pytest.raises(ValueError, match="digest|identity|step limit"):
            run_shadow_review(conn, **args, use_mock=True)
        assert _counts(conn) == (0, 0)


@pytest.mark.parametrize("tamper", ["missing_review", "missing_receipt", "reply_bytes", "request_body", "receipt_digest"])
def test_run_shadow_review_rejects_tampered_or_missing_committed_sidecar_before_mock(store, monkeypatch, tamper):
    args = _case(group="mock")
    with _transaction(store) as conn:
        record = run_shadow_review(conn, **args, use_mock=True)
    with _transaction(store) as conn:
        if tamper in {"missing_review", "missing_receipt"}:
            table = _RECORDS if tamper == "missing_review" else _RECEIPTS
            conn.execute(f"DROP TRIGGER {table}_delete_guard")
            conn.execute(f"DELETE FROM {table}")
        elif tamper == "receipt_digest":
            conn.execute(f"DROP TRIGGER {_RECEIPTS}_update_guard")
            conn.execute(f"UPDATE {_RECEIPTS} SET request_sha256 = ?", ("0" * 64,))
        else:
            column = "request_json" if tamper == "request_body" else "untrusted_reply_utf8"
            conn.execute(f"DROP TRIGGER {_RECORDS}_update_guard")
            conn.execute(f"UPDATE {_RECORDS} SET {column} = ?", (b'{}',))
    monkeypatch.setattr(pipeline, "mock_shadow_decide_output", lambda *_: pytest.fail("damaged history cannot invoke mock"))
    with _transaction(store) as conn:
        with pytest.raises(ShadowReviewHistoryError):
            run_shadow_review(conn, **args, use_mock=True)
        with pytest.raises(ShadowReviewHistoryError):
            read_shadow_review_record(conn, record.key, expected_request_sha256=record.request_sha256)
        assert conn.total_changes == 0


def test_read_shadow_review_record_never_treats_known_missing_history_as_fresh(store):
    args = _case()
    with _transaction(store) as conn:
        record = run_shadow_review(conn, **args, reply=_CHANGED)
        for table in (_RECORDS, _RECEIPTS):
            conn.execute(f"DROP TRIGGER {table}_delete_guard")
            conn.execute(f"DELETE FROM {table}")
    with _transaction(store) as conn:
        with pytest.raises(ShadowReviewHistoryError, match="missing or mismatched"):
            read_shadow_review_record(conn, record.key, expected_request_sha256=record.request_sha256)
        assert _counts(conn) == (0, 0)


def test_run_shadow_review_rejects_changed_reply_or_basis_under_same_identity(store):
    project, authority = make_review_fixture()
    args = _inputs(project, authority)
    with _transaction(store) as conn:
        committed = run_shadow_review(conn, **args, reply=_CHANGED)
    with _transaction(store) as conn:
        with pytest.raises(IdempotencyConflict, match="different reply"):
            run_shadow_review(conn, **args, reply=_CHANGED + " ")
        with pytest.raises(ShadowReviewHistoryError, match="mismatched"):
            read_shadow_review_record(conn, committed.key, expected_request_sha256="0" * 64)
        changed = authority.model_copy(update={"binding_tip": "f" * 64})
        with pytest.raises(IdempotencyConflict, match="different frozen pin"):
            run_shadow_review(conn, **_inputs(project, changed), reply=_CHANGED)
        assert conn.total_changes == 0 and run_shadow_review(conn, **args, reply=_CHANGED) == committed


def test_run_shadow_review_distinguishes_reused_project_display_ids(store):
    project, authority = make_review_fixture()
    with _transaction(store) as conn:
        first = run_shadow_review(conn, **_inputs(project, authority), reply=_CHANGED)
        earlier = "2025-12-31T10:00:00Z"
        project.project.created_at = earlier
        second_authority = authority.model_copy(update={"basis": authority.basis.model_copy(update={"project_created_at": earlier})})
        second = run_shadow_review(conn, **_inputs(project, second_authority), reply=_CHANGED)
        assert second.key == (first.key[0], earlier, *first.key[2:])
        assert _counts(conn) == (2, 2) and read_shadow_review_record(conn, first.key) == first


@pytest.mark.parametrize("fault", ["fail", "suppressed"])
def test_run_shadow_review_savepoint_removes_both_rows_on_partial_second_write(store, fault):
    args = _case()
    with _transaction(store) as conn:
        conflict = "RAISE(FAIL, 'injected failure')" if fault == "fail" else "RAISE(IGNORE)"
        when = "AFTER" if fault == "fail" else "BEFORE"
        conn.execute(f"CREATE TEMP TRIGGER fail_review {when} INSERT ON {_RECORDS} BEGIN SELECT {conflict}; END")
        with pytest.raises(sqlite3.IntegrityError if fault == "fail" else ShadowReviewHistoryError):
            run_shadow_review(conn, **args, reply=_CHANGED)
        assert _counts(conn) == (0, 0)
    with _transaction(store) as conn:
        assert run_shadow_review(conn, **args, reply=_CHANGED).untrusted_reply_utf8 == _CHANGED.encode()
        assert _counts(conn) == (1, 1)


def test_shadow_review_store_caller_transaction_rollback_and_immutable_rows(store):
    args = _case()
    with closing(sqlite3.connect(store)) as conn:
        with pytest.raises(RuntimeError, match="caller-owned transaction"):
            run_shadow_review(conn, **args, reply=_CHANGED)
        conn.execute("BEGIN IMMEDIATE")
        pending = run_shadow_review(conn, **args, reply=_CHANGED)
        with closing(sqlite3.connect(store)) as reader:
            assert _counts(reader) == (0, 0)
        conn.rollback()
    with _transaction(store) as conn:
        assert _counts(conn) == (0, 0) and run_shadow_review(conn, **args, reply=_CHANGED) == pending
        conn.execute("PRAGMA recursive_triggers = OFF")
        for table in (_RECORDS, _RECEIPTS):
            for sql in (f"UPDATE {table} SET project_id = project_id", f"DELETE FROM {table}",
                        f"INSERT OR REPLACE INTO {table} SELECT * FROM {table}"):
                with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                    conn.execute(sql)
        assert _counts(conn) == (1, 1) and read_shadow_review_record(conn, pending.key) == pending
