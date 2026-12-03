from dataclasses import replace
import hashlib
import sqlite3
from types import SimpleNamespace
from uuid import UUID

from fastapi.testclient import TestClient
from pydantic import ValidationError
import pytest

from cairn.server import automation, db
from cairn.server.app import app
from cairn.server.commands import IdempotencyConflict, canonical_json_bytes, strict_json_loads
from cairn.server.project_review import ReviewStateError, enroll_project_review, read_review_head
from cairn.server.project_review_pause_intake import (
    NoProgressRequest,
    PauseIntakeError,
    initialize_no_progress_store,
    record_no_progress_request,
)
from cairn.server.project_review_report import render_review_report
from cairn.server.routers import projects
from conftest import configure_authenticated_test_client
from test_decision_automation import _apply, _basis, _claim, _create_project

_CREATED = "2026-01-01T00:00:00Z"
_AS_OF = "2026-01-02T00:00:00Z"
_EXECUTION = UUID("12345678-abcd-4000-8000-000000000001")
_PAYLOAD = canonical_json_bytes({"review": {"statement": "f1의 승인 상태는 알려지지 않았다."}})


@pytest.fixture
def offline_client(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "offline.db")
    context = tmp_path / "context"
    context.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context))
    with db.get_conn() as conn:
        assert not conn.execute("SELECT 1 FROM sqlite_schema WHERE name LIKE 'offline_no_progress_%'").fetchall()
        conn.execute("BEGIN IMMEDIATE")
        initialize_no_progress_store(conn)
    # No lifespan: the actual Decision fixtures run in-process without services.
    client = TestClient(app, headers=configure_authenticated_test_client(monkeypatch))
    try:
        yield client
    finally:
        client.close()


def _applied_request(client, monkeypatch, created_at=_CREATED):
    with monkeypatch.context() as patch:
        patch.setattr(projects, "utcnow", lambda: created_at)
        patch.setattr(automation, "uuid", SimpleNamespace(uuid4=lambda: _EXECUTION, UUID=UUID))
        project_id = _create_project(client, title=created_at)
        claim = _claim(client, project_id)
        assert claim.status_code == 200, claim.text
    result = _apply(client, project_id, claim, {"no_op": {
        "kind": "terminal_limitation", "code": "missing_evidence", "description": "Required approval missing",
    }})
    assert result.status_code == 200, result.text
    commit = result.json()
    assert commit["outcome"] == "incomplete"
    return NoProgressRequest(
        project_id=project_id, project_created_at=created_at, execution_id=commit["execution_id"],
        applied_event_seq=commit["event_seq"], goal_id="g001", root_goal_id="g001", basis=_basis(claim),
        as_of=_AS_OF, anchor={"kind": "activation", "event_seq": 0, "at": created_at}, attempts_since=0,
        code="missing_evidence", blocker_ref="b1", resume_on="material_input_change",
        description="m1에 필요한 승인 기록이 없다.",
    )


def _rabbit_rows():
    with db.get_conn() as conn:
        return tuple(line for line in conn.iterdump() if not line.startswith('INSERT INTO "offline_no_progress_requests"'))


def _stored_rows():
    with db.get_conn() as conn:
        return [tuple(row) for row in conn.execute("SELECT * FROM offline_no_progress_requests ORDER BY project_created_at")]


def _record(referral_request, reviewed_payload_json=_PAYLOAD):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        return record_no_progress_request(conn, referral_request, reviewed_payload_json=reviewed_payload_json)


@pytest.fixture
def applied_request(offline_client, monkeypatch):
    referral_request = _applied_request(offline_client, monkeypatch)
    before = _rabbit_rows()
    yield referral_request
    assert _rabbit_rows() == before


def test_record_no_progress_request_replays_original_without_dml(applied_request):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        original = record_no_progress_request(conn, applied_request, reviewed_payload_json=_PAYLOAD)
        after_insert = conn.total_changes
        assert record_no_progress_request(conn, applied_request, reviewed_payload_json=_PAYLOAD) == original
        assert conn.total_changes == after_insert == 1
    body = strict_json_loads(original.request_json)
    assert body == applied_request.model_dump(mode="json") | {
        "reviewed_payload_sha256": hashlib.sha256(_PAYLOAD).hexdigest(),
    }
    assert canonical_json_bytes(body) == original.request_json
    assert original.request_sha256 == hashlib.sha256(original.request_json).hexdigest()
    assert _stored_rows() == [(*applied_request._key(), original.request_json, original.request_sha256, _PAYLOAD)]


@pytest.mark.parametrize("change", ["request", "reviewed-payload"])
def test_record_no_progress_request_conflicts_on_changed_bytes(applied_request, change):
    original = _record(applied_request)
    if change == "request":
        updated, payload = applied_request.model_copy(update={"description": "Different text"}), _PAYLOAD
    else:
        updated, payload = applied_request, b'{"review":{"statement":"Changed evidence"}}'
    with pytest.raises(IdempotencyConflict, match="identity already binds a different request"):
        _record(updated, payload)
    assert _record(applied_request) == original
    assert len(_stored_rows()) == 1


def test_record_no_progress_request_recovers_lost_response(applied_request):
    _record(applied_request)  # Commit, but discard the returned referral like a lost response.
    committed, = _stored_rows()
    retried = _record(applied_request)  # New connection, same original delivery.
    assert _stored_rows() == [committed]
    assert (retried.request_json, retried.request_sha256, retried.reviewed_payload_json) == committed[4:]


def test_record_no_progress_request_distinguishes_instances_with_reused_display_ids(offline_client, monkeypatch):
    first = _applied_request(offline_client, monkeypatch)
    before = _rabbit_rows()
    original = _record(first)
    assert _rabbit_rows() == before
    # Exercise a reused ID after a restore; the new project still supplies a real Apply.
    with db.get_conn() as conn:
        conn.execute("DELETE FROM projects WHERE id = ?", (first.project_id,))
        conn.execute("UPDATE counters SET value = 0 WHERE name = 'project'")
    second = _applied_request(offline_client, monkeypatch, created_at=_AS_OF)
    assert (first.project_id, first.execution_id, first.applied_event_seq, first.goal_id, first.root_goal_id) == (
        second.project_id, second.execution_id, second.applied_event_seq, second.goal_id, second.root_goal_id,
    )
    assert first.project_created_at != second.project_created_at
    before = _rabbit_rows()
    assert _record(second) != original
    assert _record(first) == original
    assert len(_stored_rows()) == 2
    assert _rabbit_rows() == before


def test_record_no_progress_request_keeps_large_review_separately_and_rolls_back_partial_write(applied_request):
    review = "증" * 2500
    payload = canonical_json_bytes({"review": {"fixture": review}})
    payload = canonical_json_bytes({"review": {"fixture": review + "x" * (8192 - len(payload))}})
    assert len(payload) == 8192
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        # FAIL leaves effects of the statement pending unless the intake unwinds them.
        conn.execute("CREATE TEMP TRIGGER fail_referral AFTER INSERT ON offline_no_progress_requests "
                     "BEGIN SELECT RAISE(FAIL, 'injected partial write failure'); END")
        with pytest.raises(sqlite3.IntegrityError, match="injected partial write failure"):
            record_no_progress_request(conn, applied_request, reviewed_payload_json=payload)
        assert not conn.execute("SELECT 1 FROM offline_no_progress_requests").fetchall()
    assert _stored_rows() == []
    with pytest.raises(ValueError, match="byte length"):
        _record(applied_request, payload.replace(b'"}}', b'x"}}'))
    original = _record(applied_request, payload)
    assert len(original.request_json) < 4096
    assert original.reviewed_payload_json == payload
    assert _record(applied_request, payload) == original


def test_record_no_progress_request_respects_caller_transaction_and_rollback(applied_request):
    with db.get_conn() as conn:
        with pytest.raises(PauseIntakeError, match="caller-owned BEGIN IMMEDIATE"):
            record_no_progress_request(conn, applied_request, reviewed_payload_json=_PAYLOAD)
        conn.execute("BEGIN IMMEDIATE")
        provisional = record_no_progress_request(conn, applied_request, reviewed_payload_json=_PAYLOAD)
        assert _stored_rows() == []
        conn.rollback()
    assert _stored_rows() == []
    assert _record(applied_request) == provisional


@pytest.mark.parametrize(("code", "condition"), [
    ("unchanged_inputs", "material_input_change"), ("missing_evidence", "material_input_change"),
    ("review_required", "operator_disposition"), ("reconciliation_required", "operator_reconciliation"),
    ("allowance_exhausted", "operator_disposition"),
])
def test_record_no_progress_request_checks_each_v5_code(applied_request, code, condition):
    original = _record(applied_request.model_copy(update={"code": code, "resume_on": condition}))
    assert (original.request.code, original.request.resume_on) == (code, condition)


@pytest.mark.parametrize(("field", "invalid"), [
    ("goal_id", " "), ("root_goal_id", "root\x00alias"),
    ("basis.snapshot_sha256", "z" * 64), ("basis.knowledge_revision", True), ("basis.event_seq", 99),
    ("anchor.kind", "progress"), ("anchor.event_seq", 99), ("anchor.at", "2026-02-30T00:00:00Z"),
    ("anchor.at", "2026-01-03T00:00:00Z"), ("attempts_since", -1), ("code", "repeat_denied"),
    ("blocker_ref", "not a token"), ("resume_on", "operator_disposition"), ("resume_on", "retry"),
    ("description", "증" * 129), ("description", "text\ncontrol"), ("applied_event_seq", True),
])
def test_record_no_progress_request_rejects_malformed_fields(applied_request, field, invalid):
    name, dot, inner = field.partition(".")
    bad = getattr(applied_request, name).model_copy(update={inner: invalid}) if dot else invalid
    with pytest.raises(ValidationError):
        _record(applied_request.model_copy(update={name: bad}))
    assert _stored_rows() == []


def test_record_no_progress_request_requires_real_apply_and_exact_frozen_basis(applied_request):
    for update in (
        {"applied_event_seq": applied_request.applied_event_seq + 1},
        {"project_created_at": _AS_OF},
        {"basis": applied_request.basis.model_copy(update={"snapshot_sha256": "a" * 64})},
    ):
        with pytest.raises(PauseIntakeError, match="no applied Decision"):
            _record(applied_request.model_copy(update=update))
    assert _stored_rows() == []


@pytest.mark.parametrize("payload", [b'{"x":1,"x":1}', b'{"x": 1}', b'{"x":"\xff"}', b'{}\x00trailing'])
def test_record_no_progress_request_requires_canonical_reviewed_payload(applied_request, payload):
    with pytest.raises(ValueError, match="exact canonical object"):
        _record(applied_request, payload)
    assert _stored_rows() == []


def test_written_no_progress_referrals_are_immutable(applied_request):
    _record(applied_request)
    original = _stored_rows()
    with db.get_conn() as conn:
        conn.execute("PRAGMA recursive_triggers = OFF")
        conn.execute("BEGIN IMMEDIATE")
        for sql in (
            "UPDATE offline_no_progress_requests SET request_sha256 = '" + "a" * 64 + "'",
            "DELETE FROM offline_no_progress_requests",
            "INSERT OR REPLACE INTO offline_no_progress_requests SELECT * FROM offline_no_progress_requests",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                conn.execute(sql)
    assert _stored_rows() == original


def test_render_review_report_only_projects_referrals_supplied_by_offline_caller(offline_client, monkeypatch):
    referral_request = _applied_request(offline_client, monkeypatch)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        enroll_project_review(conn, project_id=referral_request.project_id, enrolled_at=_CREATED,
                              coverage_started_utc=_CREATED, coverage_start_event_seq=referral_request.applied_event_seq)
        head = read_review_head(conn, project_id=referral_request.project_id)
        args = dict(project_status="active", project_created_at=_CREATED, lifecycle_blockers=[], now=_AS_OF)
        before = render_review_report(conn, head, **args)
    original = _record(referral_request)
    with db.get_conn() as conn:
        conn.set_authorizer(lambda action, table, *_: (
            sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and table == "offline_no_progress_requests"
            else sqlite3.SQLITE_OK
        ))
        assert render_review_report(conn, head, **args) == before
        report = strict_json_loads(render_review_report(conn, head, no_progress_requests=(original,), **args))
        wrong_instance = replace(original, request=referral_request.model_copy(update={"project_created_at": _AS_OF}))
        with pytest.raises(ReviewStateError, match="another report snapshot"):
            render_review_report(conn, head, no_progress_requests=(wrong_instance,), **args)
    assert report.pop("no_progress_requests") == [{
        "kind": "no_progress_requested", "execution_id": referral_request.execution_id,
        "applied_event_seq": referral_request.applied_event_seq, "goal_id": "g001", "root_goal_id": "g001",
        "code": "missing_evidence", "blocker_ref": "b1", "resume_on": "material_input_change",
        "request_sha256": original.request_sha256,
    }]
    assert canonical_json_bytes(report) == before
    assert report["state"] == "observed" and report["holds"] == []
