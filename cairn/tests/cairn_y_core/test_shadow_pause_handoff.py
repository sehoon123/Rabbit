"""Join P15a review and P12 intake only on an offline copy of real fixture history."""

from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from hashlib import sha256
from importlib.resources import files
import re
import sqlite3
from types import SimpleNamespace
from uuid import UUID

from fastapi.testclient import TestClient
import pytest

from cairn.decision_review import (
    ReviewAnchor, ReviewBlocker, ReviewClaimBasis, ReviewConclusion, ReviewCriterion, ReviewDispositions,
    ReviewResourcePin, ShadowDecisionSnapshot, load_shadow_decision_snapshot,
)
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.dispatcher.shadow_decide import SHADOW_POLICY, recent_echo
from cairn.dispatcher.shadow_review_pipeline import ShadowReviewValidationFailure, run_shadow_review
from cairn.server import automation, db
from cairn.server.app import app
from cairn.server.commands import IdempotencyConflict, canonical_json_bytes, strict_json_loads
from cairn.server.decision_review_snapshot import (
    ReviewClaimAuthority, ReviewFocusAuthority, project_frozen_decision_review,
)
from cairn.server.models import ProjectDetail
from cairn.server.project_review import enroll_project_review, read_review_head
from cairn.server.project_review_admission import project_review_blocks_fresh_work
from cairn.server.project_review_pause_intake import (
    NoProgressBasis, NoProgressReferral, NoProgressRequest, PauseIntakeError,
    initialize_no_progress_store, record_no_progress_request,
)
from cairn.server.project_review_report import render_review_report
from cairn.server.routers import projects
from cairn.server.services import utcnow
from cairn.server.shadow_review_store import (
    ShadowReviewHistoryError, ShadowReviewRecord, initialize_shadow_review_store, read_shadow_review_record,
)
from conftest import configure_authenticated_test_client
from test_decision_automation import _apply, _basis, _claim, _claim_execute, _create_project, _identity_headers, _release_execute
from test_decision_review_sheet import CONTRACT_BYTES
from test_project_review_admission import _step

_CREATED = "2026-01-01T00:00:00Z"
_REUSED = "2026-01-01T00:00:01Z"
_DECISION_ID = UUID("12345678-abcd-4000-8000-000000000001")
_LIMITATIONS = (
    ("unchanged_inputs", "material_input_change"),
    ("missing_evidence", "material_input_change"),
    ("review_required", "operator_disposition"),
    ("reconciliation_required", "operator_reconciliation"),
    ("allowance_exhausted", "operator_disposition"),
)
_DESCRIPTION = "m1 " + "증" * 127  # Exactly 384 UTF-8 bytes; retain as untrusted text, not report prose.
_OFFLINE_TABLES = ("offline_shadow_review_receipts", "offline_shadow_review_records", "offline_no_progress_requests")


@dataclass(frozen=True)
class _AppliedFixture:
    claim_basis: ReviewClaimBasis
    apply_basis: NoProgressBasis
    applied_event_seq: int
    claim_bytes: bytes
    shadow_bytes: bytes
    shadow_identity: DecisionIdentity
    reply: str


@contextmanager
def _handoff_savepoint(conn: sqlite3.Connection):
    if not conn.in_transaction:
        raise PauseIntakeError("shadow pause handoff requires a caller-owned BEGIN IMMEDIATE")
    conn.execute("SAVEPOINT shadow_pause_handoff")
    try:
        yield
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK TO shadow_pause_handoff")
            conn.execute("RELEASE shadow_pause_handoff")
        raise
    else:
        conn.execute("RELEASE shadow_pause_handoff")


def _handoff_shadow_pause(
    conn: sqlite3.Connection, fixture: _AppliedFixture, *, reply: str,
) -> ShadowReviewRecord | ShadowReviewValidationFailure | tuple[ShadowReviewRecord, NoProgressReferral]:
    # Legacy Apply cannot carry the v5 member. Verify both commitments without rewriting either.
    shadow = load_shadow_decision_snapshot(fixture.shadow_bytes)
    basis = shadow.decision_review.basis
    claim_graph = canonical_json_bytes(shadow.model_dump(mode="json", by_alias=True, exclude={"decision_review"}))
    if (basis != fixture.claim_basis or claim_graph != fixture.claim_bytes
        or fixture.apply_basis != NoProgressBasis(
            snapshot_sha256=sha256(claim_graph).hexdigest(), knowledge_revision=basis.knowledge_revision,
            planning_revision=basis.planning_revision, event_seq=basis.basis_seq,
        )):
        raise PauseIntakeError("shadow review does not derive from the retained Apply claim")

    identity = (basis.project_id, basis.project_created_at, basis.execution_id)
    with _handoff_savepoint(conn):
        had_review = conn.execute(
            "SELECT 1 FROM offline_shadow_review_receipts WHERE (project_id, project_created_at, execution_id, "
            "basis_event_seq) = (?, ?, ?, ?)", (*identity, basis.basis_seq),
        ).fetchone() is not None
        had_referral = conn.execute(
            "SELECT 1 FROM offline_no_progress_requests WHERE (project_id, project_created_at, execution_id, "
            "applied_event_seq) = (?, ?, ?, ?)", (*identity, fixture.applied_event_seq),
        ).fetchone() is not None
        if had_referral and not had_review:
            raise ShadowReviewHistoryError("committed referral has no shadow review")
        record = run_shadow_review(
            conn, snapshot_bytes=fixture.shadow_bytes, identity=fixture.shadow_identity, project_id=basis.project_id,
            project_created_at=basis.project_created_at, contract_bytes=CONTRACT_BYTES, reply=reply,
        )
        if isinstance(record, ShadowReviewValidationFailure):
            return record
        checked = strict_json_loads(record.request_json)
        if checked["disposition"] != "terminal_limitation":
            if had_referral:
                raise ShadowReviewHistoryError("committed referral has no terminal limitation")
            return record
        if had_review and not had_referral:
            raise ShadowReviewHistoryError("committed terminal review has no referral")

        review = checked["review"]
        window = review["window"]
        request = NoProgressRequest(
            project_id=basis.project_id, project_created_at=basis.project_created_at, execution_id=basis.execution_id,
            applied_event_seq=fixture.applied_event_seq, basis=fixture.apply_basis,
            goal_id=review["goal_id"], root_goal_id=window["root_goal_id"], as_of=window["as_of"],
            anchor={"kind": window["anchor_kind"], "event_seq": window["anchor_seq"], "at": window["anchor_at"]},
            attempts_since=window["attempts_since"], **checked["terminal_limitation"],
        )
        # The full canonical review and raw reply stay in P15a; only the bounded commitment crosses P12.
        payload = canonical_json_bytes({
            "shadow_review_request_sha256": record.request_sha256,
            "shadow_snapshot_sha256": checked["basis"]["snapshot_sha256"],
        })
        return record, record_no_progress_request(conn, request, reviewed_payload_json=payload)


@pytest.fixture
def fixture_client(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "fixture.db")
    monkeypatch.delenv("CAIRN_RETAINED_STORAGE_POLICY", raising=False)
    context = tmp_path / "context"
    context.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context))
    # No lifespan or service; only the fixture uses the actual in-process handlers.
    with closing(TestClient(app, headers=configure_authenticated_test_client(monkeypatch))) as client:
        yield client


def _prepare_applied_fixture(client, monkeypatch, code, condition, *, created_at=_CREATED):
    with monkeypatch.context() as patch:
        patch.setattr(projects, "utcnow", lambda: created_at)
        project_id = _create_project(client, title=f"Signed checklist fixture {created_at}")
    child = client.post(f"/projects/{project_id}/goals", json={
        "description": "Check approval field", "parent_goal_id": "g001", "creator": "operator",
    })
    other = client.post(f"/projects/{project_id}/goals", json={
        "description": "Review a separate checklist", "creator": "operator",
    })
    assert child.status_code == other.status_code == 201, (child.text, other.text)
    focus_id, other_id = child.json()["id"], other.json()["id"]
    other_step = _step(client, project_id, goal_id=other_id, description="Existing separate review")

    prior = _step(client, project_id, goal_id=focus_id, description="Read retained checklist")
    execute = _claim_execute(client, project_id, prior, "fixture-prior-claim")
    finished = client.post(
        f"/projects/{project_id}/steps/{prior}/conclude", headers=_identity_headers(execute, key="fixture-prior-finish"),
        json={
            "worker": "executor", "description": "Approval field absent in the retained checklist",
            "test_result": "inconclusive",
            "test": {"key": "fixture-approval", "question": "Is approval READY?", "condition_fact_ids": []},
        },
    )
    assert finished.status_code == 200, finished.text
    attempt = ReviewConclusion(
        step_id=prior, fact_id=finished.json()["fact"]["id"], execution_id=execute.headers["X-Rabbit-Execution-Id"],
        event_seq=int(finished.headers["X-Rabbit-Event-Seq"]), strategy_class="read_field",
        takeaway_ref="approval-missing", takeaway="The retained checklist has no approval field.",
    )
    if code == "reconciliation_required":
        pending = _step(client, project_id, goal_id=focus_id, description="Unconfirmed prior review cleanup")
        lease = _claim_execute(client, project_id, pending, "fixture-quarantine-claim")
        released = _release_execute(client, project_id, pending, lease, "fixture-quarantine-release")
        assert released.status_code == 200, released.text

    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        cut = conn.execute("SELECT event_seq FROM projects WHERE id = ?", (project_id,)).fetchone()[0]
        now = utcnow()
        enroll_project_review(conn, project_id=project_id, enrolled_at=now,
                              coverage_started_utc=now, coverage_start_event_seq=cut)
    with monkeypatch.context() as patch:
        patch.setattr(automation, "uuid", SimpleNamespace(uuid4=lambda: _DECISION_ID, UUID=UUID))
        claim = _claim(client, project_id)
    assert claim.status_code == 200, claim.text
    identity = DecisionIdentity.from_headers(claim.headers)
    apply_basis = NoProgressBasis.model_validate(_basis(claim))
    limitation = {"no_op": {"kind": "terminal_limitation", "code": code, "description": "Fixture lacks approved evidence"}}
    applied = _apply(client, project_id, claim, limitation)
    assert applied.status_code == 200 and applied.headers["X-Rabbit-Receipt-Replayed"] == "false", applied.text
    commit = applied.json()
    assert (commit["execution_id"], commit["outcome"], commit["planning_revision"]) == (
        identity.execution_id, "incomplete", identity.planning_revision,
    )
    assert not commit["created_steps"] and not commit["created_goals"]
    with db.get_conn() as conn:
        claim_bytes, as_of = conn.execute(
            "SELECT CAST(x.input_snapshot_json AS BLOB), e.created_at FROM executions x JOIN events e "
            "ON e.project_id = x.project_id AND e.execution_id = x.execution_id AND e.event_seq = x.input_event_seq "
            "WHERE x.project_id = ? AND x.execution_id = ? AND x.status = 'succeeded' AND e.type = 'decision.claimed'",
            (project_id, identity.execution_id),
        ).fetchone()
        terminal = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'decision.incomplete'", (project_id, identity.execution_id),
        ).fetchone()
    assert terminal["event_seq"] == commit["event_seq"] > identity.event_seq
    event = strict_json_loads(terminal["payload_json"])
    assert event["result_kind"] == "terminal_limitation" and event["input_basis"] == apply_basis.model_dump()
    assert sha256(claim_bytes).hexdigest() == apply_basis.snapshot_sha256
    graph = ProjectDetail.model_validate_json(claim_bytes, strict=True)
    basis = ReviewClaimBasis(
        project_id=project_id, project_created_at=created_at, execution_id=identity.execution_id,
        project_epoch=identity.project_epoch, generation=identity.generation, knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision, basis_seq=identity.event_seq, as_of=as_of,
    )
    authority = ReviewClaimAuthority(
        basis=basis, binding_tip="a" * 64, eligible_foci=(ReviewFocusAuthority(
            goal_id=focus_id, anchor=ReviewAnchor(kind="activation", event_seq=0, at=created_at),
            unverified_criteria=(ReviewCriterion(criterion_ref="m1", criterion_id="checklist-approval"),),
            completion_witness_fact_ids=(), candidates=(),
            blockers=(ReviewBlocker(code=code, blocker_ref="b1", resume_on=condition),),
            history_complete=True, inventory_complete=True, unknown_since=0,
        ),), conclusions=(attempt,), admissible_step_ids=(other_step,),
        remaining_allowance=0 if code == "allowance_exhausted" else None,
        dispositions=ReviewDispositions(released=int(code == "reconciliation_required"), expired=0, cancelled=0,
                                        retired=0, abandoned=0, feedback=0, incremental=0),
    )
    resources = ReviewResourcePin.from_resources(
        prompt_group="default", max_steps=3, contract=CONTRACT_BYTES,
        prompt=files("cairn.dispatcher.prompts").joinpath("default", "decide.v5.md").read_bytes(),
    )
    review = project_frozen_decision_review(graph, authority, resources)
    shadow_bytes = ShadowDecisionSnapshot(**dict(graph), decision_review=review).canonical_bytes()
    shadow_identity = replace(identity, snapshot_sha256=sha256(shadow_bytes).hexdigest())
    pin = derive_decision_context_pin(shadow_bytes, shadow_identity, project_id=project_id,
                                      project_created_at=created_at, policy=SHADOW_POLICY)
    sheet = strict_json_loads(pin.model_package().review_sheet)
    raw = canonical_json_bytes({"accepted": True, "data": {
        "review": {key: sheet[key] for key in ("goal_id", "window", "missing", "gap_ref")} | {
            "recent": [recent_echo(row) for row in sheet["recent"]],
            "statement": f"{attempt.fact_id} leaves m1 unverified.",
        },
        "terminal_limitation": sheet["blockers"][0] | {"description": _DESCRIPTION},
    }})
    return _AppliedFixture(basis, apply_basis, commit["event_seq"], claim_bytes, shadow_bytes, shadow_identity, raw.decode())


@contextmanager
def _connection(path):
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        yield conn


@pytest.fixture
def applied_copy(fixture_client, monkeypatch, tmp_path, request):
    fixture = _prepare_applied_fixture(fixture_client, monkeypatch, *getattr(request, "param", _LIMITATIONS[1]))
    private = tmp_path / "private"
    private.mkdir(mode=0o700)
    path = private / "handoff.db"
    with db.get_conn() as source, _connection(path) as conn:
        source.backup(conn)
        conn.execute("BEGIN IMMEDIATE")
        initialize_shadow_review_store(conn)
        initialize_no_progress_store(conn)
    return path, fixture


def _sidecar_rows(conn):
    return tuple(tuple(tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY project_created_at"))
                 for table in _OFFLINE_TABLES)


@contextmanager
def _handoff_transaction(path, fixture):
    project_id = fixture.claim_basis.project_id
    offline_inserts = tuple(f'INSERT INTO "{table}" ' for table in _OFFLINE_TABLES)

    def authority_state(conn):
        return (project_review_blocks_fresh_work(conn, project_id),
                tuple(line for line in conn.iterdump() if not line.startswith(offline_inserts)))

    with _connection(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        before = authority_state(conn)
        assert before[0] is False  # A below-cutoff governed control, not deny-by-default.
        try:
            yield conn
        finally:
            if not conn.in_transaction:  # The caller-rollback test ends the write transaction.
                conn.execute("BEGIN")
            assert authority_state(conn) == before
    with _connection(path) as reader:
        reader.execute("BEGIN")
        assert authority_state(reader) == before


@pytest.mark.parametrize("applied_copy", _LIMITATIONS, indirect=True, ids=[code for code, _ in _LIMITATIONS])
def test_shadow_pause_handoff_binds_real_apply_and_all_limitation_codes(applied_copy):
    path, fixture = applied_copy
    with _handoff_transaction(path, fixture) as conn:
        record, referral = _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
        assert conn.total_changes == 3
        with _connection(path) as reader:
            assert _sidecar_rows(reader) == ((), (), ())
    checked = strict_json_loads(record.request_json)
    payload = canonical_json_bytes({"shadow_review_request_sha256": sha256(record.request_json).hexdigest(),
                                    "shadow_snapshot_sha256": fixture.shadow_identity.snapshot_sha256})
    assert checked["basis"]["snapshot_sha256"] == fixture.shadow_identity.snapshot_sha256 != fixture.apply_basis.snapshot_sha256
    assert referral.reviewed_payload_json == payload
    assert referral.request_json == canonical_json_bytes({
        "kind": "no_progress_requested", "project_id": fixture.claim_basis.project_id, "project_created_at": _CREATED,
        "execution_id": str(_DECISION_ID), "applied_event_seq": fixture.applied_event_seq, "goal_id": "g002", "root_goal_id": "g001",
        "basis": fixture.apply_basis.model_dump(), "as_of": fixture.claim_basis.as_of,
        "anchor": {"kind": "activation", "event_seq": 0, "at": _CREATED}, "attempts_since": 1,
        **strict_json_loads(fixture.reply)["data"]["terminal_limitation"], "reviewed_payload_sha256": sha256(payload).hexdigest(),
    })
    assert referral.request.description == _DESCRIPTION and len(referral.request.description.encode()) == 384
    assert referral.request_sha256 == sha256(referral.request_json).hexdigest()
    with _connection(path) as reader:
        assert _sidecar_rows(reader) == (
            ((*record.key, record.request_sha256),), ((*record.key, record.request_json, fixture.reply.encode()),),
            ((*record.key[:3], fixture.applied_event_seq, referral.request_json, referral.request_sha256, payload),),
        )


@pytest.mark.parametrize("applied_copy", _LIMITATIONS, indirect=True, ids=[code for code, _ in _LIMITATIONS])
def test_shadow_pause_handoff_rejects_each_mismatched_resume_condition(applied_copy):
    path, fixture = applied_copy
    reply = strict_json_loads(fixture.reply)
    limitation = reply["data"]["terminal_limitation"]
    wrong_conditions = {condition for _, condition in _LIMITATIONS} - {limitation["resume_on"]}
    with _handoff_transaction(path, fixture) as conn:
        for wrong in wrong_conditions:
            limitation["resume_on"] = wrong
            result = _handoff_shadow_pause(conn, fixture, reply=canonical_json_bytes(reply).decode())
            assert isinstance(result, ShadowReviewValidationFailure) and result.code == "invalid_review"
        assert _sidecar_rows(conn) == ((), (), ()) and conn.total_changes == 0


@pytest.mark.parametrize("invalid", ["malformed", "wrong_root", "oversize_description"])
def test_shadow_pause_handoff_keeps_invalid_review_a_bounded_system_diagnostic(applied_copy, caplog, invalid):
    path, fixture = applied_copy
    reply = strict_json_loads(fixture.reply)
    sentinel = "untrusted-invalid-text"
    reply["data"]["review"]["statement"] += sentinel
    if invalid == "wrong_root":
        reply["data"]["review"]["window"]["root_goal_id"] = "g003"
    elif invalid == "oversize_description":
        reply["data"]["terminal_limitation"]["description"] += "x"
    raw = canonical_json_bytes(reply).decode() + (sentinel if invalid == "malformed" else "")
    with _handoff_transaction(path, fixture) as conn:
        result = _handoff_shadow_pause(conn, fixture, reply=raw)
        assert type(result) is ShadowReviewValidationFailure and result.code == "invalid_review"
        assert re.fullmatch(r"[0-9a-f]{64}", result.basis_fingerprint)
        assert sentinel not in repr(result) + caplog.text
        assert _sidecar_rows(conn) == ((), (), ()) and conn.total_changes == 0


def test_shadow_pause_handoff_refuses_a_synthetic_apply_sequence_and_rolls_back_review(applied_copy):
    path, fixture = applied_copy
    synthetic = replace(fixture, applied_event_seq=fixture.applied_event_seq + 1)
    with _handoff_transaction(path, fixture) as conn:
        with pytest.raises(PauseIntakeError, match="no applied Decision"):
            _handoff_shadow_pause(conn, synthetic, reply=fixture.reply)
        assert _sidecar_rows(conn) == ((), (), ())
        assert conn.total_changes == 2  # Provisional P15a rows were rolled back; there is still no fake event.
    with _connection(path) as reader:
        assert _sidecar_rows(reader) == ((), (), ())


@pytest.mark.parametrize("changed", ["claim_graph", "generation"])
def test_shadow_pause_handoff_refuses_a_v5_view_not_derived_from_the_retained_claim(applied_copy, changed):
    path, fixture = applied_copy
    shadow = load_shadow_decision_snapshot(fixture.shadow_bytes)
    if changed == "claim_graph":
        shadow.project.title = "Not retained in the real claim"
    else:
        review = shadow.decision_review
        shadow.decision_review = review.model_copy(update={"basis": review.basis.model_copy(update={"generation": 2})})
    changed_bytes = shadow.canonical_bytes()
    with _handoff_transaction(path, fixture) as conn:
        unrelated = replace(fixture, shadow_bytes=changed_bytes, shadow_identity=replace(
            fixture.shadow_identity, snapshot_sha256=sha256(changed_bytes).hexdigest(),
            generation=shadow.decision_review.basis.generation,
        ))
        with pytest.raises(PauseIntakeError, match="does not derive from the retained Apply claim"):
            _handoff_shadow_pause(conn, unrelated, reply=fixture.reply)
        assert _sidecar_rows(conn) == ((), (), ()) and conn.total_changes == 0


def test_shadow_pause_handoff_rolls_back_review_and_partial_referral_write(applied_copy):
    path, fixture = applied_copy
    with _handoff_transaction(path, fixture) as conn:
        conn.execute("CREATE TEMP TRIGGER fail_referral AFTER INSERT ON offline_no_progress_requests "
                     "BEGIN SELECT RAISE(FAIL, 'injected partial referral write'); END")
        with pytest.raises(sqlite3.IntegrityError, match="injected partial referral write"):
            _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
        assert _sidecar_rows(conn) == ((), (), ())  # Catch and commit caller transaction: neither side leaks.
    with _connection(path) as reader:
        assert _sidecar_rows(reader) == ((), (), ())
    with _handoff_transaction(path, fixture) as conn:
        _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
        assert tuple(map(len, _sidecar_rows(conn))) == (1, 1, 1)


def test_shadow_pause_handoff_leaves_commit_and_rollback_to_the_caller(applied_copy):
    path, fixture = applied_copy
    with _connection(path) as conn, pytest.raises(PauseIntakeError, match="caller-owned BEGIN IMMEDIATE"):
        _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
    with _handoff_transaction(path, fixture) as conn:
        provisional = _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
        assert tuple(map(len, _sidecar_rows(conn))) == (1, 1, 1) and conn.in_transaction
        conn.rollback()
    with _handoff_transaction(path, fixture) as conn:
        assert _sidecar_rows(conn) == ((), (), ())
        assert _handoff_shadow_pause(conn, fixture, reply=fixture.reply) == provisional


def test_shadow_pause_handoff_recovers_response_loss_and_conflicts_on_changed_request(applied_copy):
    path, fixture = applied_copy
    with _handoff_transaction(path, fixture) as conn:
        _handoff_shadow_pause(conn, fixture, reply=fixture.reply)  # Commit; discard the result.
    with _handoff_transaction(path, fixture) as conn:
        committed = _sidecar_rows(conn)
        record, referral = _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
        assert read_shadow_review_record(conn, record.key, expected_request_sha256=record.request_sha256) == record
        assert tuple(map(len, committed)) == (1, 1, 1)
        retained, = committed[2]
        assert retained[4:] == (referral.request_json, referral.request_sha256, referral.reviewed_payload_json)
        changed = strict_json_loads(fixture.reply)
        changed["data"]["terminal_limitation"]["description"] = "m1 needs a different record."
        with pytest.raises(IdempotencyConflict, match="different reply"):
            _handoff_shadow_pause(conn, fixture, reply=canonical_json_bytes(changed).decode())
        assert conn.total_changes == 0 and _sidecar_rows(conn) == committed
        assert _handoff_shadow_pause(conn, fixture, reply=fixture.reply) == (record, referral)


@pytest.mark.parametrize("missing", ["review", "referral"])
def test_shadow_pause_handoff_never_backfills_one_missing_committed_side(applied_copy, missing):
    path, fixture = applied_copy
    with _handoff_transaction(path, fixture) as conn:
        _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
    with _connection(path) as conn:
        # Deliberately damage only the offline copy, outside the handoff transaction.
        for table in (reversed(_OFFLINE_TABLES[:2]) if missing == "review" else _OFFLINE_TABLES[2:]):
            conn.execute(f"DROP TRIGGER {table}_delete_guard")
            conn.execute(f"DELETE FROM {table}")
        damaged = _sidecar_rows(conn)
    with _handoff_transaction(path, fixture) as conn:
        with pytest.raises(ShadowReviewHistoryError, match=f"has no {'shadow review' if missing == 'review' else 'referral'}"):
            _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
        assert conn.total_changes == 0 and _sidecar_rows(conn) == damaged


def test_shadow_pause_handoff_keeps_referrals_for_reused_display_ids_independent(applied_copy, fixture_client, monkeypatch):
    path, first = applied_copy
    with _handoff_transaction(path, first) as conn:
        original = _handoff_shadow_pause(conn, first, reply=first.reply)
    with _connection(path) as conn:
        conn.execute("DELETE FROM projects WHERE id = ?", (first.claim_basis.project_id,))
        conn.execute("UPDATE counters SET value = 0 WHERE name = 'project'")
    with monkeypatch.context() as patch:
        patch.setattr(db, "_db_path", path)
        second = _prepare_applied_fixture(fixture_client, patch, *_LIMITATIONS[1], created_at=_REUSED)
    assert (first.claim_basis.project_id, first.claim_basis.execution_id, first.claim_basis.basis_seq, first.applied_event_seq) == (
        second.claim_basis.project_id, second.claim_basis.execution_id, second.claim_basis.basis_seq, second.applied_event_seq,
    )
    with _handoff_transaction(path, second) as conn:
        another = _handoff_shadow_pause(conn, second, reply=second.reply)
        assert _handoff_shadow_pause(conn, first, reply=first.reply) == original != another
        assert tuple(map(len, _sidecar_rows(conn))) == (2, 2, 2)
        assert another[1].request.project_created_at == _REUSED and original[1].request.project_created_at == _CREATED


def test_shadow_pause_handoff_is_visible_only_through_offline_report_projection(applied_copy):
    path, fixture = applied_copy
    args = dict(project_status="active", project_created_at=_CREATED, lifecycle_blockers=[], now=fixture.claim_basis.as_of)
    with _handoff_transaction(path, fixture) as conn:
        head = read_review_head(conn, project_id=fixture.claim_basis.project_id)
        before = render_review_report(conn, head, **args)
        _, referral = _handoff_shadow_pause(conn, fixture, reply=fixture.reply)
    with _connection(path) as reader:
        reader.execute("BEGIN")
        reader.set_authorizer(lambda action, table, *_: (
            sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and table in _OFFLINE_TABLES else sqlite3.SQLITE_OK
        ))
        assert render_review_report(reader, head, **args) == before
        report = strict_json_loads(render_review_report(reader, head, no_progress_requests=(referral,), **args))
    assert report.pop("no_progress_requests") == [{
        "kind": "no_progress_requested", "execution_id": str(_DECISION_ID), "applied_event_seq": fixture.applied_event_seq,
        "goal_id": "g002", "root_goal_id": "g001", "code": "missing_evidence", "blocker_ref": "b1",
        "resume_on": "material_input_change", "request_sha256": referral.request_sha256,
    }]
    assert canonical_json_bytes(report) == before and report["state"] == "observed" and report["holds"] == []
    assert [(root["root_incarnation"], root["status"]) for root in report["root_progress"]["items"]] == [
        ("g001", "active"), ("g003", "active"),
    ]
