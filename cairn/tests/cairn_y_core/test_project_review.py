from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from threading import Barrier

import pytest

from cairn.server import db
from cairn.server.commands import canonical_json_bytes
from cairn.server.project_review import (
    ClaimBudgetTrip, CriterionAttestation, ElapsedProgressTrip, ReconciliationBasis, ReviewStateError, RootProgress,
    TripTiming, charge_fresh_claim, evaluate_progress_trip, governed_coverage_status, read_review_ledger,
    record_no_verified_progress_hold, record_review_hold, revoke_criterion, root_progress, trip_timing, verify_criterion,
)
from cairn.server.routers.projects import _stop_project
from cairn.server.services import record_planning_change


_COVERAGE = "2026-01-01T00:00:00Z"
_EVALUATED = "2026-01-01T00:30:00Z"
_DETECTED = "2026-01-01T04:30:00Z"
_LATER = "2026-01-01T04:30:01Z"
_CLAIM_DETAILS = '{"trigger":"claim_limit"}'
_ELAPSED_DETAILS = '{"trigger":"elapsed_limit"}'


@pytest.fixture
def review_db(tmp_path, monkeypatch):
    path = tmp_path / "review.db"
    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V14_SCHEMA_VERSION])
        assert db.migrate(path)
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO projects (id, title, created_at, project_epoch) VALUES (?, ?, ?, 3)",
            [("p", "Review fixture", _COVERAGE), ("other", "Other project", _COVERAGE)],
        )
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('origin', 'p', 'fixture')")
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at) "
            "VALUES ('s001', 'p', 'Read fixture', 'operator', ?)", (_COVERAGE,),
        )
        conn.execute("INSERT INTO scoped_counters VALUES ('p', 'step', 1)")
        record_planning_change(conn, "p", "step.created", "operator", {"step_id": "s001"}, created_at=_COVERAGE)
        conn.execute(
            "INSERT INTO receipts (scope_key, project_id, actor_id, submission_key, request_hash, method, path, "
            "status_code, response_body_json, response_meta_json, created_at) "
            "VALUES ('project:p', 'p', 'operator', 'fixture', ?, 'POST', '/projects/p/steps', 201, '{}', '{}', ?)",
            ("a" * 64, _COVERAGE),
        )
    return path


def _insert_head(
    conn, *, project_id="p", review_revision=0, state="observed", coverage_started_utc=_COVERAGE,
    coverage_start_event_seq=1, fresh_claims_since_coverage=12, last_evaluated_utc=_EVALUATED,
):
    conn.execute(
        "INSERT INTO project_review VALUES (?, ?, ?, ?, ?, ?, ?)",
        (project_id, review_revision, state, coverage_started_utc, coverage_start_event_seq,
         fresh_claims_since_coverage, last_evaluated_utc),
    )


def _insert_record(
    conn, *, project_id="p", review_revision=1, actor_id="system:project-review", recorded_at=_DETECTED,
    kind="hold", details_json=_CLAIM_DETAILS, submission_key_sha256=None, request_hash=None,
):
    conn.execute(
        "INSERT INTO project_review_records VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (project_id, review_revision, actor_id, recorded_at, kind, details_json, submission_key_sha256, request_hash),
    )


def _insert_hold(
    conn, *, project_id="p", reason="no_verified_progress", review_revision=1, detected_at=_DETECTED,
    project_epoch=3, event_seq=1,
):
    conn.execute(
        "INSERT INTO project_review_holds VALUES (?, ?, ?, ?, ?, ?)",
        (project_id, reason, review_revision, detected_at, project_epoch, event_seq),
    )


def _record(conn, *, project_id="p", detected_at=_DETECTED, trigger="claim_limit"):
    return record_no_verified_progress_hold(conn, project_id=project_id, detected_at=detected_at, trigger=trigger)


def _rows(conn, table, order="project_id, review_revision"):
    return [tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY {order}")]


def _authority_rows(conn):
    return {
        table: _rows(conn, table, "rowid")
        for table in ("projects", "events", "executions", "facts", "goals", "steps", "receipts", "scoped_counters")
    }


def _overlay_rows(conn):
    return tuple(_rows(conn, table) for table in ("project_review", "project_review_records", "project_review_holds"))


def _watch_dml(conn):
    seen = []

    def authorize(action, table, _column, _db, _trigger):
        if action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE):
            seen.append((action, table))
        return sqlite3.SQLITE_OK

    conn.set_authorizer(authorize)
    return seen


def test_record_no_verified_progress_hold_is_sticky_after_reopen(review_db) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)
        _insert_head(conn, project_id="other", coverage_start_event_seq=0, fresh_claims_since_coverage=0)
        authority = _authority_rows(conn)
        other, _ = _rows(conn, "project_review")

    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert _record(conn) == "recorded"
        assert conn.total_changes == 3

    expected = (
        [other, ("p", 1, "held", _COVERAGE, 1, 12, _DETECTED)],
        [("p", 1, "system:project-review", _DETECTED, "hold", _CLAIM_DETAILS, None, None)],
        [("p", "no_verified_progress", 1, _DETECTED, 3, 1)],
    )
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        writes = _watch_dml(conn)
        assert _record(conn, detected_at=_LATER, trigger="elapsed_limit") == "already_held"
        assert _record(conn) == "already_held"
        assert writes == []
        assert _overlay_rows(conn) == expected
        assert _authority_rows(conn) == authority


def test_record_no_verified_progress_hold_serializes_distinct_triggers(review_db) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)
    ready = Barrier(2)

    def contend(trigger):
        with db.get_conn() as conn:
            ready.wait(timeout=10)
            conn.execute("BEGIN IMMEDIATE")
            writes = _watch_dml(conn)
            result = _record(conn, trigger=trigger)
            conn.set_authorizer(None)
            if result == "recorded":
                # Advance the real epoch and event fencing before the waiting writer can read them.
                project = conn.execute("SELECT * FROM projects WHERE id = 'p'").fetchone()
                _stop_project(conn, project, "operator", 3, interruption_policy=None, request_hash="a" * 64)
            else:
                assert writes == []
                assert tuple(conn.execute("SELECT project_epoch, event_seq FROM projects WHERE id = 'p'").fetchone()) == (4, 2)
            return result, trigger

    with ThreadPoolExecutor(max_workers=2) as pool:
        contenders = [pool.submit(contend, trigger) for trigger in ("claim_limit", "elapsed_limit")]
        outcomes = {future.result(timeout=15) for future in contenders}
    assert sorted(result for result, _ in outcomes) == ["already_held", "recorded"]
    winner, = (trigger for result, trigger in outcomes if result == "recorded")
    with db.get_conn() as conn:
        assert _overlay_rows(conn) == (
            [("p", 1, "held", _COVERAGE, 1, 12, _DETECTED)],
            [("p", 1, "system:project-review", _DETECTED, "hold", f'{{"trigger":"{winner}"}}', None, None)],
            [("p", "no_verified_progress", 1, _DETECTED, 3, 1)],
        )


def test_record_no_verified_progress_hold_requires_caller_transaction(review_db) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)
    with db.get_conn() as conn:
        before = _overlay_rows(conn)
        assert not conn.in_transaction
        with pytest.raises(ReviewStateError, match="caller-owned BEGIN IMMEDIATE"):
            _record(conn)
        assert _overlay_rows(conn) == before
        assert not conn.in_transaction


def test_record_no_verified_progress_hold_is_provisional_until_caller_commit(review_db) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)
        before = _overlay_rows(conn)
        authority = _authority_rows(conn)
    with db.get_conn() as writer:
        # The caller must take the immediate lock; in_transaction alone cannot attest to it.
        writer.execute("BEGIN IMMEDIATE")
        assert _record(writer) == "recorded"
        assert writer.in_transaction
        assert [len(rows) for rows in _overlay_rows(writer)] == [1, 1, 1]
        with closing(sqlite3.connect(review_db)) as reader:
            assert _overlay_rows(reader) == before
            assert _authority_rows(reader) == authority
        writer.rollback()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert _overlay_rows(conn) == before
        assert _authority_rows(conn) == authority
        assert _record(conn, trigger="elapsed_limit") == "recorded"
        assert _rows(conn, "project_review_records") == [
            ("p", 1, "system:project-review", _DETECTED, "hold", _ELAPSED_DETAILS, None, None),
        ]


@pytest.mark.parametrize(("head", "call"), [
    pytest.param(None, {"project_id": "missing"}, id="no-project"),
    pytest.param(None, {"project_id": "\ud800"}, id="invalid-project-id"),
    pytest.param(None, {}, id="no-head"),
    pytest.param({}, {"trigger": "other"}, id="unknown-trigger"),
    pytest.param({}, {"detected_at": "2026-02-29T04:30:00Z"}, id="invalid-utc-calendar-date"),
    pytest.param({}, {"detected_at": "2026-01-01T04:30:00z"}, id="noncanonical-utc"),
    pytest.param({}, {"detected_at": _COVERAGE}, id="backward-clock"),
    pytest.param({"coverage_started_utc": "2025-02-29T00:00:00Z"}, {}, id="invalid-stored-coverage-time"),
    pytest.param({"last_evaluated_utc": "2026-01-01T00:00:60Z"}, {}, id="invalid-stored-evaluation-time"),
    pytest.param({"coverage_start_event_seq": 2}, {}, id="future-coverage-sequence"),
    pytest.param({"review_revision": 1}, {}, id="observed-r1-not-supported-yet"),
    pytest.param({"state": "under_review", "review_revision": 1}, {}, id="under-review-not-supported-yet"),
])
def test_record_no_verified_progress_hold_rejects_invalid_state(review_db, head, call) -> None:
    with db.get_conn() as conn:
        if head is not None:
            _insert_head(conn, **head)
        before = _overlay_rows(conn)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(ReviewStateError):
            _record(conn, **call)
        assert _overlay_rows(conn) == before
        assert conn.total_changes == 0


@pytest.mark.parametrize(("column", "value"), [("project_epoch", 1.5), ("event_seq", 2**53)])
def test_record_no_verified_progress_hold_rejects_malformed_project_fence(review_db, column, value) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)
        conn.execute(f"UPDATE projects SET {column} = ? WHERE id = 'p'", (value,))
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(ReviewStateError, match="invalid project fence"):
            _record(conn)
        assert conn.total_changes == 0


def test_record_no_verified_progress_hold_rejects_incomplete_raw_transition(review_db) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)
        assert conn.execute(
            "UPDATE project_review SET state = 'held', review_revision = 1, last_evaluated_utc = ? "
            "WHERE project_id = 'p'", (_DETECTED,),
        ).rowcount == 1
        before = _overlay_rows(conn)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(ReviewStateError, match="requires exactly one record and one hold"):
            _record(conn)
        assert _overlay_rows(conn) == before
        assert conn.total_changes == 0


def test_record_no_verified_progress_hold_rejects_existing_observed_audit(review_db) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)
        _insert_record(conn)
        before = _overlay_rows(conn)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(ReviewStateError, match="with no records or holds"):
            _record(conn)
        assert _overlay_rows(conn) == before
        assert conn.total_changes == 0


@pytest.mark.parametrize(("record", "hold", "extra_audit"), [
    pytest.param({}, None, False, id="missing-hold"),
    pytest.param({}, {}, True, id="ahead-of-head-audit"),
    pytest.param({"kind": "criterion_verified"}, {}, False, id="wrong-kind"),
    pytest.param({"actor_id": "operator"}, {}, False, id="wrong-actor"),
    pytest.param({"submission_key_sha256": "b" * 64, "request_hash": "c" * 64}, {}, False, id="unexpected-keys"),
    pytest.param({"details_json": '{ "trigger":"claim_limit"}'}, {}, False, id="noncanonical-payload"),
    pytest.param({"details_json": '{"trigger":"elapsed_limit","trigger":"claim_limit"}'}, {}, False, id="duplicate-key"),
    pytest.param({"recorded_at": _LATER}, {}, False, id="audit-time-mismatch"),
    pytest.param({}, {"reason": "context_capacity_exhausted"}, False, id="wrong-reason"),
    pytest.param({}, {"event_seq": 2}, False, id="future-hold-sequence"),
    pytest.param({}, {"project_epoch": 4}, False, id="future-hold-epoch"),
    pytest.param({}, {"event_seq": 0}, False, id="pre-coverage-hold-sequence"),
])
def test_record_no_verified_progress_hold_rejects_inconsistent_first_occurrence(review_db, record, hold, extra_audit) -> None:
    with db.get_conn() as conn:
        _insert_head(conn, state="held", review_revision=1, last_evaluated_utc=_DETECTED)
        _insert_record(conn, **record)
        if hold is not None:
            _insert_hold(conn, **hold)
        if extra_audit:
            _insert_record(conn, review_revision=2, kind="criterion_verified", details_json="{}")
        before = _overlay_rows(conn)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(ReviewStateError):
            _record(conn, detected_at=_LATER, trigger="elapsed_limit")
        assert _overlay_rows(conn) == before
        assert conn.total_changes == 0


@pytest.mark.parametrize(("failure", "error", "message"), [
    pytest.param("RAISE(ABORT, 'failed final insert')", sqlite3.IntegrityError, "failed final insert", id="abort"),
    pytest.param("RAISE(IGNORE)", ReviewStateError, "hold was not written", id="ignored"),
])
def test_record_no_verified_progress_hold_rolls_back_on_write_failure(review_db, failure, error, message) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)
        before = _overlay_rows(conn)
        authority = _authority_rows(conn)

    # Errors must escape the caller's transaction context, not be swallowed inside it.
    with pytest.raises(error, match=message), db.get_conn() as conn:
        conn.execute(
            "CREATE TEMP TRIGGER review_hold_failure BEFORE INSERT ON project_review_holds "
            f"BEGIN SELECT {failure}; END"
        )
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE projects SET title = 'uncommitted' WHERE id = 'p'")
        _record(conn)

    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert _overlay_rows(conn) == before
        assert _authority_rows(conn) == authority
        assert _record(conn) == "recorded"


@pytest.mark.parametrize(("statement", "requested", "substitute"), [
    pytest.param("UPDATE project_review SET", _DETECTED, _LATER, id="head-time"),
    pytest.param("INSERT INTO project_review_records (", _CLAIM_DETAILS, _ELAPSED_DETAILS, id="audit-trigger"),
    pytest.param("INSERT INTO project_review_holds (", _DETECTED, _LATER, id="hold-time"),
])
def test_record_no_verified_progress_hold_rejects_write_substitution(review_db, statement, requested, substitute) -> None:
    rowcounts = []

    class SubstitutingConnection(sqlite3.Connection):
        def execute(self, sql, parameters=(), /):
            if not sql.startswith(statement):
                return super().execute(sql, parameters)
            assert parameters.count(requested) == 1
            modified = tuple(substitute if value == requested else value for value in parameters)
            result = super().execute(sql, modified)
            rowcounts.append(result.rowcount)
            return result

    with db.get_conn() as conn:
        _insert_head(conn)
        before = _overlay_rows(conn)
        authority = _authority_rows(conn)
    with closing(sqlite3.connect(review_db, factory=SubstitutingConnection)) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        with pytest.raises(ReviewStateError, match="readback did not match"), conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("UPDATE projects SET title = 'uncommitted' WHERE id = 'p'")
            _record(conn)
    assert rowcounts == [1]
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert _overlay_rows(conn) == before
        assert _authority_rows(conn) == authority
        assert _record(conn) == "recorded"


def test_v14_project_review_retention_guards_and_project_root_cascade(review_db) -> None:
    with db.get_conn() as conn:
        conn.execute("PRAGMA recursive_triggers=OFF")
        assert conn.execute("PRAGMA recursive_triggers").fetchone()[0] == 0
        conn.execute("BEGIN IMMEDIATE")
        _insert_head(conn)
        _insert_head(conn, project_id="other", coverage_start_event_seq=0)
        for changed in (
            "fresh_claims_since_coverage = 13", "coverage_start_event_seq = 0", "project_id = 'other'",
            f"coverage_started_utc = '{_EVALUATED}'", f"last_evaluated_utc = '{_COVERAGE}'",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
                conn.execute(
                    "UPDATE OR REPLACE project_review SET state = 'held', review_revision = 1, "
                    f"{changed} WHERE project_id = 'p'"
                )
        assert _record(conn) == "recorded"
        assert _record(conn, project_id="other") == "recorded"
        _insert_record(conn, review_revision=2, submission_key_sha256="b" * 64, request_hash="c" * 64)
        before = _overlay_rows(conn)

        for sql, params in (
            ("UPDATE project_review SET state = 'observed', review_revision = 0 WHERE project_id = 'p'", ()),
            ("DELETE FROM project_review WHERE project_id = 'p'", ()),
            ("REPLACE INTO project_review VALUES ('p', 0, 'observed', ?, 0, 0, ?)", (_COVERAGE, _COVERAGE)),
            ("UPDATE project_review_records SET kind = 'review_started' WHERE project_id = 'p'", ()),
            ("DELETE FROM project_review_records WHERE project_id = 'p' AND review_revision = 1", ()),
            ("REPLACE INTO project_review_records VALUES ('p', 1, 'other', ?, 'hold', '{}', NULL, NULL)", (_DETECTED,)),
            ("REPLACE INTO project_review_records VALUES ('p', 3, 'system:project-review', ?, 'hold', '{}', ?, ?)",
             (_DETECTED, "b" * 64, "d" * 64)),
            ("UPDATE project_review_holds SET event_seq = 0 WHERE project_id = 'p'", ()),
            ("DELETE FROM project_review_holds WHERE project_id = 'p'", ()),
            ("REPLACE INTO project_review_holds VALUES ('p', 'no_verified_progress', 2, ?, 3, 1)", (_DETECTED,)),
            ("REPLACE INTO project_review_holds VALUES ('p', 'storage_high_water', 1, ?, 3, 1)", (_DETECTED,)),
        ):
            with pytest.raises(sqlite3.IntegrityError, match="project review"):
                conn.execute(sql, params)
        assert _overlay_rows(conn) == before

        conn.execute("DELETE FROM projects WHERE id = 'p'")
        assert _overlay_rows(conn) == tuple([row for row in rows if row[0] == "other"] for rows in before)
        assert [row[0] for row in conn.execute("SELECT id FROM projects")] == ["other"]


def test_v14_project_review_storage_checks_and_foreign_keys(review_db) -> None:
    with db.get_conn() as conn:
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            _insert_head(conn, project_id="missing")
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            _insert_record(conn, project_id="other")  # Project exists, overlay does not.
        for values in ({"state": "allowed"}, {"review_revision": 2**53}, {"fresh_claims_since_coverage": 1.5}):
            with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
                _insert_head(conn, **values)
        _insert_head(conn)
        _insert_head(conn, project_id="other", coverage_start_event_seq=0)
        for values in ({"kind": "diagnostic"}, {"review_revision": 0}, {"details_json": "[]"}, {"details_json": "{broken"}):
            with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
                _insert_record(conn, **values)
        _insert_record(conn)
        for values in ({"project_id": "other"}, {"review_revision": 2}):
            with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
                _insert_hold(conn, **values)
        for values in ({"reason": "unknown"}, {"event_seq": -1}, {"project_epoch": 2**53}):
            with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
                _insert_hold(conn, **values)


def test_v14_project_review_record_checks_full_digest_and_json_bytes(review_db) -> None:
    _assert_review_record_full_byte_checks()


def test_v15_project_review_record_checks_full_digest_and_json_bytes(ledger_db) -> None:
    _assert_review_record_full_byte_checks(kind="claim_charged")


def _assert_review_record_full_byte_checks(*, kind="hold") -> None:
    nul_digest = "a" * 31 + "\x00" + "z" * 32
    non_ascii_details = '{"note":"café 관찰"}'
    with db.get_conn() as conn:
        _insert_head(conn)
        for values in (
            {"submission_key_sha256": nul_digest, "request_hash": "c" * 64},
            {"submission_key_sha256": "b" * 64, "request_hash": nul_digest},
            {"submission_key_sha256": "b" * 64, "request_hash": "C" * 64},
            {"submission_key_sha256": "b" * 64},
            {"details_json": "{}\x00trailing"},
        ):
            with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
                _insert_record(conn, kind=kind, **values)
        _insert_record(
            conn, kind="work_disposition", details_json=non_ascii_details,
            submission_key_sha256="b" * 64, request_hash="c" * 64,
        )
        assert conn.execute("SELECT CAST(details_json AS BLOB) FROM project_review_records").fetchone()[0] == (
            non_ascii_details.encode("utf-8")
        )


@pytest.fixture
def ledger_db(review_db):
    assert db.migrate(review_db)
    return review_db


_CUTOFF = "2026-01-01T04:00:00Z"
_BEFORE_CUTOFF = "2026-01-01T03:59:59Z"
_ROOT_A = "root-a:incarnation-1"
_ROOT_B = "root-b:incarnation-1"
_RECONCILIATION = ReconciliationBasis(64, False)


def _observe(conn, **overrides):
    _insert_head(conn, **({"fresh_claims_since_coverage": 0} | overrides))


def _ledger(conn, project_id="p"):
    ledger = read_review_ledger(conn, project_id=project_id)
    assert ledger.fresh_claims_since_coverage == conn.execute(
        "SELECT count(*) FROM project_review_records WHERE project_id = ? AND kind = 'claim_charged'", (project_id,),
    ).fetchone()[0]
    return ledger


def _charge(conn, *, now=_EVALUATED, kind="decide", disposition="fresh", root=None):
    return charge_fresh_claim(
        conn, project_id="p", recorded_at=now, claim_kind=kind, receipt_disposition=disposition, root_incarnation=root,
    )


def _trip(conn, now, *, roots=(_ROOT_A,)):
    return evaluate_progress_trip(conn, _ledger(conn), unresolved_roots=roots, now=now)


def _hold(conn, basis, *, now=_DETECTED, reason="no_verified_progress"):
    return record_review_hold(conn, project_id="p", reason=reason, detected_at=now, basis=basis)


def _attestation(**overrides):
    return replace(CriterionAttestation("p", _ROOT_A, "fixture-criterion", _EVALUATED, "authenticated_event", 1, "current"), **overrides)


def _verify(conn, attestation=None, *, now=_EVALUATED, project_id="p"):
    return verify_criterion(
        conn, project_id=project_id, actor_id="operator:fixture", recorded_at=now,
        attestation=_attestation() if attestation is None else attestation,
    )


def _revoke(conn, revision, *, now=_DETECTED):
    return revoke_criterion(conn, project_id="p", actor_id="operator:fixture", recorded_at=now, verified_revision=revision)


def test_review_claim_budget_counts_only_committed_fresh_claims(ledger_db) -> None:
    with db.get_conn() as conn:
        _observe(conn)
        authority = _authority_rows(conn)
    for index in range(11):
        with db.get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            kind, root = ("decide", None) if index % 2 == 0 else ("execute", _ROOT_A)
            assert _charge(conn, kind=kind, root=root) == "charged"
            assert _ledger(conn).fresh_claims_since_coverage == index + 1
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert _verify(conn, _attestation(evidence_at=_BEFORE_CUTOFF), now=_BEFORE_CUTOFF) == "recorded"
        assert _trip(conn, _BEFORE_CUTOFF) is None
        before = _overlay_rows(conn)
        assert conn.execute("SELECT details_json FROM project_review_records WHERE review_revision = 2").fetchone()[0] == (
            '{"claim_kind":"execute","root_incarnation":"root-a:incarnation-1"}'
        )

    # A failed request never charges, and exact replay writes nothing even on a held project.
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        writes = _watch_dml(conn)
        with pytest.raises(ReviewStateError, match="invalid claim charge"):
            _charge(conn, now=_BEFORE_CUTOFF, disposition="rejected")
        assert _charge(conn, now=_BEFORE_CUTOFF, disposition="exact_replay") == "exact_replay"
        assert _overlay_rows(conn) == before
        assert writes == []

    trip = ClaimBudgetTrip(_BEFORE_CUTOFF, _BEFORE_CUTOFF, 12)
    with pytest.raises(RuntimeError, match="fixture claim rolled back"), db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert _charge(conn, now=_BEFORE_CUTOFF) == "charged"
        assert _trip(conn, _BEFORE_CUTOFF) == trip
        assert _hold(conn, trip, now=_BEFORE_CUTOFF) == "recorded"
        with closing(sqlite3.connect(ledger_db)) as reader:
            assert _overlay_rows(reader) == before
        raise RuntimeError("fixture claim rolled back")
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert _overlay_rows(conn) == before
        assert _ledger(conn).fresh_claims_since_coverage == 11
        assert _charge(conn, now=_BEFORE_CUTOFF) == "charged"
        assert _trip(conn, _BEFORE_CUTOFF) == trip
        with pytest.raises(ReviewStateError, match="denies a fresh charge"):
            _charge(conn, now=_BEFORE_CUTOFF)
        assert _hold(conn, trip, now=_BEFORE_CUTOFF) == "recorded"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        ledger = _ledger(conn)
        assert (ledger.state, ledger.review_revision, ledger.fresh_claims_since_coverage) == ("held", 14, 12)
        assert root_progress(conn, ledger, root_incarnation=_ROOT_A, now=_CUTOFF).last_verified_progress_at == _BEFORE_CUTOFF
        assert conn.execute("SELECT details_json FROM project_review_records WHERE kind = 'hold'").fetchone()[0] == (
            '{"charged_count":12,"coverage_start_event_seq":1,"coverage_started_utc":"2026-01-01T00:00:00Z",'
            '"due_at":"2026-01-01T03:59:59Z","policy":"project-review:v1","trigger":"claim_limit"}'
        )
        writes = _watch_dml(conn)
        assert _charge(conn, disposition="exact_replay") == "exact_replay"
        with pytest.raises(ReviewStateError, match="denies a fresh charge"):
            _charge(conn, now=_CUTOFF)
        assert writes == []
        assert _authority_rows(conn) == authority


def test_evaluate_progress_trip_uses_final_clock_with_elapsed_first_at_equality(ledger_db) -> None:
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _observe(conn)
        for _ in range(11):
            assert _charge(conn) == "charged"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        ledger = _ledger(conn)
        assert evaluate_progress_trip(conn, ledger, unresolved_roots=(_ROOT_A,), now=_BEFORE_CUTOFF) is None
        # Preparation ends at exactly the cutoff, before the prospective twelfth charge.
        assert _trip(conn, _CUTOFF) == ElapsedProgressTrip(_CUTOFF, _CUTOFF, _ROOT_A, _COVERAGE, "observation_age")
        assert _ledger(conn).fresh_claims_since_coverage == 11
        assert _rows(conn, "project_review_holds") == []  # No watchdog detected it while offline.
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        late = _trip(conn, _DETECTED)
        assert late == ElapsedProgressTrip(_CUTOFF, _DETECTED, _ROOT_A, _COVERAGE, "observation_age")
        assert trip_timing(late) == TripTiming(_CUTOFF, _DETECTED, None)
        assert _hold(conn, late) == "recorded"
        assert trip_timing(late).operator_visible_at is None  # Recording before commit is not visibility.
    assert trip_timing(late, operator_visible_at=_LATER) == TripTiming(_CUTOFF, _DETECTED, _LATER)
    with pytest.raises(ReviewStateError, match="visibility"):
        trip_timing(late, operator_visible_at=_CUTOFF)
    with db.get_conn() as conn:
        conn.execute("BEGIN")
        assert _ledger(conn).fresh_claims_since_coverage == 11
        assert _rows(conn, "project_review_records")[-1][5] == (
            '{"anchor_at":"2026-01-01T00:00:00Z","anchor_kind":"observation_age","coverage_start_event_seq":1,'
            '"coverage_started_utc":"2026-01-01T00:00:00Z","due_at":"2026-01-01T04:00:00Z",'
            '"policy":"project-review:v1","root_incarnation":"root-a:incarnation-1","trigger":"elapsed_limit"}'
        )


def test_root_progress_keeps_evidence_time_unknown_history_and_roots_separate(ledger_db) -> None:
    review_time = "2026-01-01T03:30:00Z"
    pre_cut = "2025-12-31T23:59:59Z"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _observe(conn)
        _observe(conn, project_id="other", coverage_start_event_seq=0)
        assert _verify(conn, now=review_time) == "recorded"
        assert _verify(conn, _attestation(
            root_incarnation="old-root", evidence_at=pre_cut, basis_kind="signed_offline", basis_ref="b" * 64,
        ), now=review_time) == "recorded"
        ledger = _ledger(conn)
        assert root_progress(conn, ledger, root_incarnation=_ROOT_A, now=_CUTOFF) == RootProgress(_EVALUATED, 12600, 14400)
        assert root_progress(conn, ledger, root_incarnation=_ROOT_B, now=_CUTOFF) == RootProgress(None, None, 14400)
        assert root_progress(conn, ledger, root_incarnation="old-root", now=_CUTOFF) == RootProgress(pre_cut, 14401, 14400)
        assert root_progress(conn, _ledger(conn, "other"), root_incarnation=_ROOT_A, now=_CUTOFF) == RootProgress(None, None, 14400)
        assert _trip(conn, _CUTOFF, roots=(_ROOT_A,)) is None
        assert _trip(conn, _CUTOFF, roots=(_ROOT_A, _ROOT_B)) == (
            ElapsedProgressTrip(_CUTOFF, _CUTOFF, _ROOT_B, _COVERAGE, "observation_age")
        )
        assert _trip(conn, _CUTOFF, roots=("old-root",)) == (
            ElapsedProgressTrip(_CUTOFF, _CUTOFF, "old-root", _COVERAGE, "observation_age")
        )
        assert _trip(conn, _DETECTED, roots=(_ROOT_A,)) == (
            ElapsedProgressTrip(_DETECTED, _DETECTED, _ROOT_A, _EVALUATED, "verified_progress")
        )
        for bad_clock in (None, _EVALUATED, "2026-01-01T04:00:60Z"):
            assert root_progress(conn, ledger, root_incarnation=_ROOT_A, now=bad_clock) == RootProgress(_EVALUATED, None, None)
            with pytest.raises(ReviewStateError, match="review clock"):
                _trip(conn, bad_clock)
        assert _ledger(conn).last_evaluated_utc == review_time


def test_governed_coverage_status_is_independent_of_overlay_presence(ledger_db) -> None:
    governed = {"p", "other"}
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert governed_coverage_status("p", governed_projects=governed, ledger=None) == "denied"
        assert governed_coverage_status("not-governed", governed_projects=governed, ledger=None) == "outside_policy"
        with pytest.raises(ReviewStateError, match="missing project review head"):
            read_review_ledger(conn, project_id="p")
        _observe(conn)
        _observe(conn, project_id="other", coverage_start_event_seq=0, coverage_started_utc="2026-01-00T00:00:00Z")
        ledger = _ledger(conn)
        assert governed_coverage_status("p", governed_projects=governed, ledger=ledger) == "covered"
        assert governed_coverage_status("other", governed_projects=governed, ledger=ledger) == "denied"
        invalid = replace(ledger, coverage_started_utc="2026-01-00T00:00:00Z")
        assert governed_coverage_status("p", governed_projects=governed, ledger=invalid) == "denied"
        with pytest.raises(ReviewStateError, match="invalid project review head"):
            read_review_ledger(conn, project_id="other")


def test_verify_and_revoke_criterion_are_idempotent_without_recrediting(ledger_db) -> None:
    text = "critère vérifié"
    first = _attestation(criterion_id=text)
    second = _attestation(criterion_id="another-criterion", evidence_at=_CUTOFF, basis_kind="signed_offline", basis_ref="b" * 64)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _observe(conn)
        authority = _authority_rows(conn)
        assert _verify(conn, first) == "recorded"
        before = _overlay_rows(conn)
        changes = conn.total_changes
        assert _verify(conn, first, now=_CUTOFF) == "already_recorded"
        other_basis = replace(second, criterion_id=text)
        assert _verify(conn, other_basis, now=_CUTOFF) == "already_satisfied"
        with pytest.raises(ReviewStateError, match="trusted evidence time changed"):
            _verify(conn, replace(first, evidence_at=_CUTOFF), now=_CUTOFF)
        assert conn.total_changes == changes
        assert _overlay_rows(conn) == before
        assert text.encode("utf-8") in before[1][0][5].encode("utf-8")
        assert _verify(conn, second, now=_DETECTED) == "recorded"
        assert root_progress(conn, _ledger(conn), root_incarnation=_ROOT_A, now=_DETECTED).last_verified_progress_at == _CUTOFF
        assert _revoke(conn, 2) == "recorded"
        assert root_progress(conn, _ledger(conn), root_incarnation=_ROOT_A, now=_DETECTED).last_verified_progress_at == _EVALUATED
        assert _revoke(conn, 2, now=_LATER) == "already_revoked"
        assert _verify(conn, second, now=_LATER) == "already_recorded"  # Revoked pair cannot restore credit.
        assert _ledger(conn).review_revision == 3
        assert _revoke(conn, 1) == "recorded"
        assert root_progress(conn, _ledger(conn), root_incarnation=_ROOT_A, now=_DETECTED) == RootProgress(None, None, 16200)
        assert _verify(conn, replace(second, basis_ref="c" * 64), now=_LATER) == "recorded"
        assert root_progress(conn, _ledger(conn), root_incarnation=_ROOT_A, now=_LATER).last_verified_progress_at == _CUTOFF
        assert _rows(conn, "project_review_records")[2][4:6] == ("criterion_revoked", '{"verified_revision":2}')
        assert _authority_rows(conn) == authority


@pytest.mark.parametrize("overrides", [
    pytest.param({"validity": "superseded"}, id="superseded"),
    pytest.param({"validity": "conflicted"}, id="conflicted"),
    pytest.param({"validity": "retracted"}, id="retracted"),
    pytest.param({"project_id": "other"}, id="wrong-instance"),
    pytest.param({"evidence_at": _CUTOFF}, id="future-evidence-time"),
    pytest.param({"basis_ref": 2}, id="future-event"),
    pytest.param({"basis_ref": True}, id="boolean-event-reference"),
    pytest.param({"root_incarnation": "root\x00tail"}, id="root-nul"),
    pytest.param({"basis_kind": "signed_offline", "basis_ref": "a" * 31 + "\x00" + "z" * 32}, id="attestation-digest-nul"),
])
def test_verify_criterion_rejects_invalid_evidence_before_any_write(ledger_db, overrides) -> None:
    with db.get_conn() as conn:
        _observe(conn)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(ReviewStateError):
            _verify(conn, _attestation(**overrides))
        assert _ledger(conn).review_revision == 0
        assert conn.total_changes == 0


def test_record_review_hold_rejects_unbound_or_forged_trip_basis(ledger_db) -> None:
    with db.get_conn() as conn:
        _observe(conn)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        before = _overlay_rows(conn)
        due = _trip(conn, _DETECTED)
        for basis in (ClaimBudgetTrip(_CUTOFF, _DETECTED, 12), replace(due, anchor_at=_EVALUATED)):
            with pytest.raises(ReviewStateError, match="first-trip basis"):
                _hold(conn, basis)
        with pytest.raises(ReviewStateError, match="typed project review hold basis"):
            _hold(conn, _RECONCILIATION)
        with pytest.raises(ReviewStateError, match="typed project review hold basis"):
            _hold(conn, _RECONCILIATION, reason="storage_high_water")
        with pytest.raises(ReviewStateError, match="invalid hold reason"):
            _hold(conn, _RECONCILIATION, reason="review_state_invalid")
        assert conn.total_changes == 0
        assert _overlay_rows(conn) == before


@pytest.mark.parametrize("first_reason", ["no_verified_progress", "reconciliation_required"])
def test_record_review_hold_uses_occurrence_not_latest_head(ledger_db, first_reason) -> None:
    second_reason = "reconciliation_required" if first_reason == "no_verified_progress" else "no_verified_progress"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _observe(conn)
        assert _verify(conn) == "recorded"
        assert _revoke(conn, 1, now=_EVALUATED) == "recorded"
        elapsed = _trip(conn, _DETECTED)
        assert elapsed == ElapsedProgressTrip(_CUTOFF, _DETECTED, _ROOT_A, _COVERAGE, "observation_age")
        first_basis = elapsed if first_reason == "no_verified_progress" else _RECONCILIATION
        assert _hold(conn, first_basis, reason=first_reason) == "recorded"
        first_record = _rows(conn, "project_review_records")[-1]
        first_occurrence, = _rows(conn, "project_review_holds")
        assert first_record[1] == first_occurrence[2] == 3
        assert _ledger(conn).state == "held"
        # Advance the current graph fence independently from the review ledger.
        record_planning_change(conn, "p", "step.created", "operator", {"step_id": "s002"}, created_at=_LATER)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        second_basis = _trip(conn, _LATER) if second_reason == "no_verified_progress" else _RECONCILIATION
        assert _hold(conn, second_basis, now=_LATER, reason=second_reason) == "recorded"
        ledger = _ledger(conn)
        assert (ledger.state, ledger.review_revision, ledger.last_evaluated_utc) == ("held", 4, _LATER)
        assert ledger.hold_reasons == {first_reason, second_reason}
        first, second = _rows(conn, "project_review_holds")
        assert first == first_occurrence and second == ("p", second_reason, 4, _LATER, 3, 2)
        assert _rows(conn, "project_review_records")[2] == first_record
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        before = _overlay_rows(conn)
        writes = _watch_dml(conn)
        # Evaluations still work after a hold but do not rewrite it; a different trigger and
        # an earlier detection timestamp both identify the same immutable occurrence.
        assert _trip(conn, "2026-01-02T00:00:00Z") is not None
        assert _hold(conn, ClaimBudgetTrip(_LATER, _LATER, 12), now=_LATER) == "already_held"
        assert _hold(conn, elapsed, now=_DETECTED) == "already_held"
        assert _hold(conn, _RECONCILIATION, now=_LATER, reason="reconciliation_required") == "already_held"
        with pytest.raises(ReviewStateError, match="observed coverage"):
            _verify(conn, now=_LATER)
        with pytest.raises(ReviewStateError, match="observed coverage"):
            _revoke(conn, 1, now=_LATER)
        with pytest.raises(ReviewStateError, match="denies a fresh charge"):
            _charge(conn, now=_LATER)
        assert writes == []
        assert _overlay_rows(conn) == before


@pytest.mark.parametrize("other_reason", ["no_verified_progress", "reconciliation_required"])
def test_record_review_hold_serializes_same_and_distinct_reasons(ledger_db, other_reason) -> None:
    with db.get_conn() as conn:
        _observe(conn)
    ready = Barrier(2)

    def contend(reason):
        with db.get_conn() as conn:
            ready.wait(timeout=10)
            conn.execute("BEGIN IMMEDIATE")
            basis = _trip(conn, _DETECTED) if reason == "no_verified_progress" else _RECONCILIATION
            outcome = _hold(conn, basis, reason=reason)
            assert conn.total_changes == (3 if outcome == "recorded" else 0)
            return outcome

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = [pool.submit(contend, reason) for reason in ("no_verified_progress", other_reason)]
        results = sorted(future.result(timeout=15) for future in outcomes)
    with db.get_conn() as conn:
        conn.execute("BEGIN")
        ledger = _ledger(conn)
        assert ledger.state == "held"
        assert ledger.hold_reasons == {"no_verified_progress", other_reason}
        assert ledger.review_revision == len(ledger.hold_reasons)
    assert results == (["already_held", "recorded"] if other_reason == "no_verified_progress" else ["recorded", "recorded"])


def test_record_review_hold_later_elapsed_and_budget_replays_race_without_writes(ledger_db) -> None:
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _observe(conn)
        for _ in range(12):
            assert _charge(conn) == "charged"
        budget = _trip(conn, _EVALUATED)
        assert budget == ClaimBudgetTrip(_EVALUATED, _EVALUATED, 12)
        assert _hold(conn, budget, now=_EVALUATED) == "recorded"
        before = _overlay_rows(conn)
    ready = Barrier(2)

    def contend(basis):
        with db.get_conn() as conn:
            ready.wait(timeout=10)
            conn.execute("BEGIN IMMEDIATE")
            writes = _watch_dml(conn)
            assert _hold(conn, basis, now=basis.detected_at) == "already_held"
            assert writes == []
            assert _overlay_rows(conn) == before

    # The root's observation cutoff becomes due after the claim-budget hold is already durable.
    elapsed = ElapsedProgressTrip(_CUTOFF, _DETECTED, _ROOT_A, _COVERAGE, "observation_age")
    with ThreadPoolExecutor(max_workers=2) as pool:
        contenders = [pool.submit(contend, trip) for trip in (budget, elapsed)]
        for future in contenders:
            future.result(timeout=15)


@pytest.mark.parametrize("damage", [
    "missing-r1", "revision-gap", "record-ahead", "counter-without-charge", "counter-mismatch",
    "record-time-mismatch", "invalid-revocation", "noncanonical-claim", "duplicate-key-claim",
    "claim-key", "malformed-actor", "untyped-hold", "wrong-elapsed-anchor", "ceiling",
])
def test_v15_review_writers_reject_nonprefix_rows(ledger_db, damage) -> None:
    charge = {"kind": "claim_charged", "details_json": '{"claim_kind":"decide","root_incarnation":null}'}
    with db.get_conn() as conn:
        head = {"review_revision": 1, "last_evaluated_utc": _DETECTED}
        if damage == "revision-gap":
            _observe(conn, **(head | {"review_revision": 2}))
            _insert_record(conn, **charge, review_revision=2)
        elif damage in ("untyped-hold", "wrong-elapsed-anchor"):
            _observe(conn, **head, state="held")
            details = {} if damage == "untyped-hold" else {
                "anchor_at": _EVALUATED, "anchor_kind": "observation_age", "coverage_start_event_seq": 1,
                "coverage_started_utc": _COVERAGE, "due_at": _DETECTED, "policy": "project-review:v1",
                "root_incarnation": _ROOT_A, "trigger": "elapsed_limit",
            }
            _insert_record(conn, details_json=canonical_json_bytes(details).decode())
            _insert_hold(conn)
        elif damage == "invalid-revocation":
            _observe(conn, **head)
            _insert_record(conn, actor_id="operator", kind="criterion_revoked", details_json='{"verified_revision":1}')
        elif damage in ("record-ahead", "counter-without-charge", "missing-r1", "ceiling"):
            extra = {
                "record-ahead": {"review_revision": 0},
                "counter-without-charge": {"review_revision": 0, "fresh_claims_since_coverage": 1},
                "missing-r1": {},
                "ceiling": {"review_revision": 2**53 - 1},
            }[damage]
            _observe(conn, **(head | extra))
            if damage == "record-ahead":
                _insert_record(conn, **charge)
        else:
            extra = {
                "counter-mismatch": {},
                "record-time-mismatch": {"recorded_at": _CUTOFF},
                "noncanonical-claim": {"details_json": '{ "claim_kind":"decide","root_incarnation":null}'},
                "duplicate-key-claim": {"details_json": '{"claim_kind":"execute","claim_kind":"decide","root_incarnation":null}'},
                "claim-key": {"submission_key_sha256": "b" * 64, "request_hash": "c" * 64},
                "malformed-actor": {"actor_id": "system:project-review\x00tail"},
            }[damage]
            _observe(conn, **head, fresh_claims_since_coverage=0 if damage == "counter-mismatch" else 1)
            _insert_record(conn, **(charge | extra))
        before = _overlay_rows(conn)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(ReviewStateError):
            _hold(conn, _RECONCILIATION, reason="reconciliation_required")
        with pytest.raises(ReviewStateError):
            _charge(conn, now=_DETECTED)
        assert conn.total_changes == 0
        assert _overlay_rows(conn) == before


def test_v15_claim_requires_reconstructible_coverage_after_upgrade(review_db) -> None:
    with db.get_conn() as conn:
        _insert_head(conn)  # V14 fixture has a count but no charge audit.
        before = _overlay_rows(conn)
    assert db.migrate(review_db)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(ReviewStateError, match="head does not match its ledger prefix"):
            _charge(conn)
        assert _overlay_rows(conn) == before
        assert conn.total_changes == 0


def test_v15_project_review_update_guard_permits_only_audited_monotone_shapes(ledger_db) -> None:
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _observe(conn)
        _observe(conn, project_id="other", coverage_start_event_seq=0)
        _insert_record(conn, kind="claim_charged", details_json='{"claim_kind":"decide","root_incarnation":null}')
        base = {"state": "observed", "review_revision": 1, "fresh_claims_since_coverage": 1, "last_evaluated_utc": _DETECTED}
        for change in (
            {"review_revision": 0}, {"review_revision": 2}, {"fresh_claims_since_coverage": 0},
            {"fresh_claims_since_coverage": 2}, {"coverage_start_event_seq": 0}, {"project_id": "other"},
            {"coverage_started_utc": _EVALUATED}, {"last_evaluated_utc": _COVERAGE}, {"last_evaluated_utc": _LATER},
            {"state": "held"}, {"state": "closed"}, {"state": "under_review"},
        ):
            values = base | change
            with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
                conn.execute(
                    "UPDATE OR REPLACE project_review SET " + ",".join(f"{key} = ?" for key in values) + " WHERE project_id = 'p'",
                    tuple(values.values()),
                )
        conn.execute(
            "UPDATE project_review SET review_revision = 1, fresh_claims_since_coverage = 1, last_evaluated_utc = ? WHERE project_id = 'p'",
            (_DETECTED,),
        )
        assert _ledger(conn).fresh_claims_since_coverage == 1
        assert _hold(conn, _RECONCILIATION, reason="reconciliation_required") == "recorded"
        _insert_record(conn, kind="criterion_verified", actor_id="operator", review_revision=3, details_json="{}")
        for state in ("observed", "held", "under_review", "closed"):
            with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
                conn.execute("UPDATE project_review SET state = ?, review_revision = 3 WHERE project_id = 'p'", (state,))


def test_v15_project_review_head_guard_denies_revision_exhaustion(ledger_db) -> None:
    with db.get_conn() as conn:
        _observe(conn, review_revision=2**53 - 1)
        with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
            conn.execute("UPDATE project_review SET review_revision = review_revision + 1 WHERE project_id = 'p'")
        assert _rows(conn, "project_review")[0][1] == 2**53 - 1


def test_v15_project_review_retains_audit_and_holds_until_root_delete(ledger_db) -> None:
    with db.get_conn() as conn:
        conn.execute("PRAGMA recursive_triggers=OFF")
        conn.execute("BEGIN IMMEDIATE")
        _observe(conn)
        _observe(conn, project_id="other", coverage_start_event_seq=0)
        assert _hold(conn, _RECONCILIATION, reason="reconciliation_required") == "recorded"
        assert _hold(conn, _trip(conn, _LATER), now=_LATER) == "recorded"
        before = _overlay_rows(conn)
        for sql in (
            "DELETE FROM project_review WHERE project_id = 'p'",
            "DELETE FROM project_review_records WHERE project_id = 'p'",
            "DELETE FROM project_review_holds WHERE project_id = 'p'",
            "UPDATE project_review_records SET details_json = '{}' WHERE project_id = 'p'",
            "UPDATE project_review_holds SET event_seq = 0 WHERE project_id = 'p'",
            "REPLACE INTO project_review SELECT * FROM project_review WHERE project_id = 'p'",
            "REPLACE INTO project_review_records SELECT * FROM project_review_records WHERE project_id = 'p'",
            "REPLACE INTO project_review_holds SELECT * FROM project_review_holds WHERE project_id = 'p'",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="project review"):
                conn.execute(sql)
        with pytest.raises(sqlite3.IntegrityError, match="legacy hold cannot be appended"):
            _insert_record(conn, project_id="other")
        with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
            _record(conn, project_id="other")  # V14's trigger-only latch may not create a new occurrence on V15.
        assert _overlay_rows(conn) == before
        conn.execute("DELETE FROM projects WHERE id = 'p'")
        assert _overlay_rows(conn) == tuple([row for row in rows if row[0] == "other"] for rows in before)


def test_v15_review_events_roll_back_if_head_update_not_written(ledger_db) -> None:
    with db.get_conn() as conn:
        _observe(conn)
        before = _overlay_rows(conn)
    with pytest.raises(ReviewStateError, match="head transition was not written"), db.get_conn() as conn:
        conn.execute("CREATE TEMP TRIGGER ignore_review_head BEFORE UPDATE ON project_review BEGIN SELECT RAISE(IGNORE); END")
        conn.execute("BEGIN IMMEDIATE")
        _hold(conn, _RECONCILIATION, reason="reconciliation_required")
    with db.get_conn() as conn:
        assert _overlay_rows(conn) == before
