from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest

from cairn.server import db
from cairn.server.project_review import ReviewStateError, record_no_verified_progress_hold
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
                _insert_record(conn, **values)
        _insert_record(
            conn, kind="work_disposition", details_json=non_ascii_details,
            submission_key_sha256="b" * 64, request_hash="c" * 64,
        )
        assert conn.execute("SELECT CAST(details_json AS BLOB) FROM project_review_records").fetchone()[0] == (
            non_ascii_details.encode("utf-8")
        )
