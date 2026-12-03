"""Committed SQLite and HTTP observations at the claim/watchdog boundary."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from queue import Queue
import sqlite3
from threading import Event

from fastapi.testclient import TestClient
import pytest

from cairn.server import db
from cairn.server.project_review_admission import sweep_project_review
from cairn.server.routers import project_review as review_router
from test_execution_reconciliation import _operator_client
from test_project_review_admission import (
    _BEFORE, _DUE, _LATE, _START, _authority, _claim, _enroll, _enrolled, _hold_basis,
    _ledger, _project, _refused, _release, _step, client, clock,
)
from test_project_review_writes import _assert_exact_receipt_replay

_AFTER = "2026-01-01T04:00:01Z"
_VISIBLE = "2026-01-03T04:00:17Z"


@contextmanager
def _pause_writer_at(monkeypatch, sql_prefix):
    """Observe real SQLite statements; never replace a lock, query, clock check or commit."""
    reached, resume = Event(), Event()
    waiting_writers = Queue()
    connect = sqlite3.connect

    def trace(statement):
        if statement.startswith(sql_prefix) and not reached.is_set():
            reached.set()
            resume.wait()
        elif reached.is_set() and statement == "BEGIN IMMEDIATE":
            waiting_writers.put(statement)

    def traced_connection(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(trace)
        return conn

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", traced_connection)
        try:
            yield reached, waiting_writers
        finally:
            resume.set()


def _released_decide_claims(client, project_id, count):
    executions = set()
    for i in range(count):
        claim = _claim(client, project_id, f"prefix-{i}")
        assert claim.status_code == 200 and claim.headers["X-Rabbit-Receipt-Replayed"] == "false", claim.text
        executions.add(claim.headers["X-Rabbit-Execution-Id"])
        released = _release(client, project_id, claim, f"release-{i}")
        assert released.status_code == 200, released.text
    assert len(executions) == _ledger(project_id).fresh_claims_since_coverage == count


def _assert_one_elapsed_hold(project_id, previous, detected_at):
    head = _ledger(project_id)
    assert (head.state, head.review_revision, head.fresh_claims_since_coverage) == (
        "held", previous.review_revision + 1, previous.fresh_claims_since_coverage,
    )
    assert head.hold_reasons == {"no_verified_progress"}
    assert _hold_basis(project_id) == (detected_at, previous.event_seq, {
        "policy": "project-review:v1", "trigger": "elapsed_limit", "root_incarnation": "g001",
        "anchor_kind": "observation_age", "anchor_at": _START, "due_at": _DUE,
        "coverage_started_utc": _START, "coverage_start_event_seq": previous.coverage_start_event_seq,
    })


@pytest.mark.parametrize("grant_instant", [_DUE, _AFTER], ids=["equality", "past-cutoff"])
def test_decision_claim_crosses_cutoff_with_watchdog_waiting_for_writer(client, clock, monkeypatch, grant_instant):
    project_id = _enrolled(client)
    _released_decide_claims(client, project_id, 11)
    head, before = _ledger(project_id), _authority(project_id)
    assert clock.now == _BEFORE

    at_response_start = []

    async def observe_response(scope, receive, send):
        async def forward(message):
            if message["type"] == "http.response.start":
                # Independent committed read *before* sending headers, not after ASGI teardown.
                at_response_start.append((message["status"], _ledger(project_id)))
            await send(message)

        await client.app(scope, receive, forward)

    with closing(TestClient(observe_response, headers=client.headers)) as caller, ThreadPoolExecutor(max_workers=2) as pool:
        # The real Decide freeze has finished and its execution and event are staged.
        with _pause_writer_at(monkeypatch, "INSERT INTO receipts ") as (staged, waiting):
            request = pool.submit(_claim, caller, project_id, "twelfth")
            assert staged.wait(10)
            with db.get_conn() as other:
                other.execute("PRAGMA busy_timeout=0")
                with pytest.raises(sqlite3.OperationalError) as busy:
                    other.execute("BEGIN EXCLUSIVE")
                assert busy.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
            assert _authority(project_id) == before and _ledger(project_id) == head
            clock.now = grant_instant
            watchdog = pool.submit(sweep_project_review)
            assert waiting.get(timeout=10) == "BEGIN IMMEDIATE"
            assert not watchdog.done() and not request.done()
        _refused(request.result(timeout=10))
        page = watchdog.result(timeout=10)
    assert (page.inspected, page.recorded) == (1, 0)  # Admission, not the waiting sweep, recorded it.
    _assert_one_elapsed_hold(project_id, head, grant_instant)
    assert at_response_start == [(409, _ledger(project_id))]
    assert _authority(project_id) == before  # No provisional grant, snapshot, event, receipt or generation survived.


def test_concurrent_last_claim_commits_charge_and_hold_without_spending_failed_attempts(client, clock, monkeypatch):
    project_id = _enrolled(client)
    first, second = _step(client, project_id), _step(client, project_id)
    _released_decide_claims(client, project_id, 11)
    before, head = _authority(project_id), _ledger(project_id)
    rejected = _claim(client, project_id, "wrong-epoch", step_id=first, epoch=1)
    assert rejected.status_code == 409 and rejected.json()["detail"]["code"] == "PROJECT_EPOCH_CONFLICT"
    assert _authority(project_id) == before and _ledger(project_id) == head

    # Fail the very last hold write, after staging the real execution, receipt and twelfth charge.
    with db.get_conn() as conn:
        conn.execute("CREATE TRIGGER lose_hold BEFORE INSERT ON project_review_holds BEGIN SELECT RAISE(IGNORE); END")
    _refused(_claim(client, project_id, "last-slot", step_id=first), "storage_unavailable")
    assert _authority(project_id) == before and _ledger(project_id) == head
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER lose_hold")

    with ThreadPoolExecutor(max_workers=2) as pool:
        with _pause_writer_at(monkeypatch, "INSERT INTO project_review_holds ") as (writing_hold, waiting):
            winner = pool.submit(_claim, client, project_id, "last-slot", step_id=first)
            assert writing_hold.wait(10)
            contender = pool.submit(_claim, client, project_id, "other-slot", step_id=second)
            assert waiting.get(timeout=10) == "BEGIN IMMEDIATE"
            assert not winner.done() and not contender.done()
            assert _authority(project_id) == before and _ledger(project_id) == head
        claim = winner.result(timeout=10)
        _refused(contender.result(timeout=10))
    assert claim.status_code == 200 and claim.headers["X-Rabbit-Receipt-Replayed"] == "false", claim.text
    current = _ledger(project_id)
    assert (current.state, current.review_revision, current.fresh_claims_since_coverage) == ("held", 13, 12)
    assert _hold_basis(project_id) == (_BEFORE, int(claim.headers["X-Rabbit-Event-Seq"]), {
        "policy": "project-review:v1", "trigger": "claim_limit", "charged_count": 12, "due_at": _BEFORE,
        "coverage_started_utc": _START, "coverage_start_event_seq": head.coverage_start_event_seq,
    })  # Claim-budget review, not a four-hour root stagnation finding.
    after = _authority(project_id)
    assert len(after["executions"]) == 12 and len(after["receipts"]) == len(before["receipts"]) + 1
    _assert_exact_receipt_replay(claim, _claim(client, project_id, "last-slot", step_id=first, receipt_only=True))
    _refused(_claim(client, project_id, "thirteenth", step_id=second))
    assert _authority(project_id) == after and _ledger(project_id) == current


def test_watchdog_first_hold_serializes_due_claim_and_inflight_release(client, clock, monkeypatch):
    project_id = _enrolled(client)
    running, ready = _step(client, project_id), _step(client, project_id)
    _released_decide_claims(client, project_id, 10)
    claim = _claim(client, project_id, "eleventh", step_id=running)
    assert claim.status_code == 200, claim.text
    head = _ledger(project_id)
    assert head.fresh_claims_since_coverage == 11
    clock.now = _DUE

    with ThreadPoolExecutor(max_workers=3) as pool:
        with _pause_writer_at(monkeypatch, "INSERT INTO project_review_holds ") as (writing_hold, waiting):
            watchdog = pool.submit(sweep_project_review)
            assert writing_hold.wait(10)
            clock.now = _AFTER  # The later request cannot replace the watcher's first-trip time.
            request = pool.submit(_claim, client, project_id, "twelfth", step_id=ready)
            release = pool.submit(_release, client, project_id, claim, "inflight-release", step_id=running)
            for _ in range(2):
                assert waiting.get(timeout=10) == "BEGIN IMMEDIATE"
            assert not request.done() and not release.done() and _ledger(project_id) == head
        assert watchdog.result(timeout=10).recorded == 1
        released = release.result(timeout=10)
        _refused(request.result(timeout=10))
    _assert_one_elapsed_hold(project_id, head, _DUE)
    assert released.status_code == 200 and int(released.headers["X-Rabbit-Event-Seq"]) == head.event_seq + 1
    _assert_exact_receipt_replay(released, _release(client, project_id, claim, "inflight-release", step_id=running))
    with db.get_conn() as conn:
        execution = conn.execute("SELECT status, reason, cleanup_confirmed FROM executions WHERE execution_id = ?",
                                 (claim.headers["X-Rabbit-Execution-Id"],)).fetchone()
        assert tuple(execution) == ("cancelled", "dispatcher_release", 0)
        assert conn.execute("SELECT count(*) FROM executions WHERE project_id = ?", (project_id,)).fetchone()[0] == 11


def test_watchdog_page_lag_and_downtime_separate_due_detected_and_visible_times(client, clock, monkeypatch):
    ids = sorted(_project(client, f"offline-{i}") for i in range(66))
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for pid in ids:
            _enroll(conn, pid)
    clock.now = _DUE
    first = sweep_project_review()
    assert (first.inspected, first.recorded, first.next_after) == (64, 64, ids[63])
    quiet, arriving = ids[64:]
    # No sweep or request while offline: the quiet project cannot report a detection at hour four.
    clock.now = _LATE
    assert _ledger(quiet).state == _ledger(arriving).state == "observed"
    before = _authority(arriving)
    _refused(_claim(client, arriving, "no-watchdog"))
    assert _authority(arriving) == before and _ledger(arriving).state == "held"
    assert _ledger(quiet).state == "observed"
    # A restarted sweeper starts at the beginning, not at a magically persisted cursor.
    restart = sweep_project_review()
    tail = sweep_project_review(restart.next_after)
    assert (restart.inspected, restart.recorded, restart.next_after) == (64, 0, first.next_after)
    assert (tail.inspected, tail.recorded, tail.next_after) == (2, 1, "")

    monkeypatch.setattr(review_router, "utcnow", clock)
    clock.now = _VISIBLE
    with closing(_operator_client()) as operator:
        for pid, detected in ((ids[0], _DUE), (quiet, _LATE), (arriving, _LATE)):
            response = operator.get(f"/projects/{pid}/review/v1")
            assert response.status_code == 200, response.text
            report = response.json()
            hold, = report["holds"]
            assert (report["state"], report["review_revision"], report["fresh_claims_since_coverage"]) == ("held", 1, 0)
            assert (hold["due_at"], hold["detected_at"], hold["operator_visible_at"]) == (_DUE, detected, _VISIBLE)
            assert report["observed_at"] == _VISIBLE
            assert hold["basis"]["trigger"] == "elapsed_limit" and hold["basis"]["anchor_kind"] == "observation_age"
            assert hold["basis"]["anchor_at"] == _START and hold["basis"]["due_at"] == _DUE
            assert _authority(pid)["executions"] == []
