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
