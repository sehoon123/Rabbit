"""Deterministic interleavings of the in-process server with inert dispatcher processes."""
from collections.abc import Callable
from contextlib import closing, contextmanager
import json
import time

import pytest
import requests

from cairn.dispatcher.runtime.process import ProcessResult, ProcessStartRejected
from cairn.dispatcher.runtime.project_review import PROJECT_REVIEW_REQUIRED
from cairn.dispatcher.tasks.decide import run_decision_receipt_recovery
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task
from cairn.server import automation, db, evidence, project_review_admission
from cairn.server.project_review import ElapsedProgressTrip, record_review_hold
from conftest import FakeContainerManager, rewind_v16_test_project_review_membership
from test_dispatcher_project_review import _dispatcher, _events, _hold, _review_status, advance_review_retry_clock
from test_execution_reconciliation import _operator_client
from test_project_review_admission import (
    _BEFORE, _DUE, _START, _authority, _claim, _enrolled, _hold_basis, _ledger, _project, _refused, _step, _stop,
    client as server, clock,
)
from test_project_review_capacity import _capacity_denial, _enable_evidence, _saved_capacity


@pytest.fixture(autouse=True)
def no_external_transport(monkeypatch):
    def unexpected_send(*_args, **_kwargs):
        pytest.fail("only the in-process ASGI transport may send requests")

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", unexpected_send)


def _poll(loop):
    summary, = loop.client.list_projects()
    loop._project_review.observe_summaries([summary])
    return summary


def _responses(transport, suffix):
    return [response for response in transport.requests if response.url.endswith(suffix)]


def _lose_replies(monkeypatch, transport, suffix):
    deliver = transport.send

    def send(request, **kwargs):
        response = deliver(request, **kwargs)
        if request.url.endswith(suffix):
            raise requests.ConnectionError("inert transport: server reply lost")
        return response

    monkeypatch.setattr(transport, "send", send)


class InertProcess:
    """Run the production pre-start callback, never an OS command. Cancellation is not proof of exit."""

    def __init__(self, *, before_start: Callable[[], None] | None = None,
                 while_running: Callable[[], ProcessResult] | None = None):
        self.before_start = before_start
        self.while_running = while_running
        self.at_boundary = self.launches = self.kill_requests = 0
        self.cancellations: list[str] = []

    def start(self, admission):
        self.at_boundary += 1
        if self.before_start is not None:
            self.before_start()
        if not admission():
            raise ProcessStartRejected("inert launch refused")
        self.launches += 1

    def communicate(self, timeout):
        if self.while_running is None:
            pytest.fail("unexpected inert launch")
        return self.while_running()

    def cancel(self, reason):
        self.cancellations.append(reason)

    def kill(self):
        self.kill_requests += 1  # Record the request, not an acknowledgment of cleanup.


class InertProcessBackend(FakeContainerManager):
    def __init__(self, process):
        super().__init__()
        self.process = process

    def container_name(self, project_id):
        return project_id

    def build_exec_process(self, *_args, **_kwargs):
        return self.process


def test_restart_after_unpersisted_refusal_preserves_denial_not_a_durable_hold(
    tmp_path, server, clock, advance_review_retry_clock,
):
    pid = _enrolled(server)
    step_ids = [_step(server, pid) for _ in range(2)]
    before, head = _authority(pid), _ledger(pid)
    clock.now = None
    for session, sid in enumerate(step_ids):
        loop, transport = _dispatcher(tmp_path, server)
        summary = _poll(loop)
        assert not summary.project_review_held and not _review_status(loop)
        project = loop.client.get_project_without_evidence(pid)
        steps = {step.id: step for step in project.steps}
        if session:
            # The original deadline survived; no immediate retry even with a fresh in-memory interlock.
            assert not loop._dispatch_execute(project, "inert graph", steps[step_ids[0]], fresh_claim_allowed=True)
            assert not _responses(transport, "/claim")
        assert not loop._dispatch_execute(project, "inert graph", steps[sid], fresh_claim_allowed=True)
        denial, = _responses(transport, "/claim")
        _refused(denial, "clock_unavailable")
        saved = loop.step_recovery.load(pid, sid)
        assert (saved["status"], saved["reason"], saved["retry_after"]) == (
            "claim_pending", PROJECT_REVIEW_REQUIRED, time.time() + 2,
        )
        assert saved.get("execution_id") is None
        stale = _poll(loop)
        assert not stale.project_review_held
        for _ in range(2):
            assert not loop._try_dispatch_project(stale)
            loop._contain_project_reviews([stale])
        status, = _review_status(loop)
        assert status["hold_persisted"] is False and status["stop_attempted_epoch"] is None
        assert not _responses(transport, "/status") and not loop.executor.queued
        assert len(_responses(transport, "/claim")) == 1
        assert _authority(pid) == before and _ledger(pid) == head and head.state == "observed"
        if session:
            for attempts, delay in enumerate((4, 8, 16, 32, 60, 60), 2):
                advance_review_retry_clock(saved["retry_after"] - time.time())
                assert not loop._dispatch_execute(project, "inert graph", steps[sid], fresh_claim_allowed=True)
                claims = _responses(transport, "/claim")
                assert len(claims) == attempts
                _refused(claims[-1], "clock_unavailable")
                assert claims[-1].request.headers["Idempotency-Key"] == denial.request.headers["Idempotency-Key"]
                saved = loop.step_recovery.load(pid, sid)
                assert saved["claim_attempts"] == attempts and saved["retry_after"] == time.time() + delay
                status, = _review_status(loop)
                assert (status["refusal_attempts"], status["retry_after_seconds"]) == (attempts, delay)
            assert _authority(pid) == before and not _responses(transport, "/status") and not loop.executor.queued
            advance_review_retry_clock(saved["retry_after"] - time.time())
            clock.now = _BEFORE
            sends = len(transport.requests)
            assert not loop._dispatch_execute(project, None, steps[sid], fresh_claim_allowed=False)
            assert len(transport.requests) == sends  # A definitively refused claim is not a receipt probe.
            assert loop._dispatch_execute(project, "inert graph", steps[sid], fresh_claim_allowed=True)
            grant = _responses(transport, "/claim")[-1]
            assert grant.status_code == 200 and grant.headers["X-Rabbit-Receipt-Replayed"] == "false"
            assert grant.request.headers["Idempotency-Key"] == denial.request.headers["Idempotency-Key"]
            assert _ledger(pid).fresh_claims_since_coverage == _events(pid).count("execution.claimed") == 1
            assert len(loop.executor.queued) == 1 and not _review_status(loop) and not _responses(transport, "/status")
        loop.client.close()


@pytest.mark.parametrize("marker", ["absent", "malformed"])
def test_dispatcher_poll_does_not_stop_migrated_held_head_without_verified_membership(tmp_path, server, clock, marker):
    pid = _project(server)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        rewind_v16_test_project_review_membership(conn)
        root, = conn.execute("SELECT id FROM goals WHERE project_id = ?", (pid,)).fetchone()
        event_seq, = conn.execute("SELECT event_seq FROM projects WHERE id = ?", (pid,)).fetchone()
        conn.execute("INSERT INTO project_review VALUES (?, 0, 'observed', ?, ?, 0, ?)", (pid, _START, event_seq, _START))
        assert record_review_hold(
            conn, project_id=pid, reason="no_verified_progress", detected_at=_DUE,
            basis=ElapsedProgressTrip(_DUE, _DUE, root, _START, "observation_age"),
        ) == "recorded"
    assert db.migrate(tmp_path / "review.db")
    with db.get_conn() as conn:
        assert not conn.execute("SELECT * FROM project_review_membership").fetchall()
        if marker == "malformed":
            conn.execute("INSERT INTO project_review_membership VALUES (?, '2026-02-30T00:00:00Z')", (pid,))
    head = _ledger(pid)
    assert head.state == "held"
    clock.now = _DUE
    loop, transport = _dispatcher(tmp_path, server)
    summary = _poll(loop)
    assert (summary.status, summary.project_epoch, summary.project_review_held) == ("active", 0, False)
    loop._contain_project_reviews([summary])
    loop._dispatch_available([summary])
    loop._contain_project_reviews([_poll(loop)])
    assert not _responses(transport, "/status") and "project.stopped" not in _events(pid)
    claim, = _responses(transport, "/decisions/claim")
    if marker == "absent":
        assert claim.status_code == 200 and len(loop.executor.queued) == 1 and not _review_status(loop)
    else:
        _refused(claim, "coverage_unavailable")
        assert not loop.executor.queued and _review_status(loop)[0]["hold_persisted"] is False
    assert _ledger(pid).review_revision == head.review_revision
    assert _ledger(pid).fresh_claims_since_coverage == head.fresh_claims_since_coverage
    loop.client.close()


@pytest.mark.parametrize("durable_hold", [False, True], ids=["unenrolled", "durable-hold"])
def test_delayed_decision_capacity_report_retires_only_after_exact_terminal_proof(
    tmp_path, server, clock, advance_review_retry_clock, monkeypatch, durable_hold,
):
    pid = _enrolled(server) if durable_hold else _project(server)
    with db.get_conn() as conn:
        conn.execute("UPDATE goals SET description = ? WHERE project_id = ?", ("x" * 32_768, pid))
    loop, transport = _dispatcher(tmp_path, server)
    summary = _poll(loop)
    assert not loop._try_dispatch_project(summary) and not loop.executor.queued
    original = loop.decision_recovery.load(pid)
    identity = loop.decision_recovery.identity(original)
    report = original["context_capacity_report"]
    deliver = transport.send

    def miss_report_reply(request, **kwargs):
        if request.url.endswith("/capacity-report"):
            if durable_hold:
                _capacity_denial(deliver(request, **kwargs))  # The commit survives its lost reply.
            raise requests.ConnectionError("inert transport: no capacity report reply")
        return deliver(request, **kwargs)

    monkeypatch.setattr(transport, "send", miss_report_reply)
    assert loop._try_dispatch_decision_receipt(summary)
    assert loop.executor.run_next() == "release_pending"
    pending = loop.decision_recovery.load(pid)
    assert pending["context_capacity_report"] == report and pending["retry_after"] > time.time()
    assert not _responses(transport, "/release")
    saved_hold = _saved_capacity(pid)
    assert (saved_hold is not None) is durable_hold
    loop.client.close()

    real_utcnow = automation.utcnow
    monkeypatch.setattr(automation, "utcnow", lambda: identity.lease_expires_at)
    advance_review_retry_clock(pending["retry_after"] - time.time())
    late, transport = _dispatcher(tmp_path, server)
    assert late._try_dispatch_decision_receipt(_poll(late))
    assert late.executor.run_next() == "needs_attention"
    refused, = _responses(transport, "/capacity-report")
    assert _capacity_denial(refused, persisted=False)["reason"] == "capacity_basis_unverified"
    assert json.loads(refused.request.body) == report
    rejected = late.decision_recovery.load(pid)
    assert rejected["context_capacity_report"] == report and rejected["status"] == "needs_attention"
    assert not _responses(transport, "/release") and "decision.expired" not in _events(pid)
    late.client.close()

    recovered, transport = _dispatcher(tmp_path, server)
    summary = _poll(recovered)
    assert summary.project_review_held is durable_hold
    deliver = transport.send

    def wrong_fence(request, **kwargs):
        result = deliver(request, **kwargs)
        if request.url.endswith("/state"):
            assert result.status_code == 200 and result.json()["status"] == "expired"
            result._content = json.dumps(result.json() | {"generation": identity.generation + 1}).encode()
        return result

    with monkeypatch.context() as patch:
        patch.setattr(transport, "send", wrong_fence)
        assert recovered._try_dispatch_decision_receipt(summary)
        (task, *_), = recovered.executor.queued
        assert task is run_decision_receipt_recovery
        assert recovered.executor.run_next() == "needs_attention"
        recovered._reap_futures()
    unproven = recovered.decision_recovery.load(pid)
    assert unproven["status"] == "needs_attention" and unproven["context_capacity_report"] == report
    assert unproven["authority_attempts"] == 1 and unproven["retry_after"] > time.time()
    assert not recovered._try_dispatch_decision_receipt(summary)
    assert not recovered._try_dispatch_project(summary) and not recovered.executor.queued

    advance_review_retry_clock(unproven["retry_after"] - time.time())
    transport.requests.clear()
    assert recovered._try_dispatch_decision_receipt(summary)
    assert recovered.executor.run_next() == "continue"
    recovered._reap_futures()
    proven, = transport.requests
    assert proven.request.method == "GET" and proven.url.endswith(f"/decisions/{identity.execution_id}/state")
    assert proven.json()["status"] == "expired" and proven.json()["current"] is False
    retired = recovered.decision_recovery.load(pid)
    assert (retired["status"], retired["reason"]) == ("done", "authority_terminal:expired")
    assert retired["context_capacity_report"] == report and retired["snapshot_json"] == original["snapshot_json"]
    assert retired["release_attempts"] == 0 and retired["cleanup_confirmed"] is False
    assert _events(pid).count("decision.expired") == 1
    assert _saved_capacity(pid) == saved_hold
    assert not recovered._try_dispatch_decision_receipt(summary)
    assert not recovered._try_dispatch_project(_poll(recovered))  # Unchanged inputs still do not fit.
    assert not recovered.executor.queued

    monkeypatch.setattr(automation, "utcnow", real_utcnow)
    with db.get_conn() as conn:
        conn.execute("UPDATE goals SET description = 'Small inert goal' WHERE project_id = ?", (pid,))
    recovered.client.close()
    restarted, transport = _dispatcher(tmp_path, server)
    restarted._dispatch_available([_poll(restarted)])
    if durable_hold:
        assert _saved_capacity(pid) == saved_hold and _ledger(pid).state == "held"
        assert _review_status(restarted)[0]["hold_persisted"] is True
        assert restarted.decision_recovery.load(pid) == retired
        assert not restarted.executor.queued and not _responses(transport, "/claim")
    else:
        claim, = _responses(transport, "/decisions/claim")
        assert claim.status_code == 200 and len(restarted.executor.queued) == 1
        assert claim.headers["X-Rabbit-Execution-Id"] != identity.execution_id
        archive, = restarted.decision_recovery.root.glob("archived-*.json")
        assert json.loads(archive.read_text()) == retired
        assert _saved_capacity(pid) is None and not _review_status(restarted)
    assert not _responses(transport, "/release") and not _responses(transport, "/status")
    restarted.client.close()
