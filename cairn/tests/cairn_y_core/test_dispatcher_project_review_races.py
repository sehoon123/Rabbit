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


@pytest.mark.parametrize("fence", ["hold-before-poll", "held-summary", "stop-before-poll"])
def test_replayed_claim_loses_prestart_race_to_hold_or_stop(tmp_path, server, clock, fence):
    pid = _enrolled(server)
    sid = _step(server, pid)
    first, _ = _dispatcher(tmp_path, server)
    stale = _poll(first)
    assert stale.status == "active" and not stale.project_review_held
    project = first.client.get_project_without_evidence(pid)
    assert first._dispatch_execute(project, "inert graph", project.steps[0], fresh_claim_allowed=True)
    first.client.close()  # Crash before entering the queued runnable; only its journal and claim survive.

    loop, transport = _dispatcher(tmp_path, server)
    loop._project_review.observe_summaries([stale])
    current = loop.client.get_project_without_evidence(pid)

    def fence_before_release():
        if fence == "stop-before-poll":
            stopped = _stop(server, pid)
            assert stopped.status_code == 200 and stopped.json()["project_epoch"] == 1
        else:
            _hold(clock)
            if fence == "held-summary":
                assert _poll(loop).project_review_held

    process = InertProcess(before_start=fence_before_release)
    loop.container_manager = InertProcessBackend(process)
    assert loop._dispatch_execute(current, None, current.steps[0], fresh_claim_allowed=False)
    replay, = _responses(transport, "/claim/receipt")
    assert replay.status_code == 200 and replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    outcome = loop.executor.run_next()
    loop._reap_futures()
    assert (process.at_boundary, process.launches) == (1, 0)
    heartbeats = _responses(transport, "/heartbeat")
    assert heartbeats[0].status_code == 200  # The preparation heartbeat was genuine.
    if fence == "held-summary":
        assert len(heartbeats) == 1  # Local denial; no pre-start renewal was even sent.
    else:
        assert len(heartbeats) == 2 and heartbeats[1].status_code == 409
        if fence == "stop-before-poll":
            assert heartbeats[1].json()["detail"] == "Execute identity is not current"
        else:
            _refused(heartbeats[1])  # Still the old active projection: only the server knew of the hold.
    if fence == "stop-before-poll":
        assert _poll(loop).status == "stopped" and _ledger(pid).state == "observed"
    else:
        assert outcome == PROJECT_REVIEW_REQUIRED and _review_status(loop)[0]["hold_persisted"] is True
        sends = len(transport.requests)
        assert not loop._try_dispatch_project(stale)  # The refusal/summary wins over an older false bit.
        assert len(transport.requests) == sends
        saved = loop.step_recovery.load(pid, sid)
        assert (saved["status"], saved["reason"], saved["retry_after"]) == ("needs_attention", PROJECT_REVIEW_REQUIRED, 0)
    assert _ledger(pid).fresh_claims_since_coverage == _events(pid).count("execution.claimed") == 1
    assert not _responses(transport, "/conclude") and not loop.executor.queued


@pytest.mark.parametrize("hold", ["elapsed", "projection-413"])
def test_unacknowledged_cancellation_stays_visible_and_terminal_evidence_replays_on_restart(
    tmp_path, server, clock, monkeypatch, hold,
):
    pid = _enrolled(server)
    sid = _step(server, pid)
    if hold == "projection-413":
        with closing(_operator_client()) as operator:
            _enable_evidence(operator, pid)
    loop, transport = _dispatcher(tmp_path, server)
    stale = _poll(loop)
    project = loop.client.get_project_without_evidence(pid)
    _lose_replies(monkeypatch, transport, "/events")
    during_cancellation = []

    def wait_for_inert_worker():
        if hold == "projection-413":
            monkeypatch.setattr(evidence, "_MAX_EVIDENCE_OUTPUT_ENTRIES", 2)
            assert loop._project_scheduling_view(stale) is None
            denial, = _responses(transport, "/scheduling/capacity-report")
            assert _capacity_denial(denial)["source"] == "scheduling_read"
        else:
            _hold(clock)
        held = _poll(loop)
        for _ in range(2):
            loop._contain_project_reviews([held])
            # Observe while communicate() has not returned. Assert outside the task's exception handler.
            during_cancellation.append((
                future.running(), tuple(process.cancellations), held.project_review_held,
                _review_status(loop)[0]["cleanup_unconfirmed"], loop._try_dispatch_project(stale),
                len(loop.executor.queued), _events(pid).count("runtime_terminal"),
            ))
        if hold == "projection-413":
            # This inert supervisor, unlike the cancellation request, supplies positive exit proof.
            return ProcessResult(143, "", "", cancelled=True, cancel_reason=PROJECT_REVIEW_REQUIRED, reaped=True,
                                 pipes_drained=True, processes_remaining=0, cleanup_supervisor_id="windows-job-object-v1")
        return ProcessResult(143, "", "", cancelled=True, cancel_reason=PROJECT_REVIEW_REQUIRED)

    process = InertProcess(while_running=wait_for_inert_worker)
    loop.container_manager = InertProcessBackend(process)
    assert loop._dispatch_execute(project, "inert graph", project.steps[0], fresh_claim_allowed=True)
    future, = loop.futures
    assert future.set_running_or_notify_cancel()
    assert loop.executor.run_next() == PROJECT_REVIEW_REQUIRED
    loop._reap_futures()
    assert during_cancellation == [(True, (PROJECT_REVIEW_REQUIRED,), True, True, False, 0, 0)] * 2
    assert process.launches == 1 and process.cancellations == [PROJECT_REVIEW_REQUIRED]
    stopped, = _responses(transport, "/status")
    assert stopped.status_code == 200
    pending = loop.step_recovery.load(pid, sid)
    terminal_body = {"runtime_seq": 1, "type": "runtime_terminal",
                     "payload": {"outcome": "cancelled", "exit_code": None, "reason": PROJECT_REVIEW_REQUIRED}}
    assert pending["status"] == "runtime_event_pending" and pending["runtime_event"] == terminal_body
    terminal = _responses(transport, "/events")[0]
    assert terminal.status_code == 200 and terminal.json()["cleanup_confirmed"] is False
    assert json.loads(terminal.request.body) == terminal_body
    assert _events(pid).count("runtime_terminal") == 1
    loop.client.close()

    restarted, transport = _dispatcher(tmp_path, server)
    held = _poll(restarted)
    assert held.status == "stopped" and held.project_review_held and held.execution_cleanup_pending
    before = _authority(pid)
    monkeypatch.setattr(time, "time", lambda: pending["retry_after"] + 1)
    if hold == "projection-413":
        assert server.get(f"/projects/{pid}").status_code == 413  # Still unavailable after Stop and restart.
        for changed in ("project", "step"):
            mismatched = restarted.client.get_project_without_evidence(pid)
            (mismatched.project if changed == "project" else mismatched.steps[0]).created_at = "another-instance"
            with monkeypatch.context() as patch:
                patch.setattr(restarted.client, "get_project_without_evidence", lambda _pid: mismatched)
                assert not restarted._try_dispatch_runtime_event(held)
        assert not restarted.executor.queued and not _responses(transport, "/events")
        assert restarted.step_recovery.load(pid, sid) == pending
    transport.requests.clear()
    restarted._dispatch_available([held])
    proof_read, = transport.requests
    assert proof_read.status_code == 200 and proof_read.url.endswith(f"/projects/{pid}?include_evidence=false")
    (task, *_), = restarted.executor.queued
    assert task is run_runtime_event_task  # Scheduling a proof delivery, not an Execute relaunch.
    assert restarted.executor.run_next() == "delivered"
    restarted._reap_futures()
    replay, = _responses(transport, "/events")
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true" and replay.content == terminal.content
    assert replay.request.body == terminal.request.body
    assert replay.request.headers["Idempotency-Key"] == pending["runtime_terminal_key"]
    saved = restarted.step_recovery.load(pid, sid)
    assert saved["runtime_terminal_recorded"] is True and saved["cleanup_confirmed"] is False
    assert _authority(pid) == before and _ledger(pid).state == "held"
    restarted._dispatch_available([_poll(restarted)])
    if hold == "projection-413":
        (task, *_), = restarted.executor.queued
        assert task is run_runtime_event_task and restarted.executor.run_next() == "delivered"
        restarted._reap_futures()
        assert _events(pid).count("cleanup_confirmed") == 1
        _, cleanup = _responses(transport, "/events")
        assert json.loads(cleanup.request.body) == {
            "runtime_seq": 2, "type": "cleanup_confirmed", "payload": saved["cleanup_payload"],
        }
        assert cleanup.request.headers["Idempotency-Key"] == saved["cleanup_event_key"]
        assert restarted.step_recovery.load(pid, sid)["cleanup_confirmed"] is True
        assert not _poll(restarted).execution_cleanup_pending and not _review_status(restarted)[0]["cleanup_unconfirmed"]
    else:
        assert not restarted.executor.queued and _review_status(restarted)[0]["cleanup_unconfirmed"] is True
        assert _authority(pid) == before
    assert not restarted._try_dispatch_project(stale) and not restarted.executor.queued
    assert not _responses(transport, "/claim") and not _responses(transport, "/heartbeat")
    assert _ledger(pid).state == "held" and _ledger(pid).fresh_claims_since_coverage == 1


@pytest.mark.parametrize("delivery", ["not-delivered", "reply-lost"])
def test_restarted_dispatcher_resubmits_unconfirmed_stop_once_on_positive_hold_knowledge(
    tmp_path, server, clock, monkeypatch, delivery,
):
    pid = _enrolled(server)
    claim = _claim(server, pid, "inflight", step_id=_step(server, pid))
    assert claim.status_code == 200, claim.text
    old, transport = _dispatcher(tmp_path, server)
    stale = _poll(old)
    assert not stale.project_review_held
    _hold(clock)
    occurrence = _hold_basis(pid)
    held = _poll(old)
    assert held.project_review_held and held.status == "active" and held.project_epoch == 0
    if delivery == "reply-lost":
        _lose_replies(monkeypatch, transport, "/status")
    else:
        transport.stop_unavailable = True
    for _ in range(3):
        old._contain_project_reviews([held])
    first, = _responses(transport, "/status")
    assert first.status_code == (200 if delivery == "reply-lost" else 503)
    assert _events(pid).count("project.stopped") == (1 if delivery == "reply-lost" else 0)
    assert _review_status(old)[0]["stop_attempted_epoch"] == 0
    after_first = _authority(pid)
    old.client.close()

    new, transport = _dispatcher(tmp_path, server)
    new._project_review.observe_summaries([stale])
    new._contain_project_reviews([stale])
    assert not _responses(transport, "/status") and not _review_status(new)
    # A delayed, real pre-Stop summary is positive knowledge even when the first Stop actually committed.
    new._project_review.observe_summaries([held])
    for _ in range(3):
        new._contain_project_reviews([held])
        assert not new._try_dispatch_project(stale)
    second, = _responses(transport, "/status")
    assert first.request.headers["Idempotency-Key"] == second.request.headers["Idempotency-Key"]
    assert first.request.headers["X-Rabbit-Expected-Project-Epoch"] == second.request.headers["X-Rabbit-Expected-Project-Epoch"] == "0"
    assert second.status_code == 200 and second.json()["project_epoch"] == 1
    if delivery == "reply-lost":
        assert second.headers["X-Rabbit-Receipt-Replayed"] == "true" and second.content == first.content
        assert _authority(pid) == after_first
    else:
        assert second.headers["X-Rabbit-Receipt-Replayed"] == "false"
    new.client.close()

    current, transport = _dispatcher(tmp_path, server)
    summary = _poll(current)
    assert (summary.status, summary.project_epoch, summary.project_review_held) == ("stopped", 1, True)
    current._contain_project_reviews([summary])
    current._dispatch_available([summary])
    assert not _responses(transport, "/status") and not current.executor.queued
    assert _review_status(current)[0]["cleanup_unconfirmed"] is True
    _refused(server.put(f"/projects/{pid}/status", json={"status": "active"}, headers={
        "Idempotency-Key": "restart-is-not-resume", "X-Rabbit-Expected-Project-Epoch": "1",
    }))
    assert _events(pid).count("project.stopped") == 1 and "project.resumed" not in _events(pid)
    assert _hold_basis(pid) == occurrence and _ledger(pid).fresh_claims_since_coverage == 1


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


@pytest.mark.parametrize("case", ["unenrolled", "enrolled", "hold-during-recheck"])
def test_decision_claim_rechecks_server_admission_after_begin_immediate_fault(
    tmp_path, server, clock, advance_review_retry_clock, monkeypatch, case,
):
    pid = _project(server) if case == "unenrolled" else _enrolled(server)
    loop, transport = _dispatcher(tmp_path, server)
    before = _authority(pid)
    deliver = transport.send
    connect = project_review_admission.get_conn
    lock_claim = True

    @contextmanager
    def no_busy_wait():
        with connect() as conn:
            conn.execute("PRAGMA busy_timeout=0")
            yield conn

    def send(request, **kwargs):
        if lock_claim and request.url.endswith("/decisions/claim"):
            with db.get_conn() as writer:
                writer.execute("BEGIN IMMEDIATE")
                return deliver(request, **kwargs)
        return deliver(request, **kwargs)

    monkeypatch.setattr(project_review_admission, "get_conn", no_busy_wait)
    monkeypatch.setattr(transport, "send", send)
    loop._dispatch_available([_poll(loop)])
    denied, = _responses(transport, "/decisions/claim")
    _refused(denied, "storage_unavailable")
    saved = loop.decision_recovery.load(pid)
    assert (saved["status"], saved["claim_attempts"], saved["retry_after"]) == ("claim_pending", 1, time.time() + 2)
    assert saved.get("execution_id") is None and _authority(pid) == before and not loop.executor.queued

    lock_claim = False
    healthy, = loop.client.list_projects()
    assert not healthy.project_review_held
    loop._project_review.observe_summaries([healthy])
    loop._contain_project_reviews([healthy])
    loop._dispatch_available([healthy])
    assert _responses(transport, "/decisions/claim") == [denied]  # A false summary isn't a recheck.
    assert not loop.executor.queued and not _responses(transport, "/status")

    if case == "hold-during-recheck":
        clock.now = _DUE  # No watchdog/poll has published the hold; the next fresh claim must catch it.
    advance_review_retry_clock(2)
    loop._dispatch_available([healthy])
    first, rechecked = _responses(transport, "/decisions/claim")
    assert first.request.headers["Idempotency-Key"] == rechecked.request.headers["Idempotency-Key"] == saved["claim_key"]
    if case == "hold-during-recheck":
        _refused(rechecked)
        assert _ledger(pid).state == "held" and _authority(pid) == before
        assert loop.decision_recovery.load(pid)["status"] == "needs_attention"
        assert not loop.executor.queued
        advance_review_retry_clock(120)
        loop._project_review.observe_summaries([healthy])
        loop._dispatch_available([healthy])
        assert _responses(transport, "/decisions/claim") == [first, rechecked]
        assert _review_status(loop)[0]["hold_persisted"] is True
    else:
        assert rechecked.status_code == 200 and rechecked.headers["X-Rabbit-Receipt-Replayed"] == "false"
        assert len(loop.executor.queued) == 1 and _events(pid).count("decision.claimed") == 1
        assert not _review_status(loop)
        if case == "enrolled":
            assert _ledger(pid).state == "observed" and _ledger(pid).fresh_claims_since_coverage == 1
    assert not _responses(transport, "/status")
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
