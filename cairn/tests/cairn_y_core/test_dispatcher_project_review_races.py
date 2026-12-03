"""Deterministic interleavings of the in-process server with inert dispatcher processes."""
from collections.abc import Callable
import json
import time

import pytest
import requests

from cairn.dispatcher.runtime.process import ProcessResult, ProcessStartRejected
from cairn.dispatcher.runtime.project_review import PROJECT_REVIEW_REQUIRED
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task
from conftest import FakeContainerManager
from test_dispatcher_project_review import _dispatcher, _events, _hold, _review_status
from test_project_review_admission import (
    _authority, _claim, _enrolled, _hold_basis, _ledger, _refused, _step, _stop, client as server, clock,
)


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


def test_unacknowledged_cancellation_stays_visible_and_terminal_evidence_replays_on_restart(
    tmp_path, server, clock, monkeypatch,
):
    pid = _enrolled(server)
    sid = _step(server, pid)
    loop, transport = _dispatcher(tmp_path, server)
    stale = _poll(loop)
    project = loop.client.get_project_without_evidence(pid)
    _lose_replies(monkeypatch, transport, "/events")
    during_cancellation = []

    def wait_for_inert_worker():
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
    evidence = {"runtime_seq": 1, "type": "runtime_terminal",
                "payload": {"outcome": "cancelled", "exit_code": None, "reason": PROJECT_REVIEW_REQUIRED}}
    assert pending["status"] == "runtime_event_pending" and pending["runtime_event"] == evidence
    terminal = _responses(transport, "/events")[0]
    assert terminal.status_code == 200 and terminal.json()["cleanup_confirmed"] is False
    assert json.loads(terminal.request.body) == evidence
    assert _events(pid).count("runtime_terminal") == 1
    loop.client.close()

    restarted, transport = _dispatcher(tmp_path, server)
    held = _poll(restarted)
    assert held.status == "stopped" and held.project_review_held and held.execution_cleanup_pending
    before = _authority(pid)
    monkeypatch.setattr(time, "time", lambda: pending["retry_after"] + 1)
    restarted._dispatch_available([held])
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
    restarted._dispatch_available([_poll(restarted)])
    assert not restarted.executor.queued and _review_status(restarted)[0]["cleanup_unconfirmed"] is True
    assert not _responses(transport, "/claim") and not _responses(transport, "/heartbeat")
    assert _authority(pid) == before and _ledger(pid).state == "held"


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


def test_restart_after_unpersisted_refusal_preserves_denial_not_a_durable_hold(tmp_path, server, clock):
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
            # The original terminal claim journal survived; no retry even with a fresh in-memory interlock.
            assert not loop._dispatch_execute(project, "inert graph", steps[step_ids[0]], fresh_claim_allowed=True)
            assert not _responses(transport, "/claim")
        assert not loop._dispatch_execute(project, "inert graph", steps[sid], fresh_claim_allowed=True)
        denial, = _responses(transport, "/claim")
        _refused(denial, "clock_unavailable")
        assert loop.step_recovery.load(pid, sid)["status"] == "needs_attention"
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
        loop.client.close()
