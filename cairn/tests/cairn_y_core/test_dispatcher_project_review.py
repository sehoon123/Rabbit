from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import Future
import time
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
from requests import Response
from requests.adapters import BaseAdapter
from requests.structures import CaseInsensitiveDict

from cairn.dispatcher.internal_api import build_status_snapshot
from cairn.dispatcher.protocol.client import ApiResult, CairnClient
from cairn.dispatcher.runtime import project_review as review_runtime
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.heartbeat import HeartbeatLease
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.runtime.project_review import (
    PROJECT_REVIEW_REQUIRED,
    ProjectReviewInterlock,
    project_instance,
    project_review_refusal,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.dispatcher.scheduler import loop as scheduler
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.tasks import decide, execute
from cairn.dispatcher.tasks.common import WorkerProcessAdmissionError
from cairn.server import db, project_review_admission, services

from conftest import FakeContainerManager, TEST_INTERNAL_TOKEN, make_config
from test_project_review_admission import (
    _DUE,
    _enrolled,
    _ledger,
    _prime_claims,
    _project,
    _step,
    client as server,
    clock,
)


class InProcessAdapter(BaseAdapter):
    """Pass the actual requests client/auth bindings into the offline ASGI app."""

    def __init__(self, server):
        self.server = server
        self.requests = []
        self.stop_unavailable = False

    def send(self, request, **_kwargs):
        assert request.headers["X-Cairn-Internal-Token"] == TEST_INTERNAL_TOKEN
        url = urlsplit(request.url)
        path = url.path + ("?" + url.query if url.query else "")
        result = Response()
        result.request = request
        result.url = request.url
        if self.stop_unavailable and path.endswith("/status"):
            result.status_code = 503
            result._content = b""
        else:
            response = self.server.request(
                request.method, path, headers=dict(request.headers), content=request.body,
            )
            result.status_code = response.status_code
            result.headers = CaseInsensitiveDict(response.headers)
            result._content = response.content
        result._content_consumed = True
        self.requests.append(result)
        return result

    def close(self):
        pass


class InertExecutor:
    def __init__(self):
        self.queued: list[tuple[Callable, tuple, dict, Future[str]]] = []

    def submit(self, fn, *args, **kwargs):
        future = Future()
        self.queued.append((fn, args, kwargs, future))
        return future

    def run_next(self):
        fn, args, kwargs, future = self.queued.pop(0)
        outcome = fn(*args, **kwargs)
        future.set_result(outcome)
        return outcome


class InertBackend(FakeContainerManager):
    def container_name(self, project_id):
        return project_id

    def ensure_running(self, project_id):
        pytest.fail(f"worker backend must not start for {project_id}")


def _dispatcher(tmp_path, server):
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop._project_review = ProjectReviewInterlock()
    loop.client = CairnClient(
        "http://in-process.invalid", internal_token=TEST_INTERNAL_TOKEN,
        project_review=loop._project_review,
    )
    adapter = InProcessAdapter(server)
    loop.client._session().mount("http://in-process.invalid/", adapter)
    loop.step_recovery = StepRecoveryStore(tmp_path / "steps")
    loop.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")
    loop.container_manager = InertBackend()
    loop.executor = InertExecutor()
    loop.futures = {}
    loop.runtime_project_ids = set()
    loop.project_cursor = 0
    loop._log_state = {}
    loop._decision_knowledge = {}
    loop._cleanup_pending = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.enable_internal_state_tracking()
    return loop, adapter


def _events(project_id):
    with db.get_conn() as conn:
        return [row[0] for row in conn.execute(
            "SELECT type FROM events WHERE project_id = ? ORDER BY event_seq", (project_id,),
        )]


def _review_status(loop):
    return build_status_snapshot(loop)["project_reviews"]


def _hold(clock):
    clock.now = _DUE
    assert project_review_admission.sweep_project_review().recorded == 1


@pytest.fixture
def advance_review_retry_clock(monkeypatch):
    wall_start, elapsed = time.time(), 0
    monkeypatch.setattr(review_runtime, "monotonic", lambda: elapsed)
    monkeypatch.setattr(time, "time", lambda: wall_start + elapsed)

    def advance(seconds):
        nonlocal elapsed
        elapsed += seconds

    return advance


@pytest.mark.parametrize("kind", ["decide", "execute"])
@pytest.mark.parametrize("persisted", [True, False])
def test_fresh_claim_project_review_refusal_distinguishes_hold_and_backoff(
    tmp_path, server, clock, advance_review_retry_clock, kind, persisted,
):
    project_id = _enrolled(server)
    step_id = _step(server, project_id)
    other_id = _project(server, "unheld")
    loop, adapter = _dispatcher(tmp_path, server)
    summaries = loop.client.list_projects()
    stale = next(summary for summary in summaries if summary.id == project_id)
    other = next(summary for summary in summaries if summary.id == other_id)
    assert not stale.project_review_held and not other.project_review_held
    loop._project_review.observe_summaries(summaries)
    view = loop.client.get_project_without_evidence(project_id)
    step = view.steps[0]
    before = _events(project_id)
    clock.now = _DUE if persisted else None

    if kind == "decide":
        assert not loop._dispatch_decision(view, stale, "initial")
        saved = loop.decision_recovery.load(project_id)
    else:
        assert not loop._dispatch_execute(view, "graph", step, fresh_claim_allowed=True)
        saved = loop.step_recovery.load(project_id, step_id)
    assert saved["reason"] == PROJECT_REVIEW_REQUIRED and saved["claim_attempts"] == 1
    assert saved.get("execution_id") is None
    if persisted:
        assert (saved["status"], saved["retry_after"]) == ("needs_attention", 0)
        advance_review_retry_clock(120)
        loop._project_review.observe_summaries(summaries)  # A stale false bit cannot erase the hold.
    else:
        assert (saved["status"], saved["retry_after"]) == ("claim_pending", time.time() + 2)
    assert _events(project_id) == before
    assert _ledger(project_id).state == ("held" if persisted else "observed")
    assert _review_status(loop) == [{
        "project_id": project_id, "reason": PROJECT_REVIEW_REQUIRED,
        "hold_persisted": persisted, "cleanup_unconfirmed": True, "stop_attempted_epoch": None,
        **({} if persisted else {"refusal_attempts": 1, "retry_after_seconds": 2}),
    }]

    before_requests = len(adapter.requests)
    for _ in range(2):
        assert not loop._try_dispatch_project(stale)
        assert not loop._dispatch_decision(view, stale, "initial")
        assert not loop._dispatch_execute(view, "graph", step, fresh_claim_allowed=True)
    assert len(adapter.requests) == before_requests
    assert not loop.executor.queued
    assert not loop.worker_failure_counts and not loop.worker_rejected_until
    assert not loop._project_review.blocks(project_instance(other))
    if not persisted:
        loop._contain_project_reviews(summaries)
        assert len(adapter.requests) == before_requests


@pytest.mark.parametrize("learn_on_receipt", [False, True])
def test_last_slot_execute_claim_receipt_replay_does_not_authorize_relaunch(
    tmp_path, server, clock, monkeypatch, learn_on_receipt,
):
    project_id = _enrolled(server)
    step_id = _step(server, project_id)
    _prime_claims(project_id, 11)
    loop, adapter = _dispatcher(tmp_path, server)
    stale, = loop.client.list_projects()
    loop._project_review.observe_summaries([stale])
    project = loop.client.get_project_without_evidence(project_id)
    assert loop._dispatch_execute(project, "graph", project.steps[0], fresh_claim_allowed=True)
    assert _ledger(project_id).state == "held"

    # The original runnable was never entered. Recovery can see the current
    # execution and succeed at exact claim receipt replay even before learning the hold.
    loop, adapter = _dispatcher(tmp_path, server)
    loop._project_review.observe_summaries([stale])
    current = loop.client.get_project_without_evidence(project_id)
    if learn_on_receipt:
        replay_receipt = loop.client.replay_step_claim_receipt

        def observe_after_receipt(*args, **kwargs):
            receipt = replay_receipt(*args, **kwargs)
            loop._project_review.observe_summaries(loop.client.list_projects())
            return receipt

        monkeypatch.setattr(loop.client, "replay_step_claim_receipt", observe_after_receipt)
    assert loop._dispatch_execute(current, None, current.steps[0], fresh_claim_allowed=False) is not learn_on_receipt
    replay, = (response for response in adapter.requests if response.url.endswith("/claim/receipt"))
    assert replay.status_code == 200 and replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    if learn_on_receipt:
        assert not loop.executor.queued
        assert not any(response.url.endswith("/heartbeat") for response in adapter.requests)
        return
    assert loop.executor.run_next() == PROJECT_REVIEW_REQUIRED
    loop._reap_futures()
    saved = loop.step_recovery.load(project_id, step_id)
    assert (saved["status"], saved["reason"], saved["retry_after"]) == (
        "needs_attention", PROJECT_REVIEW_REQUIRED, 0,
    )
    assert not any(event in _events(project_id) for event in ("execution.heartbeat", "fact.published", "step.finished"))
    assert len([event for event in _events(project_id) if event == "execution.claimed"]) == 1
    assert not loop.worker_failure_counts and not loop.worker_failed_until
    assert not loop._try_dispatch_project(stale)


@pytest.mark.parametrize("running", [True, False])
def test_held_decision_recovery_never_relaunches_or_retries(tmp_path, server, clock, running):
    project_id = _enrolled(server)
    loop, adapter = _dispatcher(tmp_path, server)
    stale, = loop.client.list_projects()
    loop._project_review.observe_summaries([stale])
    project = loop.client.get_project_without_evidence(project_id)
    assert loop._dispatch_decision(project, stale, "initial")
    record = loop.decision_recovery.load(project_id)
    if not running:
        record.update(status="snapshot_pending")
        for field in ("context_policy", "context_sha256"):
            record.pop(field)
        loop.decision_recovery.save(record)
    _hold(clock)

    restarted, adapter = _dispatcher(tmp_path, server)
    current, = restarted.client.list_projects()
    assert current.project_review_held
    restarted._project_review.observe_summaries([current])
    before_requests = len(adapter.requests)
    assert not restarted._try_dispatch_project(current)
    assert not restarted._dispatch_decision(project, current, "recovery", record=record)
    assert len(adapter.requests) == before_requests

    # If the scheduler's projection is still stale, the server's fresh-write
    # fence wins even though the exact Decision state reports a current lease.
    stale_loop, adapter = _dispatcher(tmp_path, server)
    stale_loop._project_review.observe_summaries([stale])
    assert not stale_loop._dispatch_decision(project, stale, "recovery", record=record)
    assert [response.status_code for response in adapter.requests] == [200, 409]
    saved = stale_loop.decision_recovery.load(project_id)
    assert (saved["status"], saved["reason"], saved["retry_after"]) == (
        "needs_attention", PROJECT_REVIEW_REQUIRED, 0,
    )
    assert not stale_loop.executor.queued
    assert not stale_loop._try_dispatch_project(stale)


@pytest.mark.parametrize("recover_summary", [False, True])
def test_held_execute_does_not_launch_fallback_summary(tmp_path, server, clock, monkeypatch, recover_summary):
    project_id = _enrolled(server)
    step_id = _step(server, project_id)
    loop, adapter = _dispatcher(tmp_path, server)
    stale, = loop.client.list_projects()
    loop._project_review.observe_summaries([stale])
    view = loop.client.get_project_without_evidence(project_id)
    step = view.steps[0]
    if not recover_summary:
        loop.container_manager = FakeContainerManager()
    assert loop._dispatch_execute(view, "graph", step, fresh_claim_allowed=True)
    launches = []

    def inert_process(*_args, phase, pre_start_admission, **_kwargs):
        if not pre_start_admission():
            raise WorkerProcessAdmissionError("fixture: server fence refused launch")
        launches.append(phase)
        assert phase == "execute"
        _hold(clock)
        return ProcessResult(124, "", "", timed_out=True)

    monkeypatch.setattr(execute, "run_worker_process", inert_process)
    if recover_summary:
        saved = loop.step_recovery.load(project_id, step_id)
        saved.update(status="summary_pending", session="inert-session")
        loop.step_recovery.save(saved)
        _hold(clock)
        loop, adapter = _dispatcher(tmp_path, server)
        held, = loop.client.list_projects()
        assert not loop._try_dispatch_project(held)
        loop._project_review.observe_summaries([stale])
        view = loop.client.get_project_without_evidence(project_id)
        assert loop._dispatch_execute(view, None, view.steps[0], fresh_claim_allowed=False)
    assert loop.executor.run_next() == PROJECT_REVIEW_REQUIRED
    assert launches == ([] if recover_summary else ["execute"])
    assert any(response.url.endswith("/heartbeat") and response.status_code == 409 for response in adapter.requests)
    saved = loop.step_recovery.load(project_id, step_id)
    assert (saved["status"], saved["reason"], saved["retry_after"]) == (
        "needs_attention", PROJECT_REVIEW_REQUIRED, 0,
    )
    assert saved["cleanup_confirmed"] is False
    assert not loop._try_dispatch_project(stale)


@pytest.mark.parametrize("kind", ["decide", "execute"])
@pytest.mark.parametrize("committed", [True, False])
def test_held_project_keeps_exact_commit_recovery_but_refusal_does_not_release_and_retry(
    tmp_path, server, clock, kind, committed,
):
    project_id = _enrolled(server)
    if kind == "execute":
        _step(server, project_id)
    loop, adapter = _dispatcher(tmp_path, server)
    summary, = loop.client.list_projects()
    loop._project_review.observe_summaries([summary])
    view = loop.client.get_project_without_evidence(project_id)
    if kind == "decide":
        assert loop._dispatch_decision(view, summary, "initial")
        record = loop.decision_recovery.load(project_id)
        identity = loop.decision_recovery.identity(record)
        delta = decide.normalize_plan_delta(
            "terminal_limitation", {"code": "blocked", "description": "Fixture review"}, identity,
        )
        if committed:
            assert loop.client.apply_plan(project_id, identity, delta, record["commit_key"]).ok
        record.update(status="commit_pending", plan_delta=delta.model_dump(mode="json", by_alias=True))
        loop.decision_recovery.save(record)
    else:
        step, = view.steps
        assert loop._dispatch_execute(view, "graph", step, fresh_claim_allowed=True)
        record = loop.step_recovery.load(project_id, step.id)
        identity = next(iter(loop.futures.values())).execution_identity
        if committed:
            assert loop.client.conclude_step(
                project_id, step.id, record["worker"], "Fixture result", identity, record["commit_key"],
            ).ok
        record.update(status="commit_pending", payload={"description": "Fixture result"})
        loop.step_recovery.save(record)
    _hold(clock)

    loop, adapter = _dispatcher(tmp_path, server)
    summary, = loop.client.list_projects()
    loop._project_review.observe_summaries([summary])
    assert summary.project_review_held
    loop._dispatch_available([summary])
    assert len(loop.executor.queued) == 1
    assert loop.executor.queued[0][0].__name__ == (
        "run_decision_receipt_recovery" if kind == "decide" else "run_execute_commit_replay"
    )
    assert loop.executor.run_next() == ("success" if committed else PROJECT_REVIEW_REQUIRED)
    loop._reap_futures()
    loop._dispatch_available([summary])
    assert not loop.executor.queued and not loop.worker_failure_counts and not loop.worker_rejected_until
    assert not any(result.url.endswith(("/heartbeat", "/claim", "/release")) for result in adapter.requests)
    attempts = [result for result in adapter.requests if result.url.endswith(("/apply", "/conclude"))]
    assert len(attempts) == 1
    assert attempts[0].status_code == (200 if committed else 409)
    if committed:
        assert attempts[0].headers["X-Rabbit-Receipt-Replayed"] == "true"
    else:
        saved = (loop.decision_recovery.load(project_id) if kind == "decide"
                 else loop.step_recovery.load(project_id, step.id))
        assert (saved["status"], saved["reason"], saved["retry_after"]) == (
            "needs_attention", PROJECT_REVIEW_REQUIRED, 0,
        )
        body_key = "plan_delta" if kind == "decide" else "payload"
        assert saved[body_key] == record[body_key] and saved["commit_key"] == record["commit_key"]


@pytest.mark.parametrize("stop_unavailable", [False, True])
def test_hold_requests_cancellation_and_one_authenticated_stop_without_claiming_cleanup(
    tmp_path, server, clock, monkeypatch, stop_unavailable,
):
    project_id = _enrolled(server)
    _step(server, project_id)
    loop, adapter = _dispatcher(tmp_path, server)
    adapter.stop_unavailable = stop_unavailable
    active, = loop.client.list_projects()
    loop._project_review.observe_summaries([active])
    view = loop.client.get_project_without_evidence(project_id)
    assert loop._dispatch_execute(view, "graph", view.steps[0], fresh_claim_allowed=True)
    future, task = next(iter(loop.futures.items()))
    assert future.set_running_or_notify_cancel()
    cancellations = []
    task.cancellation.attach_process(SimpleNamespace(cancel=cancellations.append))
    _hold(clock)

    held, = loop.client.list_projects()
    assert held.project_review_held and held.execution_cleanup_pending
    loop._project_review.observe_summaries([held])
    loop._contain_project_reviews([held])
    loop._contain_project_reviews([held])
    assert cancellations == [PROJECT_REVIEW_REQUIRED]
    assert future.running()  # The inert worker hasn't acknowledged cancellation.
    stop, = [result for result in adapter.requests if result.url.endswith("/status")]
    assert stop.request.headers["X-Rabbit-Expected-Project-Epoch"] == "0"
    assert stop.status_code == (503 if stop_unavailable else 200)
    assert _review_status(loop)[0]["cleanup_unconfirmed"] is True
    assert not loop._try_dispatch_project(held)
    assert _events(project_id).count("project.stopped") == (0 if stop_unavailable else 1)

    future.set_result("cancelled")
    loop._reap_futures()
    if stop_unavailable:
        # Seeing the lease expire is still not a trusted proof of process absence.
        monkeypatch.setattr(services, "utcnow", lambda: "2099-01-01T00:00:00Z")
    observed, = loop.client.list_projects()
    loop._project_review.observe_summaries([observed])
    assert _review_status(loop)[0]["cleanup_unconfirmed"] is True
    if not stop_unavailable:
        assert observed.status == "stopped" and observed.project_epoch == 1
        proof = loop.client.record_runtime_event(
            project_id, task.execution_identity, 1, "cleanup_confirmed", {
                "supervisor_id": "windows-job-object-v1", "processes_remaining": 0,
                "reaped": True, "pipes_drained": True, "note": "Inert exact proof fixture",
            }, "inert-cleanup-proof",
        )
        assert proof.ok, proof.data
        loop._project_review.observe_summaries(loop.client.list_projects())
        assert not _review_status(loop)[0]["cleanup_unconfirmed"]
    else:
        assert "execution.expired" in _events(project_id)


def test_once_drain_contains_hold_learned_after_last_poll(tmp_path, server, clock, monkeypatch):
    project_id = _enrolled(server)
    _step(server, project_id)
    loop, adapter = _dispatcher(tmp_path, server)
    active, = loop.client.list_projects()
    loop._review_summaries = [active]
    loop._project_review.observe_summaries([active])
    view = loop.client.get_project_without_evidence(project_id)
    assert loop._dispatch_execute(view, "graph", view.steps[0], fresh_claim_allowed=True)
    future, task = next(iter(loop.futures.items()))
    assert future.set_running_or_notify_cancel()
    loop.executor.shutdown = lambda **_kwargs: None
    loop.cleanup_executor = loop.executor
    loop.container_manager.close = lambda: None
    passes = []

    def wait_for_inert_worker(pending, *, timeout):
        assert pending == {future} and timeout == 0.2
        if not passes:
            _hold(clock)
            heartbeat = loop.client.step_heartbeat(project_id, task.step_id, task.worker_name, task.execution_identity)
            assert project_review_refusal(heartbeat.status_code, heartbeat.data).hold_persisted
            passes.append(1)
            return set(), pending
        assert task.cancellation.reason == PROJECT_REVIEW_REQUIRED
        future.set_result("cancelled")
        return pending, set()

    monkeypatch.setattr(scheduler, "wait", wait_for_inert_worker)
    loop.close(drain=True)
    assert _events(project_id).count("project.stopped") == 1
    assert len([result for result in adapter.requests if result.url.endswith("/status")]) == 1


@pytest.mark.parametrize("known_locally", [False, True])
def test_project_review_heartbeat_stops_immediately_without_another_renewal(known_locally):
    sends = []
    response = ApiResult(409, {"detail": {
        "code": PROJECT_REVIEW_REQUIRED, "retryable": False, "hold_persisted": True,
    }})

    def send():
        sends.append(1)
        return response

    lease = HeartbeatLease(send, "inert", "worker", 5, project_review_required=lambda: known_locally)
    polls = iter((False, True))
    lease._stop = SimpleNamespace(wait=lambda _interval: next(polls))
    killed = []
    lease.attach_process(SimpleNamespace(kill=lambda: killed.append(True)))
    lease._run()
    assert lease.failure.project_review_required and killed == [True]
    assert sends == ([] if known_locally else [1])
    assert not lease.admit()
    assert project_review_refusal(409, {"detail": {"code": "STALE_DECISION_FENCE", "retryable": False}}) is None
    assert project_review_refusal(409, {"detail": {"code": PROJECT_REVIEW_REQUIRED, "retryable": True}}) is None
    assert project_review_refusal(409, {"detail": {"code": PROJECT_REVIEW_REQUIRED, "retryable": False}}).hold_persisted is None
    assert project_review_refusal(503, response.data) is None
