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
