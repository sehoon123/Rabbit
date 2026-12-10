from __future__ import annotations

from concurrent.futures import Future
from types import SimpleNamespace

from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.scheduler import loop as loop_module
from cairn.dispatcher.scheduler.loop import DispatcherLoop


DECISION_HEADERS = {
    "X-Rabbit-Execution-Id": "decision-1",
    "X-Rabbit-Project-Epoch": "1",
    "X-Rabbit-Generation": "1",
    "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
    "X-Rabbit-Knowledge-Revision": "1",
    "X-Rabbit-Planning-Revision": "1",
    "X-Rabbit-Event-Seq": "1",
    "X-Rabbit-Snapshot-SHA256": "synthetic",
}
EXECUTE_HEADERS = {
    "X-Rabbit-Execution-Id": "execute-1",
    "X-Rabbit-Project-Epoch": "1",
    "X-Rabbit-Generation": "1",
    "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
}


class RecordingExecutor:
    def __init__(self) -> None:
        self.futures: list[Future[str]] = []

    def submit(self, *args, **kwargs) -> Future[str]:
        future: Future[str] = Future()
        self.futures.append(future)
        return future


class SchedulerClient:
    def __init__(self, project) -> None:
        self.project = project
        self.decide_claims = 0
        self.step_claims = 0

    def list_projects(self):
        return [SimpleNamespace(id="project-1", status="active")]

    def get_project(self, project_id: str):
        return self.project

    def list_capabilities(self, project_id: str):
        return []

    def claim_decide(self, project_id: str, worker: str, trigger: str):
        self.decide_claims += 1
        return ApiResult(200, headers=DECISION_HEADERS)

    def get_decision_snapshot(self, project_id: str, identity):
        return {"project_id": project_id}

    def claim_step(self, project_id: str, step_id: str, worker: str, key: str):
        self.step_claims += 1
        return ApiResult(200, headers=EXECUTE_HEADERS)


def _project():
    return SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[SimpleNamespace(
            id="s001", to=None, abandoned=False, worker=None, priority=1,
            created_at="2026-01-01T00:00:00Z",
        )],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )


def _loop(project, *, task_type: str) -> DispatcherLoop:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(
        runtime=SimpleNamespace(max_workers=1, max_running_projects=1, max_project_workers=1),
        workers=[SimpleNamespace(
            name=f"{task_type}-worker", enabled=True, task_types=[task_type],
            max_running=1, priority=0,
        )],
    )
    loop.client = SchedulerClient(project)
    loop.manager = object()
    loop.executor = RecordingExecutor()
    loop.futures = {}
    loop.last_decided = {}
    loop._pending_decide_signatures = {}
    loop._decide_retry_at = {}
    loop._decide_retry_count = {}
    loop._last_signature = {}
    loop._signature_since = {}
    loop._last_starvation_at = {}
    loop._step_retry_count = {}
    loop._step_retry_at = {}
    return loop


def test_starvation_dispatches_decide_after_unchanged_signature_and_obeys_cooldown(
    monkeypatch,
) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    loop = _loop(_project(), task_type="decide")

    loop._dispatch()
    assert loop.client.decide_claims == 0

    now[0] = 300.0
    loop._dispatch()
    assert loop.client.decide_claims == 1
    assert loop._last_starvation_at["project-1"] == 300.0

    future = next(iter(loop.futures))
    future.set_result("success")
    loop._reap()
    now[0] = 301.0
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_signature_change_restarts_starvation_timer(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    loop = _loop(project, task_type="decide")

    loop._dispatch()
    now[0] = 300.0
    project.facts[0].description = "new progress"
    loop._dispatch()

    assert loop.client.decide_claims == 0
    assert loop._signature_since["project-1"] == 300.0


def test_inactive_project_clears_starvation_tracking() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(runtime=SimpleNamespace(max_workers=0))
    loop.client = SimpleNamespace(
        list_projects=lambda: [SimpleNamespace(id="project-1", status="stopped")]
    )
    loop.futures = {}
    loop.last_decided = {"project-1": ("signature",)}
    loop._last_signature = {"project-1": ("signature",)}
    loop._signature_since = {"project-1": 1.0}
    loop._last_starvation_at = {"project-1": 2.0}

    loop._dispatch()

    assert "project-1" not in loop._last_signature
    assert "project-1" not in loop._signature_since
    assert "project-1" not in loop._last_starvation_at


def test_failed_step_reclaim_uses_exponential_backoff_with_cap(monkeypatch) -> None:
    now = [100.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_execute_context", lambda *args, **kwargs: "graph")
    loop = _loop(_project(), task_type="execute")

    for expected_count in range(1, 6):
        future: Future[str] = Future()
        future.set_result("failed")
        loop.futures[future] = RunningTask(
            "project-1", "execute", "execute-worker", TaskCancellation(), step_id="s001",
        )
        loop._reap()
        assert loop._step_retry_count["s001"] == expected_count
        assert loop._step_retry_at["s001"] == 100.0 + min(3 * 2 ** expected_count, 60)

    now[0] = 159.0
    loop._dispatch()
    assert loop.client.step_claims == 0

    now[0] = 160.0
    loop._dispatch()
    assert loop.client.step_claims == 1
