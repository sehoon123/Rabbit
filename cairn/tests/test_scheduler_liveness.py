from __future__ import annotations

from concurrent.futures import Future
import logging
from types import SimpleNamespace

from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.prompting import build_decision_context
from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.scheduler import loop as loop_module
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta, Step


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


class CleanupManager:
    def __init__(self, *, completed: bool = False, stopped: bool = False) -> None:
        self.completed = completed
        self.stopped = stopped
        self.calls: list[tuple[str, str]] = []

    def needs_completed_cleanup(self, project_id: str) -> bool:
        self.calls.append(("needs_completed", project_id))
        return self.completed

    def cleanup_completed(self, project_id: str) -> bool:
        self.calls.append(("cleanup_completed", project_id))
        return True

    def needs_stopped_cleanup(self, project_id: str) -> bool:
        self.calls.append(("needs_stopped", project_id))
        return self.stopped

    def cleanup_stopped(self, project_id: str) -> bool:
        self.calls.append(("cleanup_stopped", project_id))
        return True


class SchedulerClient:
    def __init__(self, project) -> None:
        self.project = project
        self.decide_claims = 0
        self.step_claims = 0
        self.scheduler_states: list[dict] = []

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

    def report_scheduler_state(self, state: dict):
        self.scheduler_states.append(state)
        return ApiResult(200)


def _project():
    return SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[SimpleNamespace(
            id="s001", to=None, abandoned=False, worker=None, priority=1,
            created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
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
        tasks=SimpleNamespace(execute=SimpleNamespace(recovery_attempts=3)),
    )
    loop.client = SchedulerClient(project)
    loop.manager = object()
    loop.executor = RecordingExecutor()
    loop.futures = {}
    loop.last_decided = {}
    loop._pending_decide_signatures = {}
    loop._decide_retry_at = {}
    loop._decide_retry_count = {}
    loop._decide_waiting = {}
    loop._last_scheduler_state_signature = None
    loop._last_scheduler_report_at = 0.0
    loop._last_signature = {}
    loop._signature_since = {}
    loop._last_starvation_at = {}
    loop._step_retry_count = {}
    loop._step_retry_at = {}
    loop._retry_cap_warned_steps = set()
    return loop


def test_execute_retry_cap_skips_automatic_dispatch_without_closing_step(caplog) -> None:
    project = _project()
    step = project.steps[0]
    step.failure_count = 3
    step.failure_reason = "invalid_output"
    loop = _loop(project, task_type="execute")

    with caplog.at_level(logging.WARNING, logger="cairn.dispatcher.scheduler.loop"):
        loop._dispatch()
        loop._dispatch()

    assert loop.client.step_claims == 0
    assert step.to is None
    assert step.abandoned is False
    assert step.worker is None
    messages = [
        record.message for record in caplog.records
        if "automatic execute retry cap reached" in record.message
    ]
    assert messages == [
        "automatic execute retry cap reached project=project-1 step=s001 "
        "failure_count=3 reason=invalid_output"
    ]


def test_starvation_dispatches_decide_after_unchanged_signature_and_obeys_cooldown(
    monkeypatch,
) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    loop = _loop(_project(), task_type="decide")

    loop._dispatch()
    assert loop.client.decide_claims == 0

    now[0] = float(loop_module.STARVATION_NO_PROGRESS_SECS)
    loop._dispatch()
    assert loop.client.decide_claims == 1
    assert loop._last_starvation_at["project-1"] == float(loop_module.STARVATION_NO_PROGRESS_SECS)

    future = next(iter(loop.futures))
    future.set_result("success")
    loop._reap()
    now[0] = float(loop_module.STARVATION_NO_PROGRESS_SECS) + 1.0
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
    loop.manager = CleanupManager()
    loop.futures = {}
    loop.last_decided = {"project-1": ("signature",)}
    loop._last_signature = {"project-1": ("signature",)}
    loop._signature_since = {"project-1": 1.0}
    loop._last_starvation_at = {"project-1": 2.0}

    loop._dispatch()

    assert "project-1" not in loop._last_signature
    assert "project-1" not in loop._signature_since
    assert "project-1" not in loop._last_starvation_at


def test_completed_project_runs_configured_backend_cleanup() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(runtime=SimpleNamespace(max_workers=0))
    loop.client = SimpleNamespace(
        list_projects=lambda: [SimpleNamespace(id="project-1", status="completed")]
    )
    loop.manager = CleanupManager(completed=True)
    loop.futures = {}
    loop.last_decided = {}

    loop._dispatch()

    assert loop.manager.calls == [
        ("needs_completed", "project-1"),
        ("cleanup_completed", "project-1"),
    ]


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
        assert loop._step_retry_count[("project-1", "s001")] == expected_count
        assert loop._step_retry_at[("project-1", "s001")] == 100.0 + min(3 * 2 ** expected_count, 60)

    now[0] = 159.0
    loop._dispatch()
    assert loop.client.step_claims == 0

    now[0] = 160.0
    loop._dispatch()
    assert loop.client.step_claims == 1


def test_signature_change_dispatches_decide_only_when_no_step_is_claimable(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")

    claimed_project = _project()
    claimed_project.steps[0].worker = "execute-worker"
    claimed_loop = _loop(claimed_project, task_type="decide")
    claimed_loop._dispatch()

    assert claimed_loop.client.decide_claims == 1

    unclaimed_loop = _loop(_project(), task_type="decide")
    unclaimed_loop._dispatch()

    assert unclaimed_loop.client.decide_claims == 0


def test_claimable_step_dispatches_while_decide_is_in_flight(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_execute_context", lambda *args, **kwargs: "graph")
    loop = _loop(_project(), task_type="execute")
    loop.config.runtime.max_workers = 2
    loop.config.runtime.max_project_workers = 2
    decide_future: Future[str] = Future()
    loop.futures[decide_future] = RunningTask(
        "project-1", "decide", "decide-worker", TaskCancellation(),
    )

    loop._dispatch()

    assert loop.client.step_claims == 1
    assert len(loop.futures) == 2


def test_needs_decide_does_not_dispatch_second_decide_while_one_is_in_flight() -> None:
    project = _project()
    project.steps[0].worker = "execute-worker"
    loop = _loop(project, task_type="decide")
    loop.config.runtime.max_workers = 2
    loop.config.runtime.max_project_workers = 2
    decide_future: Future[str] = Future()
    loop.futures[decide_future] = RunningTask(
        "project-1", "decide", "decide-worker", TaskCancellation(),
    )

    loop._dispatch()

    assert loop.client.decide_claims == 0
    assert list(loop.futures) == [decide_future]


def test_decide_waiting_tracks_missing_worker_and_clears_after_dispatch(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.steps[0].worker = "execute-worker"
    loop = _loop(project, task_type="execute")

    loop._dispatch()

    assert loop._decide_waiting["project-1"]["reason"] == "no_worker"
    assert loop.client.scheduler_states[-1]["decide_queue"][0]["project_id"] == "project-1"

    loop.config.workers[0].task_types = ["decide"]
    loop.config.workers[0].name = "decide-worker"
    loop._dispatch()

    assert "project-1" not in loop._decide_waiting
    assert loop.client.decide_claims == 1
    running_entry = loop.client.scheduler_states[-1]["decide_running"][0]
    assert running_entry["project_id"] == "project-1"
    assert running_entry["worker"] == "decide-worker"
    assert running_entry["backlog"] == 0
    assert "running_seconds" in running_entry


def test_decide_waiting_reason_priority_preserves_first_wait_time(monkeypatch) -> None:
    now = [100.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    project = _project()
    project.steps[0].worker = "execute-worker"
    loop = _loop(project, task_type="execute")
    loop.config.runtime.max_workers = 2
    loop.config.runtime.max_project_workers = 2

    loop._dispatch()
    assert loop._decide_waiting["project-1"] == {"since": 100.0, "reason": "no_worker"}

    decide_future: Future[str] = Future()
    loop.futures[decide_future] = RunningTask(
        "project-1", "decide", "decide-worker", TaskCancellation(),
    )
    now[0] = 110.0
    loop._dispatch()
    assert loop._decide_waiting["project-1"] == {"since": 100.0, "reason": "in_flight"}

    loop._decide_retry_at["project-1"] = 130.0
    now[0] = 120.0
    loop._dispatch()
    assert loop._decide_waiting["project-1"] == {"since": 100.0, "reason": "backoff"}
    assert loop.client.scheduler_states[-1]["decide_queue"][0]["wait_seconds"] == 20.0


def test_inactive_project_clears_decide_waiting() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(runtime=SimpleNamespace(max_workers=0))
    loop.client = SimpleNamespace(
        list_projects=lambda: [SimpleNamespace(id="project-1", status="stopped")],
        report_scheduler_state=lambda state: ApiResult(200),
    )
    loop.manager = CleanupManager()
    loop.futures = {}
    loop.last_decided = {}
    loop._decide_waiting = {
        "project-1": {"since": 1.0, "reason": "no_worker"},
    }

    loop._dispatch()

    assert "project-1" not in loop._decide_waiting


def test_decision_context_separates_unclaimed_and_in_flight_steps() -> None:
    unclaimed_step = Step(
        id="s001",
        from_=["origin"],
        description="waiting marker alpha",
        creator="planner",
        created_at="2026-01-01T00:00:00Z",
    )
    project = ProjectDetail(
        project=ProjectMeta(
            id="project-1",
            title="Pipeline",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=[Fact(id="origin", description="initial fact")],
        steps=[unclaimed_step],
        goals=[Goal(
            id="g001",
            description="Run the pipeline",
            created_at="2026-01-01T00:00:00Z",
        )],
        hints=[],
    )

    unclaimed_context = build_decision_context(project)
    assert "# Open Steps (unclaimed — available for workers)" in unclaimed_context
    assert "# Steps in flight" not in unclaimed_context

    project.steps.append(Step(
        id="s002",
        from_=["origin"],
        description="running marker beta",
        creator="planner",
        worker="execute-worker",
        created_at="2026-01-01T00:01:00Z",
    ))
    mixed_context = build_decision_context(project)
    unclaimed_header = mixed_context.index("# Open Steps (unclaimed — available for workers)")
    in_flight_header = mixed_context.index(
        "# Steps in flight (claimed by a worker — running now, outcome pending)"
    )
    facts_header = mixed_context.index("# Key Facts")

    assert unclaimed_header < mixed_context.index("waiting marker alpha") < in_flight_header
    assert in_flight_header < mixed_context.index("running marker beta") < facts_header
    assert "# Findings\n" not in mixed_context


def test_retry_cap_triggers_decide_immediately_without_starvation_wait(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.steps[0].failure_count = 3
    project.steps[0].failure_reason = "invalid_output"
    loop = _loop(project, task_type="decide")

    loop._dispatch()

    assert loop.client.decide_claims == 1


def test_breakthrough_triggers_early_decide_even_with_unclaimed_steps(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.facts.append(SimpleNamespace(id="f002", description="RCE confirmed", test_result="supported"))
    loop = _loop(project, task_type="decide")

    loop._dispatch()
    assert loop.client.decide_claims == 1

    future = next(iter(loop.futures))
    future.set_result("success")
    loop._reap()

    # Once Decide succeeds for this breakthrough, it does not re-trigger while steps remain open.
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_decide_and_execute_dispatch_in_same_tick_when_capacity_allows(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    monkeypatch.setattr(loop_module, "build_execute_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.facts.append(SimpleNamespace(id="f002", description="Creds found", test_result="supported"))
    loop = _loop(project, task_type="decide")
    loop.config.runtime.max_workers = 2
    loop.config.runtime.max_project_workers = 2
    loop.config.workers.append(SimpleNamespace(
        name="execute-worker", enabled=True, task_types=["execute"], max_running=1, priority=1,
    ))

    loop._dispatch()

    assert loop.client.decide_claims == 1
    assert loop.client.step_claims == 1
    assert len(loop.futures) == 2


def test_completed_project_cleanup_is_cached_until_project_reopens() -> None:
    status = ["completed"]
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(runtime=SimpleNamespace(max_workers=0))
    loop.client = SimpleNamespace(
        list_projects=lambda: [SimpleNamespace(id="project-1", status=status[0])],
        report_scheduler_state=lambda state: ApiResult(200),
    )
    loop.manager = CleanupManager(completed=True)
    loop.futures = {}
    loop.last_decided = {}

    loop._dispatch()
    loop._dispatch()
    assert loop.manager.calls == [
        ("needs_completed", "project-1"),
        ("cleanup_completed", "project-1"),
    ]

    # Reopening and completing again triggers cleanup again.
    status[0] = "active"
    loop.client.get_project = lambda pid: _project()
    loop.client.list_capabilities = lambda pid: []
    loop.config = SimpleNamespace(
        runtime=SimpleNamespace(max_workers=0, max_running_projects=1, max_project_workers=1),
        workers=[],
    )
    loop._dispatch()
    status[0] = "completed"
    loop._dispatch()
    assert len(loop.manager.calls) == 4


def test_decide_does_not_self_trigger_on_newly_created_open_steps(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="origin", description="initial fact")],
        steps=[],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
        findings=[],
    )
    loop = _loop(project, task_type="decide")

    # Initial Decide runs because no open steps exist.
    loop._dispatch()
    assert loop.client.decide_claims == 1
    next(iter(loop.futures)).set_result("success")
    loop._reap()

    # Decide created s001 and a worker immediately claimed it (dispatchable is empty).
    project.steps.append(SimpleNamespace(
        id="s001", to=None, abandoned=False, worker="execute-worker", priority=1,
        created_at="2026-01-01T00:00:01Z", failure_count=None, failure_reason=None,
    ))
    loop._dispatch()
    assert loop.client.decide_claims == 1

    # Once s001 concludes with a real Fact, Decide triggers once again.
    project.steps[0].to = "f001"
    project.facts.append(SimpleNamespace(id="f001", description="real observation"))
    loop._dispatch()
    assert loop.client.decide_claims == 2


def test_abandoned_step_cancels_running_execute_task() -> None:
    project = _project()
    project.steps[0].worker = "execute-worker"
    project.steps[0].abandoned = True
    loop = _loop(project, task_type="execute")
    cancellation = TaskCancellation()
    future: Future[str] = Future()
    loop.futures[future] = RunningTask(
        "project-1", "execute", "execute-worker", cancellation, step_id="s001",
    )

    loop._dispatch()

    assert cancellation.is_cancelled is True
    assert cancellation.reason == "step abandoned"


def test_info_finding_and_other_capability_do_not_trigger_early_decide(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.findings = [SimpleNamespace(id="v001", severity="info")]
    loop = _loop(project, task_type="decide")
    loop.client.list_capabilities = lambda pid: [SimpleNamespace(id="c001", type="other")]

    loop._dispatch()
    assert loop.client.decide_claims == 0

    project.findings.append(SimpleNamespace(id="v002", severity="high"))
    loop._dispatch()
    assert loop.client.decide_claims == 1
