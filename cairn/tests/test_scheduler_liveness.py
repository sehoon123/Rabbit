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
        self.step_updates: list[tuple] = []
        self.update_step_status = 200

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

    def update_step(self, project_id: str, step_id: str, **changes):
        self.step_updates.append((project_id, step_id, changes))
        return ApiResult(self.update_step_status)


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


def _add_steps(project, count: int, *, worker=None, start: int = 2):
    for idx in range(start, start + count):
        project.steps.append(SimpleNamespace(
            id=f"s{idx:03d}", to=None, abandoned=False, worker=worker, priority=1,
            created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
        ))
    return project


def _prime_seen_facts(loop, project, pid: str = "project-1"):
    """Simulate an already-baselined project (first-tick baseline already taken)."""
    loop._seen_fact_ids[pid] = {fact.id for fact in project.facts}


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
    loop._pending_decide_breakthrough = {}
    loop._pending_decide_requested = {}
    loop._pending_decide_stats = {}
    loop._pending_decide_routine_topup = {}
    loop._decide_cooldown_until = {}
    loop._decide_low_yield_streak = {}
    loop._decide_active_topup_until = {}
    loop._pending_decide_rev = {}
    loop._last_decide_end = {}
    loop._seen_fact_ids = {}
    loop._evidence_rev = {}
    loop._evidence_reviewed_rev = {}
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
    # Queue at LOW_WATER (3) keeps ordinary top-up quiet until starvation kicks in.
    project = _add_steps(_project(), 2)
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)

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
    project = _add_steps(_project(), 2)
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)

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


def test_low_water_top_up_dispatches_decide_with_claimable_step(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    # Level-triggered V1 top-up: queue (1) below LOW_WATER (3) with proposal
    # headroom fires a refill decide even while an unclaimed step is dispatchable.
    project = _project()
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._dispatch()
    assert loop.client.decide_claims == 1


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
    loop.config.runtime.max_project_workers = 2

    loop._dispatch()

    assert loop._decide_waiting["project-1"]["reason"] == "no_worker"
    assert loop.client.scheduler_states[-1]["decide_queue"][0]["project_id"] == "project-1"

    loop.config.workers.append(SimpleNamespace(
        name="decide-worker", enabled=True, task_types=["decide"], max_running=1, priority=0,
    ))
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
    _prime_seen_facts(loop, project)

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


def test_decide_self_trigger_blocked_by_cooldown(monkeypatch) -> None:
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

    # Initial Decide runs because no open steps exist (drain; no prior cooldown).
    loop._dispatch()
    assert loop.client.decide_claims == 1
    next(iter(loop.futures)).set_result("success")
    loop._reap()

    # Cooldown blocks an immediate refill while a claimed step exists.
    project.steps.append(SimpleNamespace(
        id="s001", to=None, abandoned=False, worker="execute-worker", priority=1,
        created_at="2026-01-01T00:00:01Z", failure_count=None, failure_reason=None,
    ))
    loop._dispatch()
    assert loop.client.decide_claims == 1

    # Even when the step concludes and the project drains, cooldown still blocks.
    project.steps[0].to = "f001"
    project.facts.append(SimpleNamespace(id="f001", description="real observation"))
    loop._dispatch()
    assert loop.client.decide_claims == 1

    # Once the cooldown expires, the drain re-triggers a decide.
    loop._decide_cooldown_until.clear()
    loop._dispatch()
    assert loop.client.decide_claims == 2


def test_zero_yield_while_step_in_flight_does_not_block_drain_after_completion(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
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
    _prime_seen_facts(loop, project)
    project.steps.append(SimpleNamespace(
        id="s001", to=None, abandoned=False, worker="execute-worker", priority=1,
        created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
    ))

    loop._dispatch()  # top-up while an existing Step is in flight
    assert loop.client.decide_claims == 1
    loop._pending_decide_stats["project-1"]["created_steps"] = 0
    next(iter(loop.futures)).set_result("success")
    loop._reap()

    assert loop._decide_low_yield_streak.get("project-1", 0) == 0
    assert loop._decide_active_topup_until["project-1"] == 60.0
    assert "project-1" not in loop._decide_cooldown_until

    now[0] = 30.0
    loop._dispatch()  # active Step still in flight: top-up remains throttled
    assert loop.client.decide_claims == 1
    assert loop._decide_waiting["project-1"]["reason"] == "cooldown"

    project.steps[0].to = "f001"
    loop._dispatch()  # drain must bypass the active-Step throttle
    assert loop.client.decide_claims == 2
    loop._pending_decide_stats["project-1"]["created_steps"] = 0
    next(iter(loop.futures)).set_result("success")
    loop._reap()

    assert loop._decide_low_yield_streak["project-1"] == 1
    assert "project-1" not in loop._decide_active_topup_until
    assert loop._decide_cooldown_until["project-1"] == 150.0  # 30 + 120

    now[0] = 31.0
    loop._dispatch()
    assert loop.client.decide_claims == 2
    assert loop._decide_waiting["project-1"]["reason"] == "cooldown"


def test_routine_topup_does_not_overwrite_existing_normal_cooldown(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.steps[0].worker = "execute-worker"
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    pid = "project-1"

    loop._decide_low_yield_streak[pid] = 2
    loop._decide_cooldown_until[pid] = 240.0

    now[0] = 10.0
    loop._record_decide_completion(
        pid, 5, {"created_steps": 0}, routine_topup_while_active=True,
    )
    assert loop._decide_low_yield_streak[pid] == 2
    assert loop._decide_cooldown_until[pid] == 240.0
    assert loop._decide_active_topup_until[pid] == 70.0  # 10 + 60

    now[0] = 20.0
    loop._dispatch()
    assert loop.client.decide_claims == 0

    project.steps[0].to = "f001"  # drain bypasses only the active-topup throttle
    loop._dispatch()
    assert loop.client.decide_claims == 0
    assert loop._decide_waiting[pid]["reason"] == "cooldown"

    now[0] = 241.0
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_unmeasured_decide_completion_leaves_cooldowns_and_streak_untouched() -> None:
    loop = _loop(_project(), task_type="decide")
    pid = "project-1"
    loop._decide_low_yield_streak[pid] = 2
    loop._decide_cooldown_until[pid] = 240.0
    loop._decide_active_topup_until[pid] = 70.0

    loop._record_decide_completion(pid, requested=0, stats={"created_steps": 0})
    loop._record_decide_completion(
        pid, requested=5, stats=None, routine_topup_while_active=True,
    )
    loop._record_decide_completion(
        pid, requested=5, stats={"created_steps": "bad"},
        routine_topup_while_active=True,
    )
    loop._record_decide_completion(
        pid, requested=5, stats={"created_steps": True},
        routine_topup_while_active=True,
    )

    assert loop._decide_low_yield_streak[pid] == 2
    assert loop._decide_cooldown_until[pid] == 240.0
    assert loop._decide_active_topup_until[pid] == 70.0


def test_routine_topup_with_created_steps_clears_throttle_and_resets_streak(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    loop = _loop(_project(), task_type="decide")
    pid = "project-1"
    loop._decide_low_yield_streak[pid] = 3
    loop._decide_active_topup_until[pid] = 70.0
    loop._decide_cooldown_until[pid] = 999.0

    loop._record_decide_completion(
        pid, 5, {"created_steps": 1}, routine_topup_while_active=True,
    )

    assert loop._decide_low_yield_streak[pid] == 0
    assert pid not in loop._decide_active_topup_until
    assert loop._decide_cooldown_until[pid] == 60.0


def test_clear_project_state_clears_routine_topup_and_active_throttle() -> None:
    loop = _loop(_project(), task_type="decide")
    pid = "project-1"
    loop._pending_decide_routine_topup = {pid: True}
    loop._decide_active_topup_until = {pid: 60.0}
    loop._decide_cooldown_until[pid] = 100.0

    loop._clear_project_state(pid)

    assert pid not in loop._pending_decide_routine_topup
    assert pid not in loop._decide_active_topup_until
    assert pid not in loop._decide_cooldown_until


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
    project = _add_steps(_project(), 2)  # queue at LOW_WATER -> top-up quiet
    project.findings = [SimpleNamespace(id="v001", severity="info")]
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop.client.list_capabilities = lambda pid: [SimpleNamespace(id="c001", type="other")]

    loop._dispatch()
    assert loop.client.decide_claims == 0

    project.findings.append(SimpleNamespace(id="v002", severity="high"))
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_capacity_snapshot_matches_old_worker_capacity_anchors() -> None:
    from cairn.dispatcher.config import RuntimeConfig, WorkerConfig

    workers = [
        WorkerConfig(
            name=f"w{i}", type="pi", enabled=True,
            task_types=["decide", "execute"], max_running=1, priority=i, env={},
        )
        for i in range(1, 13)
    ]
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(
        runtime=RuntimeConfig(
            max_workers=12, max_project_workers=8, max_running_projects=4,
            interval=3, execution="local", prompt_group="default",
        ),
        workers=workers,
    )
    loop.futures = {}

    def step(sid, worker=None):
        return SimpleNamespace(id=sid, worker=worker)

    def snap(open_steps, dispatchable=(), **kwargs):
        return loop._capacity_snapshot("proj_a", open_steps=open_steps, dispatchable=dispatchable, **kwargs)

    # Anchor 2 (old test): 5 running futures + 5 matching claimed steps + 1 queued,
    # reserved decide worker w6 -> old (2, 8).
    for idx in range(1, 6):
        loop.futures[f"f{idx}"] = RunningTask("proj_a", "execute", f"w{idx}", TaskCancellation(), step_id=f"s00{idx}")
    open_steps = [step(f"s00{idx}", worker=f"w{idx}") for idx in range(1, 6)]
    s = snap(open_steps, dispatchable=[step("s006")], reserved_worker_name="w6")
    assert (s.proposal_headroom, s.report_total) == (6, 8)
    assert s.occupied == 5 and s.claimed == 5 and s.unmatched_claimed == 0

    # Anchor 3 (old test): server-claimed only (post-restart), 7 claimed + 1 queued,
    # reserved w1 -> old (0, 8). Union keeps unmatched claims occupied.
    loop.futures = {}
    open_steps = [step(f"s00{idx}", worker="other") for idx in range(1, 8)]
    s = snap(open_steps, dispatchable=[step("s008")], reserved_worker_name="w1")
    assert (s.proposal_headroom, s.report_total) == (4, 8)
    assert s.occupied == 7 and s.unmatched_claimed == 7

    # Anchor 4 (old test): multi-project contention, global idle tighter than project.
    for idx in range(1, 10):
        loop.futures[f"other{idx}"] = RunningTask("proj_b", "execute", f"w{idx}", TaskCancellation(), step_id=f"t00{idx}")
    s = snap([], reserved_worker_name="w10")
    assert (s.proposal_headroom, s.report_total) == (12, 8)

    # Union correction: running {s1,s2}, claimed {s2,s3} -> occupied 3 (old MAX said 2).
    loop.futures = {
        "f1": RunningTask("proj_a", "execute", "w1", TaskCancellation(), step_id="s1"),
        "f2": RunningTask("proj_a", "execute", "w2", TaskCancellation(), step_id="s2"),
    }
    s = snap([step("s2", worker="w2"), step("s3", worker="w3")])
    assert s.occupied == 3 and s.unmatched_claimed == 1 and s.running == 2

    # Ceiling separation: global_total < project_limit -> free uses raw project_limit.
    loop.config.runtime.max_workers = 2
    loop.futures = {}
    s = snap([step("s1", worker="w1")])
    assert s.report_total == 2 and s.free == 2 and s.project_limit == 8
    assert s.proposal_headroom == 11  # quota 8 + buffer 4 - occupied 1 - queued 0

    # Phase 1 lane: running decide is informational only and does not reduce
    # execute admission (occupied excludes decide tasks).
    loop.config.runtime.max_workers = 12
    loop.futures = {
        "d1": RunningTask("proj_a", "decide", "w1", TaskCancellation()),
        "e1": RunningTask("proj_a", "execute", "w2", TaskCancellation(), step_id="s1"),
    }
    s = snap([step("s1", worker="w2")])
    assert s.running_decide == 1 and s.occupied == 1
    assert s.free == 7  # 8 workers - 1 occupied execute; decide does not consume the quota

    # Dedicated-lane config anchor: 12 execute workers + 1 decide-only worker,
    # max_workers=13. All execute workers busy (worker_idle 0) -> free 0, and a
    # running decide leaves execute capacity unchanged; report stays 'of 8'.
    lane_workers = [
        SimpleNamespace(
            name=f"execute-{i}", enabled=True, task_types=["execute"], max_running=1, priority=i,
        )
        for i in range(1, 13)
    ] + [
        SimpleNamespace(
            name="decide-1", enabled=True, task_types=["decide"], max_running=1, priority=0,
        )
    ]
    loop.config = SimpleNamespace(
        runtime=SimpleNamespace(
            max_workers=13, max_project_workers=8, max_running_projects=4,
            interval=3, execution="local", prompt_group="default",
        ),
        workers=lane_workers,
    )
    loop.futures = {
        f"x{i}": RunningTask("proj_a", "execute", f"execute-{i}", TaskCancellation(), step_id=f"xs{i}")
        for i in range(1, 13)
    }
    s = snap([])
    assert s.report_total == 8 and s.free == 0 and s.occupied == 12
    assert s.proposal_headroom == 0  # 8 + 4 - 12 - 0 (over-subscribed anchor)
    del loop.futures["x12"]
    loop.futures["d1"] = RunningTask("proj_a", "decide", "decide-1", TaskCancellation())
    s = snap([])
    assert s.running_decide == 1 and s.free == 0 and s.report_total == 8  # 11 executes, quota 8 full
    assert s.proposal_headroom == 1  # 8 + 4 - 11 - 0


def test_execute_dispatch_respects_project_limit_within_one_cycle(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_execute_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[
            SimpleNamespace(
                id=f"s00{idx}", to=None, abandoned=False, worker=None, priority=1,
                created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
            )
            for idx in range(1, 4)
        ],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )
    loop = _loop(project, task_type="execute")
    loop.config.runtime.max_workers = 12
    loop.config.runtime.max_project_workers = 2
    loop.config.workers = [
        SimpleNamespace(
            name=f"execute-worker-{idx}", enabled=True, task_types=["execute"],
            max_running=1, priority=idx,
        )
        for idx in range(1, 4)
    ]

    loop._dispatch()

    # 3 dispatchable steps, project limit 2 -> exactly 2 dispatched in one cycle.
    assert loop.client.step_claims == 2


def test_decide_blocked_by_project_slot_reports_no_project_slot(monkeypatch, caplog) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[
            SimpleNamespace(
                id=f"s00{idx}", to=None, abandoned=False, worker="other-worker", priority=1,
                created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
            )
            for idx in range(1, 3)
        ],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )
    loop = _loop(project, task_type="decide")
    loop.config.runtime.max_workers = 4
    loop.config.runtime.max_running_projects = 1
    # Another running project fills the max_running_projects budget -> decide
    # waits with no_project_slot. (Execute occupancy never blocks decide.)
    loop.futures["other"] = RunningTask(
        "other-project", "execute", "x-worker", TaskCancellation(), step_id="x1",
    )
    # A breakthrough capability bypasses the supply gate, then the running-project
    # admission check blocks decide with the dedicated reason.
    loop.client.list_capabilities = lambda project_id: [
        SimpleNamespace(id="cap1", type="credential")
    ]

    loop._dispatch()

    assert loop.client.decide_claims == 0
    assert loop._decide_waiting["project-1"]["reason"] == "no_project_slot"
    # The denial must complete the dispatch cycle cleanly (no masked NameError
    # from falling through to the decision-context build with execute_capacity unbound).
    assert not any("project dispatch failed" in record.message for record in caplog.records)


def test_top_up_suppressed_at_zero_proposal_headroom(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[
            SimpleNamespace(
                id=f"s00{idx}", to=None, abandoned=False, worker="other-worker", priority=1,
                created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
            )
            for idx in range(1, 5)
        ] + [SimpleNamespace(
            id="s005", to=None, abandoned=False, worker=None, priority=1,
            created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
        )],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )
    loop = _loop(project, task_type="decide")  # max_project_workers=1 -> limit + buffer = 5
    _prime_seen_facts(loop, project)
    loop.config.runtime.max_workers = 6

    # occupied 4 + ready queue 1 == limit(1) + buffer(4) -> headroom 0 -> no top-up.
    loop._dispatch()
    assert loop.client.decide_claims == 0

    # One claimed step concludes -> occupied 3 + queue 1 -> headroom 1 -> top-up fires.
    project.steps[0].to = "f001"
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_decide_runs_when_execute_quota_is_full(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[
            SimpleNamespace(
                id=f"s00{idx}", to=None, abandoned=False, worker="other-worker", priority=1,
                created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
            )
            for idx in range(1, 9)
        ],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )
    loop = _loop(project, task_type="decide")
    loop.config.runtime.max_workers = 13
    loop.config.runtime.max_project_workers = 8
    loop.config.workers = [
        SimpleNamespace(
            name=f"execute-{i}", enabled=True, task_types=["execute"], max_running=1, priority=i,
        )
        for i in range(1, 13)
    ] + [
        SimpleNamespace(
            name="decide-1", enabled=True, task_types=["decide"], max_running=1, priority=0,
        )
    ]
    # 8/8 claimed steps fill the project execute quota; a breakthrough capability
    # bypasses the supply gate and decide must still be admitted on its own lane.
    loop.client.list_capabilities = lambda project_id: [
        SimpleNamespace(id="cap1", type="credential")
    ]

    loop._dispatch()

    assert loop.client.decide_claims == 1


def test_running_decide_does_not_reduce_execute_quota(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_execute_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[
            SimpleNamespace(
                id=f"s00{idx}", to=None, abandoned=False, worker=("w" if idx <= 7 else None),
                priority=1, created_at="2026-01-01T00:00:00Z",
                failure_count=None, failure_reason=None,
            )
            for idx in range(1, 9)
        ],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )
    loop = _loop(project, task_type="execute")
    loop.config.runtime.max_workers = 13
    loop.config.runtime.max_project_workers = 8
    loop.config.workers = [
        SimpleNamespace(
            name=f"execute-{i}", enabled=True, task_types=["execute"], max_running=1, priority=i,
        )
        for i in range(1, 13)
    ] + [
        SimpleNamespace(
            name="decide-1", enabled=True, task_types=["decide"], max_running=1, priority=0,
        )
    ]
    for idx in range(1, 8):
        loop.futures[f"e{idx}"] = RunningTask(
            "project-1", "execute", f"execute-{idx}", TaskCancellation(), step_id=f"s00{idx}",
        )
    loop.futures["d1"] = RunningTask("project-1", "decide", "decide-1", TaskCancellation())

    loop._dispatch()

    # 7 executes + 1 running decide -> occupied 7 < project_limit 8: the 8th
    # execute is admitted because decide no longer consumes the execute quota.
    assert loop.client.step_claims == 1


def _lane_workers():
    return [
        SimpleNamespace(
            name=f"execute-{i}", enabled=True, task_types=["execute"], max_running=1, priority=i,
        )
        for i in range(1, 13)
    ] + [
        SimpleNamespace(
            name="decide-1", enabled=True, task_types=["decide"], max_running=1, priority=0,
        )
    ]


def test_decide_fits_last_global_slot_with_twelve_executes_running(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[
            SimpleNamespace(
                id=f"s00{idx}", to=None, abandoned=False, worker="other-worker", priority=1,
                created_at="2026-01-01T00:00:00Z", failure_count=None, failure_reason=None,
            )
            for idx in range(1, 13)
        ],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )
    loop = _loop(project, task_type="decide")
    loop.config.runtime.max_workers = 13
    loop.config.runtime.max_project_workers = 8
    loop.config.runtime.max_running_projects = 4
    loop.config.workers = _lane_workers()
    for idx in range(1, 13):
        loop.futures[f"e{idx}"] = RunningTask(
            "project-1", "execute", f"execute-{idx}", TaskCancellation(), step_id=f"s00{idx}",
        )
    loop.client.list_capabilities = lambda project_id: [
        SimpleNamespace(id="cap1", type="credential")
    ]

    loop._dispatch()

    # 12 executes occupy the execute lane; the 13th global slot belongs to the
    # dedicated decide lane -> decide admitted.
    assert loop.client.decide_claims == 1
    assert loop.client.step_claims == 0
    assert len(loop.futures) == 13


def test_no_global_slot_at_thirteen_futures_blocks_decide(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )
    loop = _loop(project, task_type="decide")
    loop.config.runtime.max_workers = 13
    loop.config.runtime.max_project_workers = 8
    loop.config.runtime.max_running_projects = 4
    loop.config.workers = _lane_workers()
    # 13 futures intentionally exceed the 12 execute workers: the test exercises
    # the global max_workers capacity gate (capacity == 0), not lane routing.
    for idx in range(1, 14):
        loop.futures[f"e{idx}"] = RunningTask(
            "project-1", "execute", f"execute-{idx}", TaskCancellation(), step_id=f"s00{idx}",
        )

    loop._dispatch()

    assert loop.client.decide_claims == 0
    assert loop._decide_waiting["project-1"]["reason"] == "no_worker"


def test_busy_decide_lane_reports_no_worker(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[SimpleNamespace(id="f001", description="initial fact")],
        steps=[],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
    )
    loop = _loop(project, task_type="decide")
    loop.config.runtime.max_workers = 13
    loop.config.runtime.max_project_workers = 8
    loop.config.runtime.max_running_projects = 2
    loop.config.workers = _lane_workers()
    # Another project holds the single dedicated decide worker.
    loop.futures["d_other"] = RunningTask(
        "other-project", "decide", "decide-1", TaskCancellation(),
    )

    loop._dispatch()

    assert loop.client.decide_claims == 0
    assert loop._decide_waiting["project-1"]["reason"] == "no_worker"


def test_top_up_waits_on_cooldown_and_breakthrough_bypasses(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._decide_cooldown_until["project-1"] = 100.0

    loop._dispatch()
    assert loop.client.decide_claims == 0
    assert loop._decide_waiting["project-1"]["reason"] == "cooldown"

    # Breakthrough bypasses the post-completion cooldown.
    project.facts.append(SimpleNamespace(id="f002", description="proof", test_result="supported"))
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_low_yield_streak_escalates_and_resets_on_healthy(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    loop = _loop(_project(), task_type="decide")
    pid = "project-1"

    loop._record_decide_completion(pid, requested=5, stats={"created_steps": 1})
    assert loop._decide_low_yield_streak[pid] == 0
    assert loop._decide_cooldown_until[pid] == 60.0

    loop._record_decide_completion(pid, requested=5, stats={"created_steps": 0})
    assert loop._decide_low_yield_streak[pid] == 1
    assert loop._decide_cooldown_until[pid] == 120.0

    now[0] = 100.0
    loop._record_decide_completion(pid, requested=5, stats={"created_steps": 0})
    assert loop._decide_low_yield_streak[pid] == 2
    assert loop._decide_cooldown_until[pid] == 340.0  # 100 + 240

    loop._record_decide_completion(pid, requested=5, stats={"created_steps": 0})
    assert loop._decide_low_yield_streak[pid] == 3
    assert loop._decide_cooldown_until[pid] == 580.0  # 100 + 480

    loop._record_decide_completion(pid, requested=5, stats={"created_steps": 0})
    assert loop._decide_low_yield_streak[pid] == 4
    assert loop._decide_cooldown_until[pid] == 1000.0  # 100 + 900

    loop._record_decide_completion(pid, requested=5, stats={"created_steps": 0})
    assert loop._decide_low_yield_streak[pid] == 4  # capped
    assert loop._decide_cooldown_until[pid] == 1000.0

    # Zero-request completion is review-only: streak and existing cooldown untouched.
    now[0] = 200.0
    loop._record_decide_completion(pid, requested=0, stats={"created_steps": 0})
    assert loop._decide_low_yield_streak[pid] == 4
    assert loop._decide_cooldown_until[pid] == 1000.0

    # Any positive creation (even a single step) is healthy and resets the streak.
    loop._record_decide_completion(pid, requested=5, stats={"created_steps": 1})
    assert loop._decide_low_yield_streak[pid] == 0
    assert loop._decide_cooldown_until[pid] == 260.0  # 200 + 60


def test_reap_records_yield_and_sets_cooldown(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    loop = _loop(_project(), task_type="decide")

    loop._dispatch()
    assert loop.client.decide_claims == 1
    assert loop._pending_decide_requested["project-1"] == 4  # headroom 1+4-0-1
    loop._pending_decide_stats["project-1"]["created_steps"] = 0
    next(iter(loop.futures)).set_result("success")
    loop._reap()

    assert loop._decide_low_yield_streak["project-1"] == 1
    assert loop._decide_cooldown_until["project-1"] == 120.0


def test_drain_zero_yield_does_not_refire_within_cooldown(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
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

    loop._dispatch()  # drain -> fires immediately (no prior cooldown)
    assert loop.client.decide_claims == 1
    loop._pending_decide_stats["project-1"]["created_steps"] = 0
    next(iter(loop.futures)).set_result("success")
    loop._reap()

    now[0] = 60.0
    loop._dispatch()  # still within the 120s escalated cooldown
    assert loop.client.decide_claims == 1
    assert loop._decide_waiting["project-1"]["reason"] == "cooldown"

    now[0] = 150.0
    loop._dispatch()  # after cooldown, drain retries
    assert loop.client.decide_claims == 2


def test_revalidation_abandons_unclaimed_step_with_missing_facts(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_execute_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.steps[0].from_ = ["f_missing"]
    loop = _loop(project, task_type="execute")

    loop._dispatch()

    assert project.steps[0].abandoned is True
    assert loop.client.step_updates == [
        ("project-1", "s001", {"abandoned": True, "if_unclaimed": True}),
    ]
    assert loop.client.step_claims == 0


def test_revalidation_patch_failure_still_excludes_step(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_execute_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.steps[0].from_ = ["f_missing"]
    loop = _loop(project, task_type="execute")
    loop.client.update_step_status = 500

    loop._dispatch()

    assert project.steps[0].abandoned is True
    assert loop.client.step_claims == 0
    assert len(loop.client.step_updates) == 1


def test_evidence_review_triggers_with_full_queue(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 2)  # queue at LOW_WATER (3) -> top-up quiet
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)

    loop._dispatch()  # baseline fact set observed
    assert loop.client.decide_claims == 0

    project.facts.append(SimpleNamespace(id="f002", description="new observation", kind="observation"))
    now[0] = 31.0
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_evidence_review_floor_and_success_consumption(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 2)
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._dispatch()  # baseline

    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 1
    next(iter(loop.futures)).set_result("success")
    now[0] = 101.0
    loop._reap()
    assert loop._evidence_reviewed_rev["project-1"] == 1

    # Success consumed the snapshot revision: same evidence does not re-fire.
    loop._dispatch()
    assert loop.client.decide_claims == 1

    # New evidence: the 30s floor from the last decide completion blocks early review.
    project.facts.append(SimpleNamespace(id="f003", description="obs2", kind="observation"))
    now[0] = 110.0
    loop._dispatch()
    assert loop.client.decide_claims == 1
    now[0] = 132.0
    loop._dispatch()
    assert loop.client.decide_claims == 2


def test_execution_error_fact_does_not_trigger_evidence_review(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 2)
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._dispatch()  # baseline

    project.facts.append(SimpleNamespace(id="f002", description="boom", kind="execution_error"))
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 0

    # Real evidence in the same tick as an execution_error still bumps the revision.
    project.facts.append(SimpleNamespace(id="f003", description="real obs", kind="observation"))
    now[0] = 130.0
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_evidence_arriving_during_decide_stays_pending(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 2)
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._dispatch()  # baseline

    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 1
    # Evidence arrives while the decide is in flight: not covered by its snapshot.
    project.facts.append(SimpleNamespace(id="f003", description="obs2", kind="observation"))
    now[0] = 150.0
    loop._dispatch()  # tick observes f003 -> rev 2, but decide is in flight (no new claim)
    assert loop.client.decide_claims == 1
    assert loop._evidence_rev["project-1"] == 2
    next(iter(loop.futures)).set_result("success")
    loop._reap()
    assert loop._evidence_reviewed_rev["project-1"] == 1  # snapshot rev only, not 2

    now[0] = 200.0
    loop._dispatch()
    assert loop.client.decide_claims == 2


def test_evidence_review_requires_queued_step(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 4)
    for step in project.steps:
        step.worker = "other-worker"  # all claimed -> no dispatchable queued step
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)

    loop._dispatch()  # baseline; top-up suppressed (occupied 5, headroom 0)
    assert loop.client.decide_claims == 0

    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 0


def test_evidence_review_fires_at_zero_proposal_headroom(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 4, worker="other-worker")
    loop = _loop(project, task_type="decide")  # s001 unclaimed, s002..s005 claimed
    _prime_seen_facts(loop, project)

    loop._dispatch()  # baseline: occupied 4 + queue 1 = 5 -> headroom 0, no top-up
    assert loop.client.decide_claims == 0

    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 1
    assert loop._pending_decide_requested["project-1"] == 0  # headroom 0 -> review-only
    next(iter(loop.futures)).set_result("success")
    loop._reap()
    # Review-only completion leaves the yield streak and cooldown untouched.
    assert "project-1" not in loop._decide_low_yield_streak
    assert "project-1" not in loop._decide_cooldown_until


def test_failed_evidence_review_does_not_consume_review(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 2)
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._dispatch()  # baseline

    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 1
    next(iter(loop.futures)).set_result("failed")
    loop._reap()
    assert "project-1" not in loop._evidence_reviewed_rev  # evidence remains unreviewed

    # After the failure backoff and the 30s floor, the same evidence retries.
    now[0] = 140.0
    loop._dispatch()
    assert loop.client.decide_claims == 2


def test_restart_with_backlog_forces_initial_review(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 2)  # queue at LOW_WATER
    loop = _loop(project, task_type="decide")  # fresh loop: no baseline seen yet

    loop._dispatch()  # first tick: pre-existing dispatchable backlog gets one review
    assert loop.client.decide_claims == 1
    next(iter(loop.futures)).set_result("success")
    loop._reap()
    assert loop._evidence_reviewed_rev["project-1"] == 1
    loop._dispatch()  # consumed: the same baseline does not re-fire
    assert loop.client.decide_claims == 1


def test_restart_without_backlog_reviews_when_work_becomes_dispatchable(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 4)
    for step in project.steps:
        step.worker = "other-worker"  # all claimed (e.g. dead predecessor's live lease)
    loop = _loop(project, task_type="decide")

    loop._dispatch()
    assert loop.client.decide_claims == 0  # no dispatchable backlog yet
    assert loop._evidence_rev.get("project-1", 0) == 1  # baseline stays unreviewed

    # Lease expires and a step becomes dispatchable: the unreviewed startup
    # baseline now triggers exactly one evidence review.
    project.steps[0].worker = None
    loop._dispatch()
    assert loop.client.decide_claims == 1
    next(iter(loop.futures)).set_result("success")
    loop._reap()
    assert loop._evidence_reviewed_rev["project-1"] == 1
    loop._dispatch()
    assert loop.client.decide_claims == 1  # consumed

    # A second lease-expiry cycle (another claimed step becomes dispatchable)
    # does NOT re-fire the consumed startup review.
    project.steps[1].worker = None
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_evidence_review_bypasses_cooldown_but_not_failure_backoff(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 2)
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._decide_cooldown_until["project-1"] = 10_000.0

    loop._dispatch()  # no new evidence, top-up quiet
    assert loop.client.decide_claims == 0

    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 31.0
    loop._dispatch()  # evidence review bypasses the yield cooldown
    assert loop.client.decide_claims == 1
    next(iter(loop.futures)).set_result("success")
    loop._reap()

    # New evidence while a failure backoff is active -> blocked by backoff (not bypassed).
    project.facts.append(SimpleNamespace(id="f003", description="obs2", kind="observation"))
    loop._decide_retry_at["project-1"] = 500.0
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 1
    assert loop._decide_waiting["project-1"]["reason"] == "backoff"

    now[0] = 501.0
    loop._dispatch()
    assert loop.client.decide_claims == 2


def test_empty_queue_evidence_review_fires_under_cooldown(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.steps[0].worker = "other-worker"  # claimed -> queue empty, live work exists
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._decide_cooldown_until["project-1"] = 10_000.0

    loop._dispatch()  # no fresh evidence: top-up waits on the cooldown
    assert loop.client.decide_claims == 0

    project.facts.append(SimpleNamespace(id="f002", description="neg obs", kind="negative_result"))
    now[0] = 31.0
    loop._dispatch()  # fresh evidence on an empty queue refills despite the cooldown
    assert loop.client.decide_claims == 1


def test_empty_queue_evidence_review_requires_active_work_and_headroom(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")

    # (a) Only retry-exhausted unclaimed steps: active_open_steps empty -> no evidence bypass.
    project = _project()
    project.steps[0].failure_count = 3
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._decide_cooldown_until["project-1"] = 10_000.0
    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 31.0
    loop._dispatch()
    assert loop.client.decide_claims == 0

    # (b) Claimed steps fill limit+buffer (headroom 0) -> no empty-queue review.
    now[0] = 0.0
    project2 = _add_steps(_project(), 4, worker="other-worker")
    project2.steps[0].worker = "other-worker"  # all 5 claimed -> headroom 1+4-5 = 0
    loop2 = _loop(project2, task_type="decide")
    _prime_seen_facts(loop2, project2)
    loop2._decide_cooldown_until["project-1"] = 10_000.0
    project2.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 31.0
    loop2._dispatch()
    assert loop2.client.decide_claims == 0


def test_zero_yield_blocks_empty_queue_evidence_until_cooldown_expires(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.steps[0].worker = "other-worker"
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)

    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 1
    loop._pending_decide_stats["project-1"]["created_steps"] = 0
    next(iter(loop.futures)).set_result("success")
    loop._reap()  # streak=1, cooldown = 100 + 120 = 220
    assert "project-1" not in loop._decide_active_topup_until

    project.facts.append(SimpleNamespace(id="f003", description="obs2", kind="observation"))
    now[0] = 140.0  # floor ok (40s), but the zero-yield breaker defers to cooldown
    loop._dispatch()
    assert loop.client.decide_claims == 1
    assert loop._decide_waiting["project-1"]["reason"] == "cooldown"

    now[0] = 221.0
    loop._dispatch()
    assert loop.client.decide_claims == 2


def test_queued_evidence_review_not_blocked_by_zero_yield_streak(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _add_steps(_project(), 2)  # queue at LOW_WATER -> top-up quiet
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._decide_low_yield_streak["project-1"] = 2
    loop._decide_cooldown_until["project-1"] = 10_000.0

    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))
    now[0] = 31.0
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_empty_queue_evidence_review_floor_boundary(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    project.steps[0].worker = "other-worker"
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._decide_cooldown_until["project-1"] = 10_000.0
    loop._last_decide_end["project-1"] = 100.0
    project.facts.append(SimpleNamespace(id="f002", description="obs", kind="observation"))

    now[0] = 129.0  # 29s after last decide end: floor blocks the empty-queue review
    loop._dispatch()
    assert loop.client.decide_claims == 0

    now[0] = 130.0  # exactly 30s: eligible
    loop._dispatch()
    assert loop.client.decide_claims == 1


def test_dispatch_passes_configured_prompt_group_to_decision_context(monkeypatch) -> None:
    captured: list[dict] = []

    def capture(*args, **kwargs):
        captured.append(kwargs)
        return "graph"

    monkeypatch.setattr(loop_module, "build_decision_context", capture)

    loop = _loop(_project(), task_type="decide")
    loop._dispatch()
    assert captured[-1]["prompt_group"] == "default"
    assert isinstance(captured[-1]["compacted_fact_ids"], set)

    v2_project = _project()
    loop_v2 = _loop(v2_project, task_type="decide")
    loop_v2.config.runtime.prompt_group = "v2"
    loop_v2._dispatch()
    assert captured[-1]["prompt_group"] == "v2"

    none_project = _project()
    loop_none = _loop(none_project, task_type="decide")
    loop_none.config.runtime.prompt_group = None
    loop_none._dispatch()
    assert captured[-1]["prompt_group"] is None



def test_decision_dispatch_has_no_strategic_review_hook(monkeypatch) -> None:
    captured: list[dict] = []

    def capture(*args, **kwargs):
        captured.append(kwargs)
        return "graph"

    monkeypatch.setattr(loop_module, "build_decision_context", capture)
    project = _project()
    project.attempts = [
        SimpleNamespace(
            id=f"n{i:03d}", description=f"Attempt {i}", kind="negative_result",
            test_result="not_observed", interim=False, created_at="2026-01-01T00:00:00Z",
        )
        for i in range(1, 9)
    ]
    loop = _loop(project, task_type="decide")
    loop.config.runtime.prompt_group = "v2"
    loop._dispatch()
    assert "strategic_review" not in captured[-1]
    assert not hasattr(loop, "_strategic_review_pending")

def test_finished_attempt_without_new_fact_still_dispatches_decide(monkeypatch) -> None:
    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    loop._dispatch()
    assert loop.client.decide_claims == 1  # baseline seed/dispatch
    _advance_decide_for_retry_test(loop)

    project.attempts = [
        SimpleNamespace(
            id="f_attempt", description="Attempt outcome", kind="negative_result",
            test_result="not_observed", created_at="2026-01-01T00:01:00Z",
        )
    ]
    project.steps[0].to = "f_attempt"
    now[0] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 2


def _advance_decide_for_retry_test(loop) -> None:
    future = next(iter(loop.futures))
    future.set_result("success")
    loop._reap()
    loop._decide_cooldown_until.clear()
    loop._decide_retry_at.clear()
