from __future__ import annotations

from collections import deque
from concurrent.futures import Future
from unittest.mock import patch

from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.scheduler.loop import DispatcherLoop, WorkerSelection
from cairn.server.models import ProjectDecide, ProjectMeta, ProjectSummary, Step

from conftest import (
    make_config,
    make_decision_identity,
    make_execute_identity,
    make_step,
    make_project,
)


def _summary(**changes) -> ProjectSummary:
    values = dict(
        id="proj_001", title="test", status="active", bootstrap_enabled=True,
        created_at="2026-01-01T00:00:00Z", decide=None,
        fact_count=1, intent_count=0, working_intent_count=0, unclaimed_intent_count=0,
        step_count=0, working_step_count=0, unclaimed_step_count=0,
        goal_count=1, finding_count=0, hint_count=0,
        knowledge_revision=0, acknowledged_knowledge_revision=0,
        planning_revision=0, event_seq=0, acknowledged_decision_event_seq=0,
        decide_generation=1, decision_event_pending=False,
    )
    values.update(changes)
    return ProjectSummary(**values)


def test_decision_trigger_uses_durable_initial_knowledge_and_relevant_event_state() -> None:
    assert DispatcherLoop._decision_trigger(_summary(decide_generation=0)) == "initial"
    assert DispatcherLoop._decision_trigger(
        _summary(knowledge_revision=2, acknowledged_knowledge_revision=1)
    ) == "knowledge"
    assert DispatcherLoop._decision_trigger(
        _summary(event_seq=3, acknowledged_decision_event_seq=2, decision_event_pending=True)
    ) == "event"
    assert DispatcherLoop._decision_trigger(
        _summary(event_seq=3, acknowledged_decision_event_seq=2, decision_event_pending=False)
    ) is None


def test_refresh_runtime_projects_discards_active_and_changed_cleanup_markers() -> None:
    config = make_config()
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.runtime_project_ids = {"proj_001", "proj_002"}
    loop._inactive_cleanup_done = {"proj_001": "completed", "proj_003": "completed"}

    from cairn.server.models import ProjectSummary
    summaries = [
        ProjectSummary(
            id="proj_001", title="a", status="active", bootstrap_enabled=True,
            created_at="2026-01-01T00:00:00Z", decide=None,
            fact_count=1, intent_count=0, working_intent_count=0, unclaimed_intent_count=0,
            step_count=0, working_step_count=0, unclaimed_step_count=0,
            goal_count=1, finding_count=0, hint_count=0,
        ),
        ProjectSummary(
            id="proj_002", title="b", status="stopped", bootstrap_enabled=True,
            created_at="2026-01-01T00:00:00Z", decide=None,
            fact_count=1, intent_count=0, working_intent_count=0, unclaimed_intent_count=0,
            step_count=0, working_step_count=0, unclaimed_step_count=0,
            goal_count=1, finding_count=0, hint_count=0,
        ),
    ]

    loop._refresh_runtime_projects(summaries)
    assert loop.runtime_project_ids == {"proj_001"}
    assert loop._inactive_cleanup_done == {}


def test_choose_worker_prefers_priority_then_lower_running_count() -> None:
    from cairn.dispatcher.scheduler.worker_select import choose_worker
    from cairn.dispatcher.config import WorkerConfig

    workers = [
        WorkerConfig(name="w1", type="mock", task_types=["decide"], max_running=2, priority=10),
        WorkerConfig(name="w2", type="mock", task_types=["decide"], max_running=2, priority=0),
        WorkerConfig(name="w3", type="mock", task_types=["decide"], max_running=2, priority=0),
    ]
    counts = {"w2": 1, "w3": 0}

    ordered = choose_worker(workers, counts)
    # w2 (priority 0, busy) should come after w3 (priority 0, idle)
    assert ordered[0].name == "w3"


def test_knowledge_due_precedes_existing_unclaimed_execute_step() -> None:
    summary = _summary(
        knowledge_revision=2,
        acknowledged_knowledge_revision=1,
        step_count=1,
        unclaimed_step_count=1,
    )
    assert DispatcherLoop._decision_trigger(summary) == "knowledge"


def test_dispatch_execute_refuses_malformed_claim_identity_without_submitting() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = None
    loop._clear_log_state = lambda _scope: None
    loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
        worker=loop.config.workers[0],
        blocked_busy=[],
        blocked_unhealthy=[],
        blocked_rejected=[],
        blocked_failed=[],
        blocked_task_type=[],
    )
    loop.client = type(
        "Client",
        (),
        {"claim_step": lambda _self, *_args: ApiResult(200, {}, headers={})},
    )()
    loop.executor = type(
        "Executor",
        (),
        {"submit": lambda _self, *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("malformed claim must not submit")
        )},
    )()
    project = make_project(steps=[make_step()])

    assert loop._dispatch_execute(project, "graph", project.steps[0]) is False


def test_active_decide_lease_blocks_new_execute_claims() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    project = make_project(steps=[make_step()])
    project.steps[0].worker = None
    project.project.decide = ProjectDecide(
        worker="decider",
        trigger="new_facts",
        started_at="2026-01-01T00:00:03Z",
        last_heartbeat_at="2026-01-01T00:00:03Z",
    )
    loop.client = type("Client", (), {"get_project": lambda _self, _id: project})()
    loop.container_manager = type("Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"})()
    loop._dispatch_execute = lambda *_args: (_ for _ in ()).throw(AssertionError("must not dispatch execute"))

    summary = ProjectSummary(
        id="proj_001", title="test", status="active", bootstrap_enabled=True,
        created_at="2026-01-01T00:00:00Z", decide=project.project.decide,
        fact_count=2, intent_count=1, working_intent_count=0, unclaimed_intent_count=1,
        step_count=1, working_step_count=0, unclaimed_step_count=1,
        goal_count=1, finding_count=0, hint_count=1,
    )

    assert loop._try_dispatch_project(summary) is False

def test_cancel_inactive_tasks_marks_stopped_and_deleted_projects() -> None:
    config = make_config()
    loop = DispatcherLoop.__new__(DispatcherLoop)
    from cairn.dispatcher.models import RunningTask
    from cairn.dispatcher.runtime.cancellation import TaskCancellation

    task1 = RunningTask(
        "proj_001", "decide", "w1", TaskCancellation(),
        execution_identity=make_decision_identity(), release_key="decision-release-key",
    )
    task2 = RunningTask(
        "proj_002",
        "execute",
        "w2",
        TaskCancellation(),
        execution_identity=make_execute_identity(),
        release_key="release-key",
        step_id="s001",
    )
    loop.futures = {0: task1, 1: task2}  # type: ignore

    from cairn.server.models import ProjectSummary
    summaries = [
        ProjectSummary(
            id="proj_001", title="a", status="stopped", bootstrap_enabled=True,
            created_at="2026-01-01T00:00:00Z", decide=None,
            fact_count=1, intent_count=0, working_intent_count=0, unclaimed_intent_count=0,
            step_count=0, working_step_count=0, unclaimed_step_count=0,
            goal_count=1, finding_count=0, hint_count=0,
        ),
        ProjectSummary(
            id="proj_002", title="b", status="active", bootstrap_enabled=True,
            created_at="2026-01-01T00:00:00Z", decide=None,
            fact_count=1, intent_count=0, working_intent_count=0, unclaimed_intent_count=0,
            step_count=0, working_step_count=0, unclaimed_step_count=0,
            goal_count=1, finding_count=0, hint_count=0,
        ),
    ]

    loop._cancel_inactive_tasks(summaries)
    assert task1.cancellation.reason == "stopped"
    assert task2.cancellation.reason is None


def test_runtime_event_reap_does_not_change_worker_or_project_accounting() -> None:
    from cairn.dispatcher.models import RunningTask

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.runtime_project_ids = {"occupied"}
    loop.worker_unhealthy_until = {"worker-a": 11.0}
    loop.worker_rejected_until = {("p", "execute", "worker-a"): 12.0}
    loop.worker_failed_until = {("p", "execute", "worker-a"): 13.0}
    loop.worker_failure_counts = {("p", "execute", "worker-a"): 2}
    loop.task_history = deque(maxlen=10)
    loop._log_state = {}
    futures: list[Future[str]] = []
    for outcome in ("failed", "unhealthy"):
        future: Future[str] = Future()
        future.set_result(outcome)
        futures.append(future)
        loop.futures = {
            future: RunningTask(
                "proj_001", "runtime_event", None, None, step_id="s001",
            )
        }
        loop._reap_futures()

    assert loop.runtime_project_ids == {"occupied"}
    assert loop.worker_unhealthy_until == {"worker-a": 11.0}
    assert loop.worker_rejected_until == {("p", "execute", "worker-a"): 12.0}
    assert loop.worker_failed_until == {("p", "execute", "worker-a"): 13.0}
    assert loop.worker_failure_counts == {("p", "execute", "worker-a"): 2}
    assert list(loop.task_history) == []
