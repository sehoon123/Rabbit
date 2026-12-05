from __future__ import annotations

from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import SchedulingProjectDetail
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.server.models import ProjectSummary

from conftest import make_config, make_execute_identity, make_project, make_step


def _summary(**changes) -> ProjectSummary:
    values = dict(
        id="proj_001",
        title="test",
        status="active",
        bootstrap_enabled=True,
        created_at="2026-01-01T00:00:00Z",
        decide=None,
        fact_count=1,
        intent_count=0,
        working_intent_count=0,
        unclaimed_intent_count=0,
        step_count=0,
        working_step_count=0,
        unclaimed_step_count=0,
        goal_count=1,
        finding_count=0,
        hint_count=0,
        knowledge_revision=0,
        acknowledged_knowledge_revision=0,
        planning_revision=0,
        event_seq=0,
        acknowledged_decision_event_seq=0,
        decide_generation=1,
        decision_event_pending=False,
    )
    values.update(changes)
    return ProjectSummary(**values)


def test_dispatch_loop_fills_ten_execute_slots_in_one_pass() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    config = make_config()
    loop.config = config.model_copy(update={
        "runtime": config.runtime.model_copy(update={
            "max_workers": 10,
            "max_project_workers": 10,
        }),
        "workers": [config.workers[0].model_copy(update={"max_running": 10})],
    })
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.step_recovery = None
    loop.decision_recovery = None
    loop.runtime_project_ids = set()
    loop.project_cursor = 0
    steps = [
        make_step().model_copy(update={
            "id": f"s{index:03d}",
            "worker": None,
            "created_at": f"2026-01-01T00:00:{index:02d}Z",
        })
        for index in range(1, 11)
    ]
    project = make_project(steps=steps)
    generations = {step.id: 0 for step in steps}
    loop.client = SimpleNamespace(
        get_project_for_scheduling=lambda _project_id: SchedulingProjectDetail(
            project,
            10,
            0,
            (),
            None,
            generations,
            generations,
            True,
        ),
    )
    loop.container_manager = SimpleNamespace(
        container_name=lambda project_id: f"container-{project_id}",
    )
    dispatched: list[str] = []

    def start_execute(project_detail, _export, step, *, fresh_claim_allowed):
        assert fresh_claim_allowed is True
        dispatched.append(step.id)
        loop.futures[Future()] = RunningTask(
            project_detail.project.id,
            "execute",
            "test-worker",
            None,
            execution_identity=make_execute_identity(),
            release_key=f"release-{step.id}",
            step_id=step.id,
            intent_id=step.id,
        )
        loop.runtime_project_ids.add(project_detail.project.id)
        return True

    loop._dispatch_execute = start_execute

    loop._dispatch_available([_summary(
        step_count=10,
        unclaimed_step_count=10,
        reconciliation_required_count=0,
    )])

    assert dispatched == [step.id for step in steps]
    assert len(loop.futures) == 10


def test_step_journal_accepts_only_running_state_and_deletes_on_completion(tmp_path) -> None:
    store = StepRecoveryStore(tmp_path)
    record = {
        "project_id": "proj_001",
        "step_id": "s001",
        "status": "running",
        "execution_id": "execution-1",
        "project_epoch": 0,
        "generation": 1,
    }

    store.save(record)
    assert store.load("proj_001", "s001")["status"] == "running"
    with pytest.raises(ValueError, match="must be running"):
        store.save({**record, "status": "summary_pending"})
    assert store.delete("proj_001", "s001") is True
    assert store.load("proj_001", "s001") is None


def test_stale_running_journal_does_not_gate_fresh_dispatch(tmp_path) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.futures = {}
    loop.step_recovery = StepRecoveryStore(tmp_path)
    project = make_project(steps=[make_step()])
    step = project.steps[0]
    record = {
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "running",
        "instance": [project.project.created_at, step.created_at],
        "execution_id": "stale-execution",
        "project_epoch": 0,
        "generation": 1,
    }
    loop.step_recovery.save(record)

    assert loop._normalize_execute_recovery_epoch(project, step, record) is None
    assert loop.step_recovery.load(project.project.id, step.id) is None
