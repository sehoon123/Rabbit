from __future__ import annotations

from collections import deque
from dataclasses import replace
import hashlib
import logging
from concurrent.futures import Future
import time
from unittest.mock import patch

import pytest

from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.protocol.client import (
    ApiResult,
    DecisionClaim,
    ProjectEvidenceHistoryInvalid,
    ProjectEvidenceProjectionTooLarge,
    SchedulingProjectDetail,
    validate_scheduling_project_response,
)
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.scheduler.loop import DispatcherLoop, WorkerSelection
from cairn.server.models import DecisionState, ProjectDecide, ProjectMeta, ProjectSummary, Step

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
    if (
        "reconciliation_required_count" in changes
        and "reconciliation_required_step_ids" not in changes
    ):
        count = changes["reconciliation_required_count"]
        changes["reconciliation_required_step_ids"] = [
            f"s{index:03d}" for index in range(1, min(count, 64) + 1)
        ]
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


def test_reconciliation_only_emits_one_stable_attention_diagnostic(caplog) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop._log_state = {}
    summary = _summary(reconciliation_required_count=1)

    with caplog.at_level(logging.WARNING):
        loop._update_reconciliation_attention([summary])
        loop._update_reconciliation_attention([summary])

    records = [record for record in caplog.records if "needs_reconciliation" in record.message]
    assert len(records) == 1
    assert "count=1" in records[0].message
    assert len(loop._log_state) == 1


@pytest.mark.parametrize("legitimate_work", ["decision", "execute"])
def test_reconciliation_attention_waits_behind_legitimate_work(legitimate_work: str) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop._log_state = {}
    summary = _summary(
        reconciliation_required_count=1,
        event_seq=2 if legitimate_work == "decision" else 0,
        acknowledged_decision_event_seq=1 if legitimate_work == "decision" else 0,
        decision_event_pending=legitimate_work == "decision",
        step_count=2 if legitimate_work == "execute" else 1,
        unclaimed_step_count=1 if legitimate_work == "execute" else 0,
    )

    loop._update_reconciliation_attention([summary])
    assert loop._log_state == {}


def test_reconciliation_attention_precedes_saturated_project_admission(caplog) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.decision_recovery = None
    loop.step_recovery = None
    loop.runtime_project_ids = {"proj_002"}
    loop.project_cursor = 0
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    loop.client = type(
        "Client", (), {"get_project": lambda _self, _id: make_project()},
    )()
    quarantined = _summary(reconciliation_required_count=1)
    slot_holder = _summary(id="proj_002", title="slot holder")

    with caplog.at_level(logging.WARNING):
        loop._dispatch_available([quarantined, slot_holder])

    assert loop.runtime_project_ids == {"proj_002"}
    assert len([r for r in caplog.records if "needs_reconciliation" in r.message]) == 1
    assert "project:proj_001:needs_reconciliation" in loop._log_state


def test_reconciliation_attention_state_clears_on_zero_and_project_deletion() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop._log_state = {}

    loop._update_reconciliation_attention([_summary(reconciliation_required_count=1)])
    assert len(loop._log_state) == 1
    loop._update_reconciliation_attention([_summary()])
    assert loop._log_state == {}

    for index in range(5):
        loop._update_reconciliation_attention([
            _summary(
                id=f"proj_{index:03d}",
                reconciliation_required_count=1,
            ),
        ])
        assert len(loop._log_state) == 1
        loop._update_reconciliation_attention([])
        assert loop._log_state == {}


def test_count_only_quarantine_blocks_only_affected_project_and_warns(caplog) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.step_recovery = None
    loop.decision_recovery = None
    affected = make_project(steps=[make_step()])
    affected.steps[0].worker = None
    unaffected = make_project(steps=[make_step()])
    unaffected.project.id = "proj_002"
    unaffected.steps[0].worker = None
    projects = {"proj_001": affected, "proj_002": unaffected}
    loop.client = type(
        "Client", (), {
            "get_project": lambda _self, project_id: projects[project_id],
            "export_project": lambda _self, _project_id: "graph",
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    dispatched: list[str] = []
    loop._dispatch_execute = lambda project, *_args: dispatched.append(project.project.id) or True
    payload = _summary(
        reconciliation_required_count=1,
        reconciliation_required_step_ids=["s001"],
    ).model_dump(mode="json")
    payload.pop("reconciliation_required_step_ids")
    count_only = ProjectSummary.model_validate(payload)
    ordinary = _summary(id="proj_002", step_count=1, unclaimed_step_count=1)

    with caplog.at_level(logging.WARNING):
        loop._update_reconciliation_attention([count_only, ordinary])
        assert loop._try_dispatch_project(count_only) is False
        assert loop._try_dispatch_project(ordinary) is True

    assert not count_only.reconciliation_sample_complete
    assert dispatched == ["proj_002"]
    assert len([r for r in caplog.records if "needs_reconciliation" in r.message]) == 1


def test_headerless_scheduling_detail_blocks_only_affected_project_and_warns_once(
    caplog,
) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.step_recovery = None
    loop.decision_recovery = None
    affected = make_project(steps=[make_step()])
    affected.steps[0].worker = None
    ordinary = make_project(steps=[make_step()])
    ordinary.project.id = "proj_002"
    ordinary.steps[0].worker = None
    calls: list[str] = []

    class Client:
        @staticmethod
        def get_project_for_scheduling(project_id: str) -> SchedulingProjectDetail:
            calls.append(project_id)
            if project_id == "proj_001":
                return validate_scheduling_project_response(
                    affected.model_dump(mode="json", by_alias=True),
                    {},
                    project_id=project_id,
                )
            return SchedulingProjectDetail(ordinary, 1, 0, (), None)

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    loop.client = Client()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    dispatched: list[str] = []
    loop._dispatch_execute = lambda project, *_args: dispatched.append(project.project.id) or True
    affected_summary = _summary(reconciliation_required_count=1)
    ordinary_summary = _summary(
        id="proj_002", step_count=1, unclaimed_step_count=1,
        reconciliation_required_count=0,
    )

    with caplog.at_level(logging.WARNING):
        assert loop._try_dispatch_project(affected_summary) is False
        assert loop._try_dispatch_project(affected_summary) is False
        assert loop._try_dispatch_project(ordinary_summary) is True

    assert calls == ["proj_001", "proj_001", "proj_002"]
    assert dispatched == ["proj_002"]
    assert len([
        record for record in caplog.records
        if "scheduling metadata unavailable" in record.message
    ]) == 1


def test_partial_scheduling_metadata_caches_rejection_but_rereads_success(
    caplog,
) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.decision_recovery = None
    loop.runtime_project_ids = set()
    loop.project_cursor = 0
    affected = make_project(steps=[make_step()])
    affected.steps[0].worker = None
    ordinary = make_project(steps=[make_step()])
    ordinary.project.id = "proj_002"
    ordinary.steps[0].worker = None
    calls: list[str] = []

    class Client:
        @staticmethod
        def get_project_for_scheduling(project_id: str) -> SchedulingProjectDetail:
            calls.append(project_id)
            project = affected if project_id == "proj_001" else ordinary
            headers = {
                "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
                "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
                "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
            }
            if project_id == "proj_002":
                headers["X-Rabbit-Scheduling-Decision-Trigger"] = "none"
            return validate_scheduling_project_response(
                project.model_dump(mode="json", by_alias=True),
                headers,
                project_id=project_id,
            )

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    loop.client = Client()
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda *_args: None,
            "eligible": staticmethod(lambda _record: True),
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    dispatched: list[str] = []

    def dispatch_once(project, *_args) -> bool:
        if project.project.id in dispatched:
            return False
        dispatched.append(project.project.id)
        return True

    loop._dispatch_execute = dispatch_once

    with caplog.at_level(logging.WARNING):
        loop._dispatch_available([
            _summary(
                step_count=1, unclaimed_step_count=1, reconciliation_required_count=0,
            ),
            _summary(
                id="proj_002", step_count=1, unclaimed_step_count=1,
                reconciliation_required_count=0,
            ),
        ])

    assert calls.count("proj_001") == 1
    assert calls.count("proj_002") > 1
    assert dispatched == ["proj_002"]
    assert len([r for r in caplog.records if "scheduling_metadata_invalid" in r.message]) == 1


def test_scheduling_metadata_unavailable_is_owned_until_valid_read_or_deletion(caplog) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop._log_state = {}
    project = make_project()
    valid = False

    class Client:
        @staticmethod
        def get_project_for_scheduling(project_id: str) -> SchedulingProjectDetail:
            return validate_scheduling_project_response(
                project.model_dump(mode="json", by_alias=True),
                {
                    "X-Rabbit-Scheduling-Unclaimed-Step-Count": "0",
                    "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
                    "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
                    "X-Rabbit-Scheduling-Decision-Trigger": "none",
                } if valid else {},
                project_id=project_id,
            )

    loop.client = Client()
    summary = _summary(reconciliation_required_count=0)
    scope = "project:proj_001:scheduling_metadata_unavailable"

    with caplog.at_level(logging.WARNING):
        assert loop._project_scheduling_view(summary) is not None
        loop._clear_project_log_state(summary.id)
        assert scope in loop._log_state
        valid = True
        assert loop._project_scheduling_view(summary) is not None
        assert scope not in loop._log_state
        valid = False
        assert loop._project_scheduling_view(summary) is not None
        loop._update_reconciliation_attention([])

    assert scope not in loop._log_state
    assert len([
        record for record in caplog.records
        if "scheduling metadata unavailable" in record.message
    ]) == 2


def test_runtime_event_same_read_warns_and_retries_with_saturated_admission(caplog) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.decision_recovery = None
    loop.runtime_project_ids = {"proj_002"}
    loop.project_cursor = 0
    project = make_project(steps=[make_step()])
    project.steps[0].worker = None
    slot_project = make_project(steps=[])
    slot_project.project.id = "proj_002"
    record = {"status": "runtime_event_pending"}
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda _self, candidate, *_args: (
                record if candidate.project.id == "proj_001" else None
            ),
            "eligible": staticmethod(lambda _record: True),
        },
    )()
    scheduling = {
        "proj_001": SchedulingProjectDetail(project, 0, 1, ("s001",), None),
        "proj_002": SchedulingProjectDetail(slot_project, 0, 0, (), None),
    }
    loop.client = type(
        "Client", (), {
            "get_project_for_scheduling": lambda _self, project_id: scheduling[project_id],
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    submitted: list[Future[str]] = []

    class Executor:
        @staticmethod
        def submit(*_args):
            future: Future[str] = Future()
            submitted.append(future)
            return future

    loop.executor = Executor()
    stale = _summary(
        step_count=1, working_step_count=1, reconciliation_required_count=0,
    )
    current = _summary(step_count=1, reconciliation_required_count=1)
    slot_holder = _summary(id="proj_002", title="slot holder", reconciliation_required_count=0)

    with caplog.at_level(logging.WARNING):
        loop._dispatch_available([stale, slot_holder])
        submitted[0].set_result("pending")
        loop._reap_futures()
        loop._dispatch_available([current, slot_holder])

    assert len(submitted) == 2
    assert len([r for r in caplog.records if "needs_reconciliation" in r.message]) == 1
    assert "project:proj_001:needs_reconciliation" in loop._log_state


def test_diagnostic_trace_sweep_uses_separate_executor_without_authority_reads(
    tmp_path,
) -> None:
    from cairn.dispatcher.models import RunningTask
    from cairn.dispatcher.scheduler import loop as loop_module

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    identity = make_execute_identity()
    receipt_identity = make_decision_identity()
    authority_future: Future[str] = Future()
    receipt_future: Future[str] = Future()
    loop.futures = {
        authority_future: RunningTask(
            "proj_001",
            "execute",
            "test-worker",
            None,
            execution_identity=identity,
            release_key="release-key",
        ),
        receipt_future: RunningTask(
            "proj_002",
            "decision_receipt",
            None,
            None,
            execution_identity=receipt_identity,
            release_key="decision-release-key",
        ),
    }
    loop.step_recovery = type(
        "Store",
        (),
        {
            "root": tmp_path / "step-recovery",
            "for_step": lambda *_args: (_ for _ in ()).throw(
                AssertionError("diagnostics must not read authority checkpoints")
            ),
        },
    )()
    loop.decision_recovery = type(
        "DecisionStore",
        (),
        {
            "root": tmp_path / "decision-recovery",
            "for_decision": lambda *_args: (_ for _ in ()).throw(
                AssertionError("diagnostics must not read decision checkpoints")
            ),
        },
    )()
    loop._project_scheduling_view = lambda *_args: (_ for _ in ()).throw(
        AssertionError("diagnostics must not call the scheduling endpoint")
    )
    loop.client = object()
    loop.diagnostic_future = None
    loop.diagnostic_cursor = {"execute": "last-execute", "decide": "last-decide"}
    submitted = []

    class DiagnosticExecutor:
        @staticmethod
        def submit(*args):
            submitted.append(args)
            return Future()

    loop.diagnostic_executor = DiagnosticExecutor()
    loop._queue_execute_trace_sweep()

    assert submitted[0][0] is loop_module.run_diagnostic_trace_sweep
    assert submitted[0][1] is loop.client
    assert submitted[0][2] is loop.step_recovery
    assert submitted[0][3] is loop.decision_recovery
    assert submitted[0][4] == tuple(loop.config.workers)
    assert submitted[0][5] == frozenset({
        identity.execution_id,
        receipt_identity.execution_id,
    })
    assert submitted[0][6] == {
        "execute": "last-execute",
        "decide": "last-decide",
    }
    assert isinstance(loop.diagnostic_future, Future)
    assert list(loop.futures) == [authority_future, receipt_future]


def test_runtime_event_uncertain_retry_preserves_owned_warning_dedup(caplog) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._log_state = {}
    project = make_project(steps=[make_step()])
    record = {"status": "runtime_event_pending"}
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda _self, *_args: record,
            "eligible": staticmethod(lambda _record: True),
        },
    )()
    scheduling_reads = 0

    class Client:
        @staticmethod
        def get_project_for_scheduling(project_id: str) -> SchedulingProjectDetail:
            nonlocal scheduling_reads
            scheduling_reads += 1
            return validate_scheduling_project_response(
                project.model_dump(mode="json", by_alias=True), {}, project_id=project_id,
            )

    loop.client = Client()
    submitted: list[Future[str]] = []

    class Executor:
        @staticmethod
        def submit(*_args):
            future: Future[str] = Future()
            submitted.append(future)
            return future

    loop.executor = Executor()
    summary = _summary(reconciliation_required_count=1)

    with caplog.at_level(logging.WARNING):
        loop._update_reconciliation_attention([summary])
        assert loop._try_dispatch_runtime_event(summary) is True
        submitted[0].set_result("pending")
        loop._reap_futures()
        loop._update_reconciliation_attention([summary])
        assert loop._try_dispatch_runtime_event(summary) is True
        loop._update_reconciliation_attention([summary])

    assert scheduling_reads == 2
    assert len([r for r in caplog.records if "needs_reconciliation" in r.message]) == 1
    assert len([
        r for r in caplog.records if "scheduling metadata unavailable" in r.message
    ]) == 1
    assert "project:proj_001:needs_reconciliation" in loop._log_state
    assert "project:proj_001:scheduling_metadata_unavailable" in loop._log_state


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


def _summary_pending_recovery_record(project, step, *, project_epoch: int) -> dict:
    identity = make_execute_identity()
    worker = make_config().workers[0]
    return {
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "summary_pending",
        "instance": [project.project.created_at, step.created_at],
        "execution_id": identity.execution_id,
        "project_epoch": project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "submission_key": "old-submission",
        "release_key": "old-release",
        "commit_key": "old-commit",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "old-runtime",
        "claim_attempts": 1,
        "summary_attempts": 1,
        "commit_attempts": 0,
        "created_at": 1.0,
        "retry_after": 0,
        "session": "old-provider-session",
    }


def test_stopped_summary_recovery_prepares_terminal_and_cleanup_delivery(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.status = "stopped"
    project.project.project_epoch = 1
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        cleanup_event_key="cleanup-key",
        cleanup_confirmed=False,
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store

    prepared = loop._prepare_stopped_cleanup_recovery(project, record)

    assert prepared["status"] == "runtime_event_pending"
    assert prepared["post_event_status"] == "needs_attention"
    assert prepared["runtime_event_outcome"] == "failed"
    assert prepared["runtime_event"]["payload"]["outcome"] == "lost"
    assert prepared["cleanup_payload"]["supervisor_id"] == "windows-job-object-v1"
    assert store.load(project.project.id, step.id)["status"] == "runtime_event_pending"


def test_stopped_cleanup_recovery_preserves_backoff_and_definitive_block(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.status = "stopped"
    store = StepRecoveryStore(tmp_path / "recovery")
    cleanup = {
        "supervisor_id": "windows-job-object-v1",
        "processes_remaining": 0,
        "reaped": True,
        "pipes_drained": True,
        "note": "owned Job is empty",
    }
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="cleanup_event_pending",
        runtime_seq=1,
        runtime_terminal_recorded=True,
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_payload=cleanup,
        cleanup_event_key="cleanup-key",
        cleanup_event={
            "runtime_seq": 2,
            "type": "cleanup_confirmed",
            "payload": cleanup,
        },
        cleanup_post_event_status="needs_attention",
        retry_after=12345.0,
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store

    pending = loop._prepare_stopped_cleanup_recovery(project, record)
    assert pending["retry_after"] == 12345.0

    pending.update(
        status="needs_attention",
        reason="cleanup_event_rejected",
        cleanup_delivery_blocked=True,
        retry_after=0,
    )
    blocked = loop._prepare_stopped_cleanup_recovery(project, pending)
    assert blocked["status"] == "needs_attention"
    assert blocked["cleanup_delivery_blocked"] is True


def test_execute_recovery_refuses_epoch_that_did_not_cross_stop_and_resume(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 1
    store = StepRecoveryStore(tmp_path / "recovery")
    store.save(_summary_pending_recovery_record(project, step, project_epoch=0))
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._select_worker = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("stale recovery must be rejected before worker selection")
    )

    assert loop._dispatch_execute(project, "graph", step) is False
    record = store.for_step(project, step)
    assert record is not None
    assert record["status"] == "needs_attention"
    assert record["reason"] == "stale_project_epoch"


def test_execute_recovery_epoch_change_without_step_approval_stays_blocked(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 2
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(status="needs_attention", reason="cancelled")
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_step_generations = {project.project.id: {step.id: 2}}

    assert loop._step_ready(
        project.project.id, step.id, project=project, step=step,
    ) is False
    saved = store.load(project.project.id, step.id)
    assert saved is not None
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == "stale_project_epoch"


def test_execute_recovery_after_safe_resume_starts_fresh_claim(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 2
    store = StepRecoveryStore(tmp_path / "recovery")
    resumed_record = _summary_pending_recovery_record(project, step, project_epoch=0)
    resumed_record.update(
        status="needs_attention",
        runtime_seq=1,
        runtime_terminal_recorded=True,
        runtime_event={
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "payload": {"outcome": "cancelled", "exit_code": None, "reason": "project_stopped"},
        },
        post_event_status="needs_attention",
        runtime_event_outcome="cancelled",
        cleanup_confirmed=True,
        reason="cancelled",
        payload={"outcome_fact_id": "old-frozen-payload"},
    )
    store.save(resumed_record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_step_generations = {project.project.id: {step.id: 3}}
    worker = loop.config.workers[0]
    loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
        worker=worker,
        blocked_busy=[],
        blocked_unhealthy=[],
        blocked_rejected=[],
        blocked_failed=[],
        blocked_task_type=[],
    )
    new_identity = replace(make_execute_identity(), project_epoch=2, generation=3)
    loop.client = type(
        "Client",
        (),
        {
            "claim_step": lambda _self, *_args: ApiResult(
                200,
                {},
                headers=new_identity.request_headers()
                | {"X-Rabbit-Lease-Expires-At": new_identity.lease_expires_at},
            ),
        },
    )()
    submitted = []
    loop.executor = type(
        "Executor",
        (),
        {"submit": lambda _self, *args, **_kwargs: submitted.append(args) or Future()},
    )()
    loop.container_manager = object()
    loop.futures = {}
    loop.runtime_project_ids = set()
    loop._clear_log_state = lambda _scope: None
    loop._clear_project_log_state = lambda _project_id: None
    loop._tool_recovery_path = lambda *_args: None

    # This is the gate used by the normal unclaimed-Step comprehension, not
    # only the direct dispatch helper.
    assert loop._step_ready(
        project.project.id, step.id, project=project, step=step,
    ) is True
    assert loop._dispatch_execute(project, "graph", step) is True

    record = store.for_step(project, step)
    assert record is not None
    assert record["project_epoch"] == 2
    assert record["execution_id"] == new_identity.execution_id
    assert submitted
    archived = list((tmp_path / "recovery").glob("archived-*.json"))
    assert archived
    assert "old-frozen-payload" in archived[0].read_text()


def test_safe_resume_archive_reenters_normal_decision_admission(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 2
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="summary_pending",
        payload={"outcome_fact_id": "frozen-before-resume"},
    )
    store.save(record)

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop.decision_recovery = None
    loop.futures = {}
    loop._cleanup_pending = set()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    loop._project_running_task_count = lambda _project_id: 0
    loop._project_running_execute_steps = lambda _project_id: set()
    loop._project_has_running_decide = lambda _project_id: False
    loop._project_scheduling_view = lambda _summary: (project, None, True)
    loop._scheduling_step_generations = {project.project.id: {step.id: 3}}
    loop.client = type("Client", (), {})()
    loop._dispatch_execute = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("archived recovery must not claim from the receipt lane")
    )
    dispatched = []
    loop._dispatch_decision = lambda *_args, **_kwargs: dispatched.append("decision") or True
    summary = _summary(knowledge_revision=1, acknowledged_knowledge_revision=0)

    assert loop._try_dispatch_project(summary) is True
    assert dispatched == ["decision"]
    assert list((tmp_path / "recovery").glob("archived-*.json"))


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


def test_existing_execute_continuation_precedes_fresh_decision() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    step = make_step().model_copy(update={"generation": 1})
    project = make_project(steps=[step])
    record = {
        "status": "summary_pending",
        "execution_id": "00000000-0000-4000-8000-000000000001",
        "project_epoch": project.project.project_epoch,
        "generation": 1,
    }
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda _self, *_args: record,
            "eligible": staticmethod(lambda _record: True),
        },
    )()
    loop.decision_recovery = None
    loop.client = type(
        "Client", (), {
            "get_project": lambda _self, _id: project,
            "export_project": lambda _self, _id: "graph",
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    dispatched = []
    loop._dispatch_execute = lambda *_args: dispatched.append("execute") or True
    loop._dispatch_decision = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("fresh Decision must wait")
    )

    summary = _summary(
        knowledge_revision=1,
        acknowledged_knowledge_revision=0,
        step_count=1,
    )
    assert loop._try_dispatch_project(summary) is True
    assert dispatched == ["execute"]


def test_unreaped_local_decide_future_blocks_new_execute() -> None:
    from cairn.dispatcher.models import RunningTask

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop._cleanup_pending = set()
    future = Future()
    loop.futures = {
        future: RunningTask(
            "proj_001", "decide", "test-worker", None,
            execution_identity=make_decision_identity(), release_key="release-key",
        ),
    }
    project = make_project(steps=[make_step()])
    loop.step_recovery = None
    loop.decision_recovery = None
    loop.client = type("Client", (), {"get_project": lambda _self, _id: project})()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    loop._dispatch_execute = lambda *_args: (_ for _ in ()).throw(
        AssertionError("new Execute must wait for local Decide reap")
    )

    assert loop._try_dispatch_project(_summary(step_count=1, unclaimed_step_count=1)) is False


@pytest.mark.parametrize(
    ("recovery_status", "project_status"),
    [
        ("commit_pending", "completed"),
        ("authority_pending", "active"),
        ("authority_pending", "completed"),
    ],
)
def test_project_decision_receipt_or_authority_recovery_is_admitted_without_worker(
    recovery_status, project_status,
) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._log_state = {}
    identity = make_decision_identity()
    worker = loop.config.workers[0]
    record = {
        "status": recovery_status, "release_key": "release-key",
        "worker": worker.name,
        "worker_identity": (
            "removed-worker" if recovery_status == "authority_pending"
            else worker_identity(worker)
        ),
    }
    loop.decision_recovery = type(
        "Store", (), {
            "for_project": lambda _self, _summary: record,
            "eligible": staticmethod(lambda _record: True),
            "identity": staticmethod(lambda _record: identity),
        },
    )()
    submitted = []
    loop.executor = type(
        "Executor", (), {
            "submit": lambda _self, *args: submitted.append(args) or Future(),
        },
    )()
    loop.client = object()

    assert loop._try_dispatch_decision_receipt(_summary(status=project_status)) is True
    assert submitted[0][0].__name__ == "run_decision_receipt_recovery"
    assert next(iter(loop.futures.values())).worker_name == worker.name


def test_running_decision_cleanup_waits_for_domain_authority_recovery() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    identity = make_decision_identity()
    worker = loop.config.workers[0]
    record = {
        "status": "running",
        "release_key": "release-key",
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "cleanup_payload": {
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        "cleanup_event_key": "cleanup-key",
        "cleanup_confirmed": False,
        "cleanup_retry_after": 0,
    }
    loop.decision_recovery = type(
        "Store", (), {
            "for_project": lambda _self, _summary: record,
            "eligible": staticmethod(lambda _record: True),
            "identity": staticmethod(lambda _record: identity),
        },
    )()
    loop.executor = type(
        "Executor", (), {
            "submit": lambda _self, *_args: (_ for _ in ()).throw(
                AssertionError("cleanup receipt must wait for running recovery")
            ),
        },
    )()

    assert loop._try_dispatch_decision_receipt(_summary()) is False


def test_stopped_running_decision_queues_authority_check_outside_scheduler() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._log_state = {}
    identity = make_decision_identity()
    worker = loop.config.workers[0]
    record = {
        "status": "running",
        "release_key": "release-key",
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "cleanup_payload": {
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        "cleanup_event_key": "cleanup-key",
        "cleanup_confirmed": False,
        "cleanup_retry_after": 0,
    }
    saved = []
    loop.decision_recovery = type(
        "Store", (), {
            "for_project": lambda _self, _summary: record,
            "eligible": staticmethod(lambda _record: True),
            "identity": staticmethod(lambda _record: identity),
            "save": lambda _self, value: saved.append(dict(value)),
        },
    )()
    loop.client = type(
        "Client", (), {
            "get_decision_state": lambda _self, *_args: (_ for _ in ()).throw(
                AssertionError("authority I/O must run in the receipt executor")
            ),
        },
    )()
    submitted = []
    loop.executor = type(
        "Executor", (), {
            "submit": lambda _self, *args: submitted.append(args) or Future(),
        },
    )()

    assert loop._try_dispatch_decision_receipt(_summary(status="stopped")) is True
    assert saved[-1]["status"] == "authority_pending"
    assert saved[-1]["authority_context"] == "running"
    assert submitted[0][0].__name__ == "run_decision_receipt_recovery"
    assert submitted[0][3] is record


def test_stopped_decision_authority_backoff_prevents_receipt_submission() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    worker = loop.config.workers[0]
    record = {
        "status": "authority_pending",
        "release_key": "release-key",
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "cleanup_payload": {
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        "cleanup_event_key": "cleanup-key",
        "cleanup_confirmed": False,
        "cleanup_retry_after": 0,
        "retry_after": time.time() + 60,
    }
    loop.decision_recovery = type(
        "Store", (), {
            "for_project": lambda _self, _summary: record,
            "eligible": staticmethod(lambda _record: False),
        },
    )()
    loop.executor = type(
        "Executor", (), {
            "submit": lambda _self, *_args: (_ for _ in ()).throw(
                AssertionError("persisted authority backoff must gate submission")
            ),
        },
    )()

    assert loop._try_dispatch_decision_receipt(_summary(status="stopped")) is False


def test_fresh_decision_archives_non_publishable_cleanup_evidence() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    archived = []
    loop.decision_recovery = type(
        "Store", (), {
            "archive": lambda _self, project_id: archived.append(project_id) or True,
        },
    )()
    loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
        worker=None,
        blocked_busy=[],
        blocked_unhealthy=[],
        blocked_rejected=[],
        blocked_failed=[],
        blocked_task_type=[],
    )
    record = {
        "status": "done",
        "cleanup_observation": {
            "process_count": 1,
            "confirmed_count": 1,
            "supervisor_id": None,
        },
        "cleanup_confirmed": False,
    }
    project = make_project()

    assert loop._dispatch_decision(
        project, _summary(), "event", record=record,
    ) is False
    assert archived == [project.project.id]


def test_decision_cleanup_recovery_is_admitted_without_original_worker() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._log_state = {}
    identity = make_decision_identity()
    record = {
        "status": "needs_attention",
        "release_key": "release-key",
        "worker": "removed-worker",
        "worker_identity": "removed-identity",
        "cleanup_observation": {
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        "cleanup_confirmed": False,
        "cleanup_retry_after": 0,
    }
    saved = []
    loop.decision_recovery = type(
        "Store", (), {
            "for_project": lambda _self, _summary: record,
            "eligible": staticmethod(lambda _record: False),
            "identity": staticmethod(lambda _record: identity),
            "save": lambda _self, value: saved.append(dict(value)),
        },
    )()
    submitted = []
    loop.executor = type(
        "Executor", (), {
            "submit": lambda _self, *args: submitted.append(args) or Future(),
        },
    )()
    loop.client = object()

    assert loop._try_dispatch_decision_receipt(_summary(status="stopped")) is True
    assert submitted[0][0].__name__ == "run_decision_receipt_recovery"
    assert submitted[0][4] is None
    assert saved and saved[0]["cleanup_event_key"] == record["cleanup_event_key"]
    assert saved[0]["cleanup_payload"]["supervisor_id"] == "windows-job-object-v1"


def _decision_headers(identity) -> dict[str, str]:
    return {
        **identity.request_headers(),
        "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
        "X-Rabbit-Knowledge-Revision": str(identity.knowledge_revision),
        "X-Rabbit-Planning-Revision": str(identity.planning_revision),
        "X-Rabbit-Event-Seq": str(identity.event_seq),
        "X-Rabbit-Snapshot-SHA256": identity.snapshot_sha256,
    }


def _decision_dispatch_loop(tmp_path, project, identity):
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop.runtime_project_ids = set()
    loop._log_state = {}
    loop.container_manager = object()
    store = DecisionRecoveryStore(tmp_path / "decisions")
    loop.decision_recovery = store
    worker = loop.config.workers[0]
    loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
        worker=worker, blocked_busy=[], blocked_unhealthy=[], blocked_rejected=[],
        blocked_failed=[], blocked_task_type=[],
    )
    state = DecisionState(
        project_id=project.project.id,
        execution_id=identity.execution_id,
        owner_actor="service:dispatcher",
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        status="running",
        reason=None,
        lease_expires_at=identity.lease_expires_at,
        current=True,
        project_status="active",
    )
    return loop, store, worker, state


def test_snapshot_checkpoint_survives_pin_save_cut_without_second_get(
    tmp_path,
) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    base = make_decision_identity()
    identity = replace(
        base,
        project_epoch=project.project.project_epoch,
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        status="snapshot_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
    )
    store.save(record)
    snapshot_gets = 0

    class Client:
        def get_decision_state(self, *_args):
            return ApiResult(200, state)

        def heartbeat_decision(self, *_args):
            return ApiResult(200, {}, headers=_decision_headers(identity))

        def get_decision_snapshot(self, *_args):
            nonlocal snapshot_gets
            snapshot_gets += 1
            return snapshot_bytes

    loop.client = Client()
    expected_pin = derive_decision_context_pin(
        snapshot_bytes,
        identity,
        project_id=project.project.id,
        project_created_at=project.project.created_at,
    )
    submissions = 0

    class JournalCheckingExecutor:
        def submit(self, *_args):
            nonlocal submissions
            submissions += 1
            durable = store.load(project.project.id)
            assert durable["status"] == "running"
            assert durable["context_policy"] == expected_pin.policy
            assert durable["context_sha256"] == expected_pin.sha256
            return Future()

    loop.executor = JournalCheckingExecutor()
    original_save = store.save
    cut_once = True

    def save_then_cut(value):
        nonlocal cut_once
        original_save(value)
        if (
            cut_once
            and value.get("status") == "snapshot_pending"
            and "snapshot_json" in value
        ):
            cut_once = False
            raise OSError("cut after durable snapshot checkpoint")

    store.save = save_then_cut  # type: ignore[method-assign]
    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=record,
    ) is False
    checkpoint = store.load(project.project.id)
    assert checkpoint["status"] == "snapshot_pending"
    assert checkpoint["snapshot_json"].encode() == snapshot_bytes
    assert "context_policy" not in checkpoint
    assert submissions == 0

    store.save = original_save  # type: ignore[method-assign]
    assert loop._dispatch_decision(
        project,
        _summary(decision_event_pending=True),
        "event",
        record=checkpoint,
    ) is True
    pinned = store.load(project.project.id)
    assert snapshot_gets == 1
    assert pinned["status"] == "running"
    assert pinned["context_policy"] == expected_pin.policy
    assert pinned["context_sha256"] == expected_pin.sha256
    assert submissions == 1


def test_task_admission_rejects_lease_expired_during_pin_persistence(
    tmp_path,
) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        project_epoch=project.project.project_epoch,
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        status="snapshot_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_bytes.decode(),
    )
    store.save(record)
    pin_persisted = False
    heartbeat_calls = 0

    class Client:
        def get_decision_state(self, *_args):
            return ApiResult(200, state)

        def heartbeat_decision(self, *_args):
            nonlocal heartbeat_calls
            heartbeat_calls += 1
            if pin_persisted:
                return ApiResult(409, text="lease expired")
            return ApiResult(200, {}, headers=_decision_headers(identity))

    loop.client = Client()
    original_save = store.save

    def expire_after_pin(value):
        nonlocal pin_persisted
        original_save(value)
        if value.get("status") == "running" and "context_policy" in value:
            pin_persisted = True

    store.save = expire_after_pin  # type: ignore[method-assign]
    outcomes = []

    class InlineExecutor:
        def submit(self, function, *args):
            future = Future()
            future.set_result(function(*args))
            outcomes.append(future.result())
            return future

    loop.executor = InlineExecutor()

    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=record,
    ) is True
    assert heartbeat_calls == 2
    assert outcomes == ["heartbeat_pending"]
    saved = store.load(project.project.id)
    assert saved["status"] == "running"
    assert saved["reason"] == "admission_heartbeat_unresolved:409"
    assert saved["authority_attempts"] == 1


def test_scheduler_preserves_admission_failures_across_three_ticks(tmp_path) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        project_epoch=project.project.project_epoch,
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    context_pin = derive_decision_context_pin(
        snapshot_bytes,
        identity,
        project_id=project.project.id,
        project_created_at=project.project.created_at,
    )
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        status="running",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_bytes.decode(),
        context_policy=context_pin.policy,
        context_sha256=context_pin.sha256,
    )
    store.save(record)
    heartbeat_calls = 0

    class Client:
        def get_decision_state(self, *_args):
            return ApiResult(200, state)

        def heartbeat_decision(self, *_args):
            nonlocal heartbeat_calls
            heartbeat_calls += 1
            if heartbeat_calls % 2 == 0:
                return ApiResult(409, text="admission rejected")
            return ApiResult(200, {}, headers=_decision_headers(identity))

    loop.client = Client()
    outcomes: list[str] = []

    class InlineExecutor:
        def submit(self, function, *args):
            future = Future()
            future.set_result(function(*args))
            outcomes.append(future.result())
            return future

    loop.executor = InlineExecutor()

    for expected_attempts in (1, 2, 3):
        current = store.load(project.project.id)
        assert current is not None
        assert loop._dispatch_decision(
            project,
            _summary(decision_event_pending=True),
            "event",
            record=current,
        ) is True
        saved = store.load(project.project.id)
        assert saved is not None
        assert saved["authority_attempts"] == expected_attempts
        assert saved["status"] == (
            "needs_attention" if expected_attempts == 3 else "running"
        )
        loop.futures.clear()
        loop.runtime_project_ids.clear()

    assert heartbeat_calls == 6
    assert outcomes == ["heartbeat_pending", "heartbeat_pending", "needs_attention"]
    assert store.load(project.project.id)["reason"] == "admission_heartbeat_unresolved:409"


def test_legacy_snapshot_pending_upgrades_without_refetch(tmp_path) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        version=1,
        status="snapshot_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_bytes.decode(),
    )
    store.save(record)
    loop.client = type(
        "Client", (), {
            "get_decision_state": lambda _self, *_args: ApiResult(200, state),
            "heartbeat_decision": lambda _self, *_args: ApiResult(
                200, {}, headers=_decision_headers(identity)
            ),
            "get_decision_snapshot": lambda *_args: (_ for _ in ()).throw(
                AssertionError("checkpointed legacy snapshot must not be fetched")
            ),
        },
    )()
    submitted = []
    loop.executor = type(
        "Executor", (), {
            "submit": lambda _self, *args: submitted.append(args) or Future(),
        },
    )()

    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=record,
    ) is True
    saved = store.load(project.project.id)
    assert saved["version"] == 2
    assert saved["snapshot_json"].encode() == snapshot_bytes
    assert saved["status"] == "running"
    assert saved["context_policy"] == "rabbit:decision-context:full-v1"
    assert submitted


@pytest.mark.parametrize("failure", ["null", "digest", "instance"])
def test_scheduler_rejects_invalid_in_memory_legacy_snapshot_before_heartbeat(
    tmp_path, failure,
) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, _state = _decision_dispatch_loop(tmp_path, project, identity)
    valid = store.new_record(project.project, worker, "event", worker_identity(worker))
    valid.update(
        version=1,
        status="snapshot_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_bytes.decode(),
    )
    store.save(valid)
    before = store._path(project.project.id).read_bytes()
    invalid = dict(valid)
    if failure == "null":
        invalid["snapshot_json"] = None
    elif failure == "digest":
        invalid["snapshot_json"] += " "
    else:
        invalid["project_instance"] = ["2027-01-01T00:00:00Z"]
    loop.client = type(
        "Client", (), {
            "get_decision_state": lambda *_args: (_ for _ in ()).throw(
                AssertionError("invalid legacy checkpoint must not check/renew authority")
            ),
            "heartbeat_decision": lambda *_args: (_ for _ in ()).throw(
                AssertionError("invalid legacy checkpoint must not heartbeat")
            ),
        },
    )()
    loop.executor = type(
        "Executor", (), {"submit": lambda *_args: (_ for _ in ()).throw(
            AssertionError("invalid legacy checkpoint must not submit")
        )},
    )()

    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=invalid,
    ) is False
    assert store._path(project.project.id).read_bytes() == before
    assert store.load(project.project.id) == valid


def test_legacy_snapshot_upgrade_io_failure_is_not_invalid_data(
    tmp_path,
) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        version=1,
        status="snapshot_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_bytes.decode(),
    )
    store.save(record)
    authority_calls = []
    loop.client = type(
        "Client", (), {
            "get_decision_state": lambda _self, *_args: authority_calls.append("state") or ApiResult(200, state),
            "heartbeat_decision": lambda _self, *_args: authority_calls.append("heartbeat") or ApiResult(
                200, {}, headers=_decision_headers(identity)
            ),
            "get_decision_snapshot": lambda *_args: (_ for _ in ()).throw(
                AssertionError("valid checkpoint must not refetch")
            ),
        },
    )()
    loop.executor = type(
        "Executor", (), {"submit": lambda *_args: (_ for _ in ()).throw(
            AssertionError("failed upgrade must not submit")
        )},
    )()
    original_save = store.save

    def fail_upgrade(value):
        if value.get("version") == 2:
            raise OSError("upgrade fsync failed")
        original_save(value)

    store.save = fail_upgrade  # type: ignore[method-assign]

    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=record,
    ) is False
    assert authority_calls == ["state", "heartbeat"]
    durable = store.load(project.project.id)
    assert durable["version"] == 1
    assert durable["status"] == "snapshot_pending"
    assert durable["snapshot_json"].encode() == snapshot_bytes


def test_running_v2_pin_quarantine_precedes_terminal_authority_after_save_cut(
    tmp_path,
) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        project_epoch=project.project.project_epoch,
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, _state = _decision_dispatch_loop(tmp_path, project, identity)
    expected_pin = derive_decision_context_pin(
        snapshot_bytes,
        identity,
        project_id=project.project.id,
        project_created_at=project.project.created_at,
    )
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        status="running",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_bytes.decode(),
        context_policy=expected_pin.policy,
        context_sha256="0" * 64,
    )
    store.save(record)
    terminal = DecisionState(
        project_id=project.project.id,
        execution_id=identity.execution_id,
        owner_actor="service:dispatcher",
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        status="expired",
        reason="lease_expired",
        lease_expires_at=identity.lease_expires_at,
        current=False,
        project_status="active",
    )
    authority_calls: list[str] = []
    loop.client = type(
        "Client", (), {
            "get_decision_state": lambda _self, *_args: authority_calls.append("state") or ApiResult(200, terminal),
            "heartbeat_decision": lambda _self, *_args: authority_calls.append("heartbeat") or ApiResult(409),
            "claim_decision": lambda _self, *_args: (_ for _ in ()).throw(
                AssertionError("mismatched running record must not make a new claim")
            ),
        },
    )()
    loop.executor = type(
        "Executor", (), {"submit": lambda *_args: (_ for _ in ()).throw(
            AssertionError("mismatched running record must not submit")
        )},
    )()
    original_save = store.save

    def fail_quarantine_before_replace(value):
        if value.get("status") == "needs_attention":
            raise OSError("cut before os.replace")
        original_save(value)

    store.save = fail_quarantine_before_replace  # type: ignore[method-assign]
    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=store.load(project.project.id),
    ) is False
    durable_after_cut = store.load(project.project.id)
    assert durable_after_cut["status"] == "running"
    assert durable_after_cut["snapshot_json"].encode() == snapshot_bytes
    assert durable_after_cut["context_policy"] == expected_pin.policy
    assert durable_after_cut["context_sha256"] == "0" * 64
    assert authority_calls == []

    store.save = original_save  # type: ignore[method-assign]
    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=store.load(project.project.id),
    ) is False
    quarantined = store.load(project.project.id)
    assert quarantined["status"] == "needs_attention"
    assert quarantined["reason"] == "decision_context_pin_mismatch"
    assert quarantined["snapshot_json"].encode() == snapshot_bytes
    assert quarantined["context_policy"] == expected_pin.policy
    assert quarantined["context_sha256"] == "0" * 64
    assert authority_calls == []


@pytest.mark.parametrize("worker_state", ["removed", "identity_changed"])
def test_legacy_running_requires_journaled_worker_before_authority_heartbeat(
    tmp_path, worker_state,
) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, _state = _decision_dispatch_loop(tmp_path, project, identity)
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        version=1,
        status="running",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_bytes.decode(),
    )
    if worker_state == "identity_changed":
        record["worker_identity"] = "stale-worker-identity"
    store.save(record)
    if worker_state == "removed":
        loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
            worker=None,
            blocked_busy=[],
            blocked_unhealthy=[],
            blocked_rejected=[],
            blocked_failed=[],
            blocked_task_type=[],
        )
    authority_calls: list[str] = []
    loop.client = type(
        "Client", (), {
            "get_decision_state": lambda _self, *_args: authority_calls.append("state"),
            "heartbeat_decision": lambda _self, *_args: authority_calls.append("heartbeat"),
        },
    )()
    loop.executor = type(
        "Executor", (), {"submit": lambda *_args: (_ for _ in ()).throw(
            AssertionError("invalid worker recovery must not submit")
        )},
    )()

    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=record,
    ) is False
    assert authority_calls == []
    saved = store.load(project.project.id)
    if worker_state == "removed":
        assert saved == record
    else:
        assert saved["status"] == "needs_attention"
        assert saved["reason"] == "worker_identity_changed"


def test_legacy_running_current_authority_releases_without_submit(tmp_path) -> None:
    project = make_project()
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    loop, store, worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        version=1,
        status="running",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_bytes.decode(),
    )
    store.save(record)
    loop.client = type(
        "Client", (), {
            "get_decision_state": lambda _self, *_args: ApiResult(200, state),
            "heartbeat_decision": lambda _self, *_args: ApiResult(
                200, {}, headers=_decision_headers(identity)
            ),
        },
    )()
    loop.executor = type(
        "Executor", (), {
            "submit": lambda *_args: (_ for _ in ()).throw(
                AssertionError("legacy running Decision must not submit")
            ),
        },
    )()

    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=record,
    ) is False
    saved = store.load(project.project.id)
    assert saved["version"] == 1
    assert saved["status"] == "release_pending"
    assert saved["release_outcome"] == "snapshot_rejected"
    assert saved["reason"] == "legacy_context_unpinned"
    assert saved["claim_key"] == record["claim_key"]
    assert saved["commit_key"] == record["commit_key"]
    assert saved["release_key"] == record["release_key"]
    assert "context_policy" not in saved


def test_terminal_authority_after_downtime_retires_running_journal_without_rerun(tmp_path) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    project = make_project()
    content = project.model_dump_json(by_alias=True).encode()
    identity = make_decision_identity()
    identity = identity.__class__(
        identity.execution_id, project.project.project_epoch, identity.generation,
        identity.lease_expires_at, identity.knowledge_revision, identity.planning_revision,
        identity.event_seq, hashlib.sha256(content).hexdigest(),
    )
    store = DecisionRecoveryStore(tmp_path / "decisions")
    worker = loop.config.workers[0]
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        version=1,
        status="running",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=content.decode(),
    )
    store.save(record)
    loop.decision_recovery = store
    loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
        worker=worker, blocked_busy=[], blocked_unhealthy=[], blocked_rejected=[],
        blocked_failed=[], blocked_task_type=[],
    )
    terminal = DecisionState(
        project_id=project.project.id,
        execution_id=identity.execution_id,
        owner_actor="service:dispatcher",
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        status="expired",
        reason="lease_expired",
        lease_expires_at=identity.lease_expires_at,
        current=False,
        project_status="active",
    )
    loop.client = type(
        "Client", (), {
            "get_decision_state": lambda _self, *_args: ApiResult(200, terminal),
            "heartbeat_decision": lambda *_args: (_ for _ in ()).throw(
                AssertionError("terminal authority must not heartbeat")
            ),
        },
    )()
    loop.executor = type(
        "Executor", (), {"submit": lambda *_args: (_ for _ in ()).throw(
            AssertionError("terminal authority must not rerun CLI")
        )},
    )()

    assert loop._dispatch_decision(project, _summary(decision_event_pending=True), "event", record=record) is False
    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    assert saved["reason"] == "authority_terminal:expired"


@pytest.mark.parametrize("barrier", ["server", "local"])
def test_claim_pending_waits_for_decision_barriers_then_reuses_same_key(barrier) -> None:
    from cairn.dispatcher.models import RunningTask

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop._cleanup_pending = set()
    loop.futures = {}
    project = make_project(steps=[make_step()])
    project.steps[0].worker = None
    if barrier == "server":
        project.project.decide = ProjectDecide(
            worker="decider",
            trigger="event",
            started_at="2026-01-01T00:00:03Z",
            last_heartbeat_at="2026-01-01T00:00:03Z",
        )
    else:
        loop.futures[Future()] = RunningTask(
            project.project.id,
            "decide",
            "test-worker",
            None,
            execution_identity=make_decision_identity(),
            release_key="release-key",
        )
    record = {
        "status": "claim_pending",
        "submission_key": "stable-claim-key",
        "retry_after": 0,
    }
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda _self, *_args: record,
            "eligible": staticmethod(lambda _record: True),
            "save": lambda _self, value: record.update(value),
        },
    )()
    loop.decision_recovery = None
    loop.client = type(
        "Client", (), {
            "get_project": lambda _self, _id: project,
            "export_project": lambda _self, _id: "graph",
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    claim_keys = []
    loop._dispatch_execute = lambda *_args: claim_keys.append(record["submission_key"]) or True
    summary = _summary(step_count=1, unclaimed_step_count=1)

    assert loop._try_dispatch_project(summary) is False
    assert claim_keys == []

    project.project.decide = None
    loop.futures.clear()
    assert loop._try_dispatch_project(summary) is True
    assert claim_keys == ["stable-claim-key"]


def test_claim_pending_with_unexpected_identity_is_quarantined() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop._cleanup_pending = set()
    loop.futures = {}
    project = make_project(steps=[make_step()])
    record = {
        "status": "claim_pending",
        "submission_key": "stable-claim-key",
        "execution_id": "unexpected",
        "retry_after": 0,
    }
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda _self, *_args: record,
            "eligible": staticmethod(lambda _record: True),
            "save": lambda _self, value: record.update(value),
        },
    )()
    loop.decision_recovery = None
    loop.client = type(
        "Client", (), {
            "get_project": lambda _self, _id: project,
            "export_project": lambda *_args: (_ for _ in ()).throw(
                AssertionError("quarantined claim must not export")
            ),
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    loop._dispatch_execute = lambda *_args: (_ for _ in ()).throw(
        AssertionError("quarantined claim must not dispatch")
    )

    assert loop._try_dispatch_project(_summary(step_count=1, unclaimed_step_count=1)) is False
    assert record["status"] == "needs_attention"
    assert record["reason"] == "claim_pending_has_execution_identity"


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


@pytest.mark.parametrize("outcome", ["failed", "continue"])
def test_decision_receipt_reap_applies_only_failed_decide_backoff(outcome) -> None:
    from cairn.dispatcher.models import RunningTask

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.runtime_project_ids = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.task_history = deque(maxlen=10)
    loop._log_state = {}
    future: Future[str] = Future()
    future.set_result(outcome)
    loop.futures = {
        future: RunningTask(
            "proj_001",
            "decision_receipt",
            "test-worker",
            None,
            execution_identity=make_decision_identity(),
            release_key="release-key",
        )
    }

    loop._reap_futures()

    key = ("proj_001", "decide", "test-worker")
    if outcome == "failed":
        assert loop.worker_failure_counts[key] == 1
        assert loop.worker_failed_until[key] > 0
        assert [item["outcome"] for item in loop.task_history] == ["failed"]
    else:
        assert key not in loop.worker_failure_counts
        assert key not in loop.worker_failed_until
        assert list(loop.task_history) == []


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


@pytest.mark.parametrize(
    "projection_error",
    [ProjectEvidenceHistoryInvalid, ProjectEvidenceProjectionTooLarge],
)
def test_projection_failure_is_project_local_across_prepass_and_admission(
    caplog, projection_error,
) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.decision_recovery = None
    loop.runtime_project_ids = set()
    loop.project_cursor = 0
    healthy = make_project(steps=[make_step()])
    healthy.project.id = "proj_002"
    healthy.steps[0].worker = None
    calls: list[str] = []

    class Client:
        @staticmethod
        def get_project_for_scheduling(project_id: str) -> SchedulingProjectDetail:
            calls.append(project_id)
            if project_id == "proj_001":
                raise projection_error(project_id)
            return SchedulingProjectDetail(healthy, 1, 0, (), None)

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    loop.client = Client()
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda *_args: None,
            "eligible": staticmethod(lambda _record: True),
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    dispatched: list[str] = []

    def dispatch_once(project, *_args) -> bool:
        if project.project.id in dispatched:
            return False
        dispatched.append(project.project.id)
        return True

    loop._dispatch_execute = dispatch_once

    with caplog.at_level(logging.ERROR):
        loop._dispatch_available([
            _summary(step_count=1, unclaimed_step_count=1, reconciliation_required_count=0),
            _summary(
                id="proj_002", step_count=1, unclaimed_step_count=1,
                reconciliation_required_count=0,
            ),
        ])

    assert calls.count("proj_001") == 1
    assert calls.count("proj_002") >= 2  # runtime-event prepass and fresh admission
    assert dispatched == ["proj_002"]
    scope = "project:proj_001:evidence_projection_unavailable"
    assert scope in loop._log_state
    loop._update_reconciliation_attention([])
    assert scope not in loop._log_state


@pytest.mark.parametrize(
    ("status_code", "code"),
    [
        (409, "INVALID_EVIDENCE_HISTORY"),
        (413, "EVIDENCE_PROJECTION_TOO_LARGE"),
    ],
)
def test_decision_claim_projection_failure_retries_same_key_then_succeeds(
    tmp_path, monkeypatch, status_code, code,
) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    worker = loop.config.workers[0]
    project = make_project()
    store = DecisionRecoveryStore(tmp_path / "decision-recovery")
    loop.decision_recovery = store
    loop.futures = {}
    loop.runtime_project_ids = set()
    loop._log_state = {}
    loop._select_worker = lambda *_args, **_kwargs: type(
        "Selection", (), {"worker": worker}
    )()
    snapshot = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        make_decision_identity(),
        snapshot_sha256=hashlib.sha256(snapshot).hexdigest(),
    )
    claim_keys: list[str] = []
    attempts = 0

    class Client:
        scheduling_reads = 0

        @classmethod
        def get_project_for_scheduling(cls, _project_id):
            cls.scheduling_reads += 1
            return SchedulingProjectDetail(project, 0, 0, (), "knowledge")

        @staticmethod
        def claim_decision(project_id, worker_name, trigger, key):
            nonlocal attempts
            attempts += 1
            claim_keys.append(key)
            if attempts == 1:
                return ApiResult(
                    status_code,
                    {"detail": {"code": code, "message": "projection unavailable"}},
                )
            return ApiResult(200, DecisionClaim(project=project, identity=identity))

        @staticmethod
        def get_decision_state(_project_id, _identity):
            return ApiResult(
                200,
                DecisionState(
                    project_id=project.project.id,
                    execution_id=identity.execution_id,
                    owner_actor="service:dispatcher",
                    project_epoch=identity.project_epoch,
                    generation=identity.generation,
                    status="claimed",
                    reason=None,
                    lease_expires_at=identity.lease_expires_at,
                    current=True,
                    project_status="active",
                ),
            )

        @staticmethod
        def heartbeat_decision(_project_id, _worker, _identity):
            return ApiResult(
                200,
                headers={
                    "X-Rabbit-Execution-Id": identity.execution_id,
                    "X-Rabbit-Project-Epoch": str(identity.project_epoch),
                    "X-Rabbit-Generation": str(identity.generation),
                    "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
                    "X-Rabbit-Knowledge-Revision": str(identity.knowledge_revision),
                    "X-Rabbit-Planning-Revision": str(identity.planning_revision),
                    "X-Rabbit-Event-Seq": str(identity.event_seq),
                    "X-Rabbit-Snapshot-SHA256": identity.snapshot_sha256,
                },
            )

        @staticmethod
        def get_decision_snapshot(_project_id, _identity):
            return snapshot

    loop.client = Client()

    class Executor:
        @staticmethod
        def submit(*_args, **_kwargs):
            return Future()

    loop.executor = Executor()
    loop.container_manager = object()
    summary = _summary(reconciliation_required_count=0)
    loop._scheduling_views = {}
    healthy_view = loop._project_scheduling_view(summary)
    assert healthy_view is not None and healthy_view[0] == project
    assert Client.scheduling_reads == 1
    monotonic_now = 1000.0
    monkeypatch.setattr("cairn.dispatcher.scheduler.loop.time.time", lambda: monotonic_now)

    assert loop._dispatch_decision(project, summary, "knowledge") is False
    record = store.for_project(project)
    assert record["status"] == "claim_pending"
    assert record["reason"] == f"claim_projection_unavailable:{code}"
    assert monotonic_now < record["retry_after"] <= monotonic_now + 60
    stable_key = record["claim_key"]
    record["retry_after"] = 0
    store.save(record)

    assert loop._dispatch_decision(
        project, summary, "knowledge", record=record
    ) is True
    saved = store.for_project(project)
    assert saved["status"] == "running"
    assert saved["claim_key"] == stable_key
    assert not saved.get("reason")
    assert claim_keys == [stable_key, stable_key]
