from __future__ import annotations

from collections import deque
import hashlib
import logging
from concurrent.futures import Future
from unittest.mock import patch

import pytest

from cairn.dispatcher.protocol.client import (
    ApiResult, SchedulingProjectDetail, validate_scheduling_project_response,
)
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.step_recovery import worker_identity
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


def test_partial_scheduling_metadata_skips_one_project_without_second_read(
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
    assert calls.count("proj_002") == 1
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
    project = make_project(steps=[make_step()])
    record = {"status": "summary_pending"}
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
