from __future__ import annotations

from collections import deque
from dataclasses import asdict, replace
import hashlib
import json
import logging
from concurrent.futures import Future
import time
from types import SimpleNamespace
from unittest.mock import patch

from fastapi.testclient import TestClient
import pytest
import requests

from cairn.context_capacity import FINDING_COHORT_DECISION_CONTEXT_POLICY, FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY
from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.decision_context import DECISION_CONTEXT_POLICY, derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import SELECTED_DECISION_CONTEXT_POLICY
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import (
    ApiResult,
    CairnClient,
    DecisionClaim,
    ExecuteExecutionState,
    ExecuteIdentity,
    ProjectEvidenceHistoryInvalid,
    ProjectEvidenceProjectionTooLarge,
    SchedulingMetadataUnavailable,
    SchedulingProjectDetail,
    validate_scheduling_project_response,
)
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.runtime_terminal import cleanup_payload
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.scheduler.loop import (
    DECIDE_MAX_KNOWLEDGE_WAIT_SECONDS,
    DispatcherLoop,
    WorkerSelection,
)
from cairn.server import db
from cairn.server.app import app
from cairn.server.models import DecisionState, Finding, Hint, ProjectDecide, ProjectDetail, ProjectMeta, ProjectSummary, Step

from conftest import (
    FakeClient,
    FakeContainerManager,
    configure_authenticated_test_client,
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
            "get_project_for_scheduling": lambda _self, project_id: (
                SchedulingProjectDetail(
                    projects[project_id],
                    0 if project_id == "proj_001" else 1,
                    1 if project_id == "proj_001" else 0,
                    ("s001",) if project_id == "proj_001" else (),
                    None,
                    {} if project_id == "proj_001" else {"s001": 0},
                    {} if project_id == "proj_001" else {"s001": 0},
                    True,
                )
            ),
            "export_project": lambda _self, _project_id: "graph",
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    dispatched: list[str] = []
    loop._dispatch_execute = (
        lambda project, *_args, **_kwargs: dispatched.append(project.project.id) or True
    )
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


def test_legacy_summary_cannot_bypass_fresh_claim_scheduling_admission() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop._scheduling_views = {}
    loop._scheduling_ordinary_step_generations = {}
    loop.step_recovery = None
    loop.decision_recovery = None
    project = make_project(steps=[make_step()])
    project.steps[0].worker = None
    scheduling_calls: list[str] = []

    class Client:
        @staticmethod
        def get_project_for_scheduling(project_id: str) -> SchedulingProjectDetail:
            scheduling_calls.append(project_id)
            raise SchedulingMetadataUnavailable(project)

        @staticmethod
        def get_project(_project_id: str):
            raise AssertionError("plain ProjectDetail must not authorize a fresh Claim")

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    loop.client = Client()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    dispatched: list[str] = []
    loop._dispatch_execute = (
        lambda _project, _graph, step, **_kwargs:
            dispatched.append(step.id) or True
    )
    payload = _summary(
        step_count=1,
        unclaimed_step_count=1,
        reconciliation_required_count=0,
    ).model_dump(mode="json")
    payload.pop("reconciliation_required_step_ids")
    legacy_summary = ProjectSummary.model_validate(payload)

    assert loop._try_dispatch_project(legacy_summary) is False
    assert scheduling_calls == [project.project.id]
    assert dispatched == []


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
            return SchedulingProjectDetail(
                ordinary, 1, 0, (), None,
                {"s001": 0}, {"s001": 0}, True,
            )

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    loop.client = Client()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    dispatched: list[str] = []
    loop._dispatch_execute = (
        lambda project, *_args, **_kwargs: dispatched.append(project.project.id) or True
    )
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
                headers.update({
                    "X-Rabbit-Scheduling-Decision-Trigger": "none",
                    "X-Rabbit-Scheduling-Step-Generations": '{"s001":0}',
                    "X-Rabbit-Scheduling-Step-Generations-Format": "complete-v1",
                })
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

    def dispatch_once(project, *_args, **_kwargs) -> bool:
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
    assert {
        (task.step_id, task.worker_name, task.task_type)
        for task in loop.futures.values()
    } == {
        (step.id, "test-worker", "execute")
        for step in steps
    }


def test_claimable_v2_excludes_stale_pointer_from_fresh_execute_selection() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.step_recovery = None
    loop.decision_recovery = None
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    stale = make_step().model_copy(update={
        "worker": None,
        "priority": 100,
        "created_at": "2026-01-01T00:00:00Z",
    })
    claimable = make_step().model_copy(update={
        "id": "s002",
        "worker": None,
        "priority": 1,
        "created_at": "2026-01-02T00:00:00Z",
    })
    project = make_project(steps=[stale, claimable])

    class Client:
        @staticmethod
        def get_project_for_scheduling(project_id: str) -> SchedulingProjectDetail:
            return validate_scheduling_project_response(
                project.model_dump(mode="json", by_alias=True),
                {
                    "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
                    "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
                    "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
                    "X-Rabbit-Scheduling-Decision-Trigger": "none",
                    "X-Rabbit-Scheduling-Step-Generations": '{"s002":4}',
                    "X-Rabbit-Scheduling-Step-Generations-Format": "claimable-v2",
                },
                project_id=project_id,
            )

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    loop.client = Client()
    dispatched: list[str] = []
    loop._dispatch_execute = (
        lambda _project, _graph, step, **_kwargs: dispatched.append(step.id) or True
    )

    assert loop._try_dispatch_project(_summary(
        step_count=2,
        unclaimed_step_count=1,
        reconciliation_required_count=0,
    )) is True
    assert dispatched == ["s002"]


def test_claimable_v2_continuation_reaches_tail_after_locally_blocked_prefix(
    tmp_path,
) -> None:
    steps = [
        make_step().model_copy(update={
            "id": f"s{index:03d}",
            "worker": None,
            "priority": 66 - index,
            "created_at": "2026-01-01T00:00:00Z",
        })
        for index in range(1, 66)
    ]
    project = make_project(steps=steps)
    body = project.model_dump(mode="json", by_alias=True)
    common_headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "65",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
        "X-Rabbit-Scheduling-Step-Generations-Format": "claimable-v2",
        "X-Rabbit-Scheduling-Step-Snapshot-Event-Seq": "7",
    }
    first = validate_scheduling_project_response(
        body,
        common_headers | {
            "X-Rabbit-Scheduling-Step-Generations": json.dumps(
                {step.id: 3 for step in steps[:64]}, separators=(",", ":"),
            ),
            "X-Rabbit-Scheduling-Step-Page-Offset": "0",
            "X-Rabbit-Scheduling-Step-Next-Offset": "64",
        },
        project_id=project.project.id,
    )
    second = validate_scheduling_project_response(
        body,
        common_headers | {
            "X-Rabbit-Scheduling-Step-Generations": '{"s065":3}',
            "X-Rabbit-Scheduling-Step-Page-Offset": "64",
        },
        project_id=project.project.id,
        expected_page_offset=64,
        expected_snapshot_event_seq=7,
    )
    legacy_bounded = validate_scheduling_project_response(
        body,
        {
            key: value for key, value in common_headers.items()
            if key != "X-Rabbit-Scheduling-Step-Snapshot-Event-Seq"
        } | {
            "X-Rabbit-Scheduling-Step-Generations": json.dumps(
                {step.id: 3 for step in steps[:64]}, separators=(",", ":"),
            ),
            "X-Rabbit-Scheduling-Step-Generations-Format": "complete-v1",
        },
        project_id=project.project.id,
    )
    store = StepRecoveryStore(tmp_path / "blocked-prefix")
    for step in steps[:64]:
        record = _summary_pending_recovery_record(project, step, project_epoch=0)
        store.save({
            **record,
            "status": "needs_attention",
            "reason": "claim_rejected",
        })

    page_calls: list[tuple[int, int]] = []

    class Client:
        @staticmethod
        def get_project_for_scheduling(_project_id: str) -> SchedulingProjectDetail:
            return first

        @staticmethod
        def get_project_scheduling_page(
            _project_id: str, *, offset: int, event_seq: int,
        ) -> SchedulingProjectDetail:
            page_calls.append((offset, event_seq))
            return second

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    def loop_with(client) -> tuple[DispatcherLoop, list[str]]:
        loop = DispatcherLoop.__new__(DispatcherLoop)
        loop.config = make_config()
        loop.futures = {}
        loop._cleanup_pending = set()
        loop._log_state = {}
        loop._scheduling_views = {}
        loop._scheduling_ordinary_step_generations = {}
        loop.step_recovery = store
        loop.decision_recovery = None
        loop.container_manager = SimpleNamespace(container_name=lambda project_id: project_id)
        loop.client = client
        dispatched: list[str] = []
        loop._dispatch_execute = (
            lambda _project, _graph, step, **_kwargs:
                dispatched.append(step.id) or True
        )
        return loop, dispatched

    summary = _summary(
        step_count=65,
        unclaimed_step_count=65,
        reconciliation_required_count=0,
    )
    loop, dispatched = loop_with(Client())
    assert loop._try_dispatch_project(summary) is True
    assert page_calls == [(64, 7)]
    assert dispatched == ["s065"]
    assert loop._scheduling_ordinary_step_generations[project.project.id] == {
        step.id: 3 for step in steps
    }
    assert loop._scheduling_views == {}
    assert loop._try_dispatch_project(summary) is True
    assert page_calls == [(64, 7), (64, 7)]
    assert dispatched == ["s065", "s065"]

    class BrokenClient(Client):
        @staticmethod
        def get_project_scheduling_page(
            _project_id: str, *, offset: int, event_seq: int,
        ) -> SchedulingProjectDetail:
            raise ValueError("changed scheduling snapshot")

    blocked_loop, blocked_dispatches = loop_with(BrokenClient())
    assert blocked_loop._try_dispatch_project(summary) is False
    assert blocked_dispatches == []
    assert blocked_loop._scheduling_ordinary_step_generations[project.project.id] == {}

    class LegacyBoundedClient(Client):
        @staticmethod
        def get_project_for_scheduling(
            _project_id: str,
        ) -> SchedulingProjectDetail:
            return legacy_bounded

    legacy_loop, legacy_dispatches = loop_with(LegacyBoundedClient())
    assert legacy_loop._try_dispatch_project(summary) is False
    assert legacy_dispatches == []


def test_claimable_v2_continuation_rejects_changed_step_eligibility() -> None:
    steps = [
        make_step().model_copy(update={
            "id": f"s{index:03d}",
            "worker": None,
            "priority": 67 - index,
            "created_at": "2026-01-01T00:00:00Z",
        })
        for index in range(1, 67)
    ]
    project = make_project(steps=steps)
    changed_project = project.model_copy(deep=True)
    changed_project.steps[0].worker = "other-worker"
    common_headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "65",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
        "X-Rabbit-Scheduling-Step-Generations-Format": "claimable-v2",
        "X-Rabbit-Scheduling-Step-Snapshot-Event-Seq": "7",
    }
    first = validate_scheduling_project_response(
        project.model_dump(mode="json", by_alias=True),
        common_headers | {
            "X-Rabbit-Scheduling-Step-Generations": json.dumps(
                {step.id: 3 for step in steps[:64]}, separators=(",", ":"),
            ),
            "X-Rabbit-Scheduling-Step-Page-Offset": "0",
            "X-Rabbit-Scheduling-Step-Next-Offset": "64",
        },
        project_id=project.project.id,
    )
    contradictory = validate_scheduling_project_response(
        changed_project.model_dump(mode="json", by_alias=True),
        common_headers | {
            "X-Rabbit-Scheduling-Step-Generations": '{"s065":3}',
            "X-Rabbit-Scheduling-Step-Page-Offset": "64",
        },
        project_id=project.project.id,
        expected_page_offset=64,
        expected_snapshot_event_seq=7,
    )

    class Client:
        @staticmethod
        def get_project_for_scheduling(_project_id: str) -> SchedulingProjectDetail:
            return first

        @staticmethod
        def get_project_scheduling_page(
            _project_id: str, *, offset: int, event_seq: int,
        ) -> SchedulingProjectDetail:
            assert (offset, event_seq) == (64, 7)
            return contradictory

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop._scheduling_views = {}
    loop._scheduling_ordinary_step_generations = {}
    loop.step_recovery = None
    loop.decision_recovery = None
    loop.container_manager = SimpleNamespace(
        container_name=lambda project_id: project_id,
    )
    loop.client = Client()
    dispatched: list[str] = []
    loop._dispatch_execute = (
        lambda _project, _graph, step, **_kwargs:
            dispatched.append(step.id) or True
    )

    assert loop._try_dispatch_project(_summary(
        step_count=66,
        unclaimed_step_count=65,
        reconciliation_required_count=0,
    )) is False
    assert dispatched == []
    assert loop._scheduling_ordinary_step_generations[project.project.id] == {}


def test_rolled_claim_pending_does_not_bypass_claimable_v2_selection() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.decision_recovery = None
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    stale = make_step().model_copy(update={
        "worker": None,
        "priority": 100,
        "created_at": "2026-01-01T00:00:00Z",
    })
    claimable = make_step().model_copy(update={
        "id": "s002",
        "worker": None,
        "priority": 1,
        "created_at": "2026-01-02T00:00:00Z",
    })
    project = make_project(steps=[stale, claimable])
    project.project.project_epoch = 2
    stale_record = {
        "status": "claim_pending",
        "submission_key": "epoch-zero-key",
        "claim_project_epoch": 0,
        "execution_id": None,
        "retry_after": 0,
    }

    class Client:
        @staticmethod
        def get_project_for_scheduling(project_id: str) -> SchedulingProjectDetail:
            return validate_scheduling_project_response(
                project.model_dump(mode="json", by_alias=True),
                {
                    "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
                    "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
                    "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
                    "X-Rabbit-Scheduling-Decision-Trigger": "none",
                    "X-Rabbit-Scheduling-Step-Generations": '{"s002":4}',
                    "X-Rabbit-Scheduling-Step-Generations-Format": "claimable-v2",
                },
                project_id=project_id,
            )

        @staticmethod
        def export_project(_project_id: str) -> str:
            return "graph"

    loop.client = Client()
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda _self, _project, step: (
                stale_record if step.id == stale.id else None
            ),
            "eligible": staticmethod(lambda _record: True),
            "save": lambda _self, value: stale_record.update(value),
        },
    )()
    dispatched: list[str] = []
    loop._dispatch_execute = (
        lambda _project, _graph, step, **_kwargs: dispatched.append(step.id) or True
    )

    assert loop._try_dispatch_project(_summary(
        project_epoch=2,
        step_count=2,
        unclaimed_step_count=1,
        reconciliation_required_count=0,
    )) is True
    assert dispatched == ["s002"]
    assert stale_record["submission_key"] == "epoch-zero-key"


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


def test_scheduling_generation_header_covers_complete_reconciliation_sample_and_unclaimed() -> None:
    quarantined = make_step().model_copy(update={"worker": None})
    ordinary = make_step().model_copy(update={
        "id": "s002",
        "worker": None,
        "created_at": "2026-01-02T00:00:00Z",
    })
    later_ordinary = ordinary.model_copy(update={
        "id": "s003",
        "created_at": "2026-01-03T00:00:00Z",
    })
    project = make_project(steps=[quarantined, ordinary, later_ordinary])
    body = project.model_dump(mode="json", by_alias=True)
    base_headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "2",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "1",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": '["s001"]',
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
    }

    old_server = validate_scheduling_project_response(
        body, base_headers, project_id=project.project.id,
    )
    assert old_server.step_generations == {}

    prior_server = validate_scheduling_project_response(
        body,
        base_headers | {
            "X-Rabbit-Scheduling-Step-Generations": '{"s002":0,"s003":0}',
        },
        project_id=project.project.id,
    )
    assert prior_server.step_generations == {"s002": 0, "s003": 0}
    assert "s001" not in prior_server.step_generations

    current = validate_scheduling_project_response(
        body,
        base_headers | {
            "X-Rabbit-Scheduling-Step-Generations": '{"s001":2,"s002":0,"s003":0}',
            "X-Rabbit-Scheduling-Step-Generations-Format": "complete-v1",
        },
        project_id=project.project.id,
    )
    assert current.step_generations == {"s001": 2, "s002": 0, "s003": 0}
    assert current.authoritative_ordinary_step_generations == {"s002": 0, "s003": 0}
    assert old_server.authoritative_ordinary_step_generations == {}
    assert prior_server.authoritative_ordinary_step_generations == {}

    malformed_values = (
        '{"s002":0,"s001":2,"s003":0}',  # wrong full-shape order
        '{"s003":0,"s002":0}',             # wrong prior-shape order
        '{"s001":2}',                        # incomplete coverage
        '{"s001":9007199254740992,"s002":0,"s003":0}',
        '{ "s001":2,"s002":0,"s003":0}',  # noncanonical JSON
    )
    for raw in malformed_values:
        with pytest.raises(ValueError, match="scheduling metadata is malformed"):
            validate_scheduling_project_response(
                body,
                base_headers | {"X-Rabbit-Scheduling-Step-Generations": raw},
                project_id=project.project.id,
            )


def test_prior_server_generation_shape_cannot_authorize_reconciliation_recovery(
    tmp_path,
) -> None:
    quarantined = make_step().model_copy(update={"worker": None})
    ordinary = make_step().model_copy(update={
        "id": "s002",
        "worker": None,
        "created_at": "2026-01-02T00:00:00Z",
    })
    project = make_project(steps=[quarantined, ordinary])
    scheduling = validate_scheduling_project_response(
        project.model_dump(mode="json", by_alias=True),
        {
            "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
            "X-Rabbit-Scheduling-Reconciliation-Required-Count": "1",
            "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": '["s001"]',
            "X-Rabbit-Scheduling-Decision-Trigger": "none",
            "X-Rabbit-Scheduling-Step-Generations": '{"s002":1}',
        },
        project_id=project.project.id,
    )
    assert scheduling.step_generations == {ordinary.id: 1}

    store = StepRecoveryStore(tmp_path / "prior-server-shape")
    record = _summary_pending_recovery_record(
        project, quarantined, project_epoch=0,
    )
    record.update(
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
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)

    prepared = loop._prepare_execute_cleanup_recovery(
        project, quarantined, record, scheduling,
    )

    assert prepared["status"] == "summary_pending"
    assert prepared["cleanup_payload"]["supervisor_id"] == "windows-job-object-v1"
    assert "runtime_event" not in prepared


def test_incomplete_reconciliation_sample_cannot_publish_generation_authority() -> None:
    steps = [
        make_step().model_copy(update={
            "id": f"s{index:03d}",
            "worker": None,
            "created_at": f"2026-01-{(index % 28) + 1:02d}T00:00:00Z",
        })
        for index in range(1, 66)
    ]
    project = make_project(steps=steps)
    sample = [f"s{index:03d}" for index in range(1, 65)]
    headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "0",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "65",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": (
            "[" + ",".join(f'"{step_id}"' for step_id in sample) + "]"
        ),
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
        "X-Rabbit-Scheduling-Step-Generations": '{}',
    }
    parsed = validate_scheduling_project_response(
        project.model_dump(mode="json", by_alias=True),
        headers,
        project_id=project.project.id,
    )
    assert not parsed.reconciliation_sample_complete
    assert parsed.step_generations == {}

    with pytest.raises(ValueError, match="scheduling metadata is malformed"):
        validate_scheduling_project_response(
            project.model_dump(mode="json", by_alias=True),
            headers | {"X-Rabbit-Scheduling-Step-Generations": '{"s001":2}'},
            project_id=project.project.id,
        )


def test_truncated_66_step_sample_cannot_treat_omitted_quarantine_as_ordinary(
    tmp_path,
) -> None:
    steps = [
        make_step().model_copy(update={
            "id": f"s{index:03d}",
            "worker": None,
            "created_at": f"2026-01-{(index % 28) + 1:02d}T00:00:00Z",
        })
        for index in range(1, 67)
    ]
    project = make_project(steps=steps)
    sample = [f"s{index:03d}" for index in range(1, 65)]
    parsed = validate_scheduling_project_response(
        project.model_dump(mode="json", by_alias=True),
        {
            "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
            "X-Rabbit-Scheduling-Reconciliation-Required-Count": "65",
            "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": json.dumps(
                sample, separators=(",", ":"),
            ),
            "X-Rabbit-Scheduling-Decision-Trigger": "none",
            # s066 can be either the one ordinary Step or the omitted quarantine;
            # the truncated projection cannot prove which interpretation is true.
            "X-Rabbit-Scheduling-Step-Generations": '{"s066":1}',
        },
        project_id=project.project.id,
    )
    assert not parsed.reconciliation_sample_complete
    assert parsed.step_generations == {"s066": 1}

    step = steps[-1]
    store = StepRecoveryStore(tmp_path / "truncated-66")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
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
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
    loop.client = SimpleNamespace(
        get_execute_execution_state=lambda *_args: ApiResult(
            200, _historical_execute_state(project, step, record),
        ),
    )

    prepared = loop._prepare_execute_cleanup_recovery(project, step, record, parsed)

    assert prepared["status"] == "summary_pending"
    assert "runtime_event" not in prepared


@pytest.mark.parametrize("authoritative", [False, True])
def test_generation_format_controls_archival_authority_during_full_admission(
    tmp_path, authoritative,
) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 2
    headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
        "X-Rabbit-Scheduling-Step-Generations": '{"s001":3}',
    }
    if authoritative:
        headers["X-Rabbit-Scheduling-Step-Generations-Format"] = "complete-v1"
    scheduling = validate_scheduling_project_response(
        project.model_dump(mode="json", by_alias=True),
        headers,
        project_id=project.project.id,
    )
    assert scheduling.step_generations == {step.id: 3}
    assert scheduling.generation_map_complete is authoritative

    root = tmp_path / ("current-full-admission" if authoritative else "legacy-full-admission")
    store = StepRecoveryStore(root)
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(generation=1, payload={"outcome_fact_id": "must-remain-canonical"})
    store.save(record)
    before = store._path(project.project.id, step.id).read_bytes()

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop.decision_recovery = None
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop._scheduling_views = {}
    loop._scheduling_ordinary_step_generations = {}
    loop.container_manager = SimpleNamespace(
        container_name=lambda _project_id: "container",
    )
    loop._project_running_task_count = lambda _project_id: 0
    loop._project_running_execute_steps = lambda _project_id: set()
    loop._project_has_running_decide = lambda _project_id: False
    exported = []
    dispatched = []
    loop.client = SimpleNamespace(
        get_project_for_scheduling=lambda _project_id: scheduling,
        export_project=lambda project_id: exported.append(project_id) or "graph",
    )
    loop._update_project_reconciliation_attention = lambda *_args: None
    loop._clear_log_state = lambda *_args: None
    loop._dispatch_execute = lambda *args, **kwargs: dispatched.append((args, kwargs)) or True

    admitted = loop._try_dispatch_project(_summary(
        project_epoch=2,
        step_count=1,
        unclaimed_step_count=1,
        reconciliation_required_count=0,
    ))

    assert loop._scheduling_ordinary_step_generations[project.project.id] == (
        {step.id: 3} if authoritative else {}
    )
    assert exported == []  # Export is deferred to the real dispatcher after worker selection.
    if authoritative:
        assert admitted is True
        assert dispatched == [((project, None, step), {"fresh_claim_allowed": True})]
        assert store.load(project.project.id, step.id) is None
        assert len(list(root.glob("archived-*.json"))) == 1
    else:
        assert admitted is False
        assert dispatched == []
        assert store._path(project.project.id, step.id).read_bytes() == before
        assert not list(root.glob("archived-*.json"))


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
    identity = make_execute_identity()
    record = {
        "status": "runtime_event_pending",
        "execution_id": identity.execution_id,
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
    }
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
    submitted_kwargs: list[dict] = []

    class Executor:
        @staticmethod
        def submit(*_args, **kwargs):
            future: Future[str] = Future()
            submitted.append(future)
            submitted_kwargs.append(kwargs)
            return future

    loop.executor = Executor()
    loop._checkpoint_digest_for_record = lambda *_args: "test-digest"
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
    assert submitted_kwargs == [
        {"expected_digest": "test-digest", "admitted_due_at": 0},
        {"expected_digest": "test-digest", "admitted_due_at": 0},
    ]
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
    identity = make_execute_identity()
    record = {
        "status": "runtime_event_pending",
        "execution_id": identity.execution_id,
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
    }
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
        def submit(*_args, **_kwargs):
            future: Future[str] = Future()
            submitted.append(future)
            return future

    loop.executor = Executor()
    loop._checkpoint_digest_for_record = lambda *_args: "test-digest"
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


def _decision_queue_loop(
    ready_count: int, *, trigger: str = "knowledge",
) -> tuple[DispatcherLoop, list[str]]:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()  # One Execute worker slot, two scheduler slots.
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.runtime_project_ids = set()
    loop.project_cursor = 0
    loop.container_manager = SimpleNamespace(container_name=lambda project_id: project_id)
    steps = [
        make_step(f"s{index:03d}").model_copy(update={"worker": None})
        for index in range(1, ready_count + 1)
    ]
    project = make_project(steps=steps)
    project.hints.clear()
    generations = {step.id: 0 for step in steps}
    scheduling = SchedulingProjectDetail(
        project, ready_count, 0, (), trigger, generations, generations, True,
    )
    loop.client = SimpleNamespace(
        get_project_for_scheduling=lambda _id: scheduling,
        export_project=lambda _id: "graph",
    )
    dispatched: list[str] = []

    def dispatch_decision(_project, summary, reason, **_kwargs) -> bool:
        dispatched.append(reason)
        loop.runtime_project_ids.add(summary.id)
        return True

    loop._dispatch_decision = dispatch_decision
    loop._dispatch_execute = lambda *_args, **_kwargs: dispatched.append("execute") or True
    return loop, dispatched


@pytest.mark.parametrize(("execute_slots", "ready_count", "dispatched_task"), [
    (1, 1, "knowledge"), (1, 2, "execute"), (1, 3, "execute"),
    (2, 2, "knowledge"), (2, 3, "execute"),
])
def test_knowledge_decide_uses_available_execute_capacity_plus_margin(
    execute_slots, ready_count, dispatched_task,
) -> None:
    loop, dispatched = _decision_queue_loop(ready_count)
    loop.config.workers[0].max_running = execute_slots
    summary = _summary(
        knowledge_revision=2, acknowledged_knowledge_revision=1,
        step_count=ready_count, unclaimed_step_count=ready_count,
    )
    loop._observe_decision_knowledge([summary])

    assert loop._try_dispatch_project(summary)
    assert dispatched == [dispatched_task]


def test_knowledge_decide_counts_only_claimable_ready_steps() -> None:
    loop, dispatched = _decision_queue_loop(1)
    summary = _summary(knowledge_revision=2, step_count=2, unclaimed_step_count=1)
    scheduling = loop.client.get_project_for_scheduling(summary.id)
    # Looks unclaimed in the body but has no authoritative claimable generation.
    scheduling.project.steps.append(make_step("s002").model_copy(update={"worker": None}))
    loop._observe_decision_knowledge([summary])

    assert loop._try_dispatch_project(summary)
    assert dispatched == ["knowledge"]


@pytest.mark.parametrize("trigger", ["knowledge", None])
def test_claim_pending_with_busy_bound_worker_does_not_count_or_block_fresh_execute(tmp_path, trigger) -> None:
    loop, dispatched = _decision_queue_loop(2, trigger=trigger)
    busy = WorkerConfig(name="busy", type="mock", task_types=["execute"], max_running=1, priority=0)
    loop.config.workers.append(busy)
    loop.futures[Future()] = RunningTask(
        "other-project", "execute", busy.name, None,
        execution_identity=make_execute_identity(), release_key="existing-release-key",
    )
    loop.step_recovery = StepRecoveryStore(tmp_path / "steps")
    summary = _summary(knowledge_revision=2, step_count=2, unclaimed_step_count=2)
    project = loop.client.get_project_for_scheduling(summary.id).project
    step = project.steps[0]
    loop.step_recovery.save({
        "project_id": summary.id, "step_id": step.id, "status": "claim_pending",
        "instance": [project.project.created_at, step.created_at],
        "claim_project_epoch": project.project.project_epoch,
        "worker": busy.name, "worker_identity": worker_identity(busy),
        "submission_key": "submission-key", "release_key": "release-key", "commit_key": "commit-key",
        "runtime_seq": 0, "runtime_terminal_recorded": False, "runtime_terminal_key": "terminal-key",
        "graph_yaml": "graph", "created_at": 0,
    })
    loop._dispatch_execute = lambda _project, _graph, step, **_kwargs: dispatched.append(step.id) or step.id == "s002"
    loop._observe_decision_knowledge([summary])

    assert loop._try_dispatch_project(summary)
    assert dispatched == (["s002"] if trigger is None else ["knowledge"])


def test_knowledge_decide_dispatches_on_next_idle_pass_with_empty_queue() -> None:
    loop, dispatched = _decision_queue_loop(0)

    loop._dispatch_available([_summary(knowledge_revision=1)])

    assert dispatched == ["knowledge"]


@pytest.mark.parametrize("trigger", ["initial", "event", "knowledge"])
def test_scheduler_defers_decision_until_all_project_execute_futures_are_reaped(trigger) -> None:
    loop, dispatched = _decision_queue_loop(0, trigger=trigger)
    loop.config.runtime.max_project_workers = 3
    loop.worker_failure_counts = {}
    summary = _summary(knowledge_revision=1)
    project_futures = [Future(), Future()]
    for future in project_futures:
        loop.futures[future] = RunningTask(
            summary.id, "execute", "test-worker", None,
            execution_identity=make_execute_identity(), release_key="release-key",
        )
    loop.futures[Future()] = RunningTask(
        "other-project", "execute", "other-worker", None, step_id="s001",
        execution_identity=make_execute_identity(), release_key="peer-release-key",
    )

    assert not loop._try_dispatch_project(summary)
    project_futures[0].set_result("success")
    loop._reap_futures()
    assert not loop._try_dispatch_project(summary)
    assert dispatched == []

    project_futures[1].set_result("success")
    loop._reap_futures()
    assert loop._try_dispatch_project(summary)
    assert dispatched == [trigger]


@pytest.mark.parametrize("wait_reason", ["local_execute", "executions_active"])
def test_sufficient_ready_work_still_dispatches_execute_while_decision_waits(tmp_path, wait_reason) -> None:
    loop, dispatched = _decision_queue_loop(2)
    summary = _summary(knowledge_revision=1, working_step_count=1, unclaimed_step_count=2)
    if wait_reason == "local_execute":
        loop.futures[Future()] = RunningTask(
            summary.id, "execute", "other-worker", None, step_id="running-step",
            execution_identity=make_execute_identity(), release_key="release-key",
        )
    else:
        store = loop.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")
        project = loop.client.get_project_for_scheduling(summary.id).project
        worker = loop.config.workers[0]
        record = store.new_record(project.project, worker, "knowledge", worker_identity(worker))
        record.update(reason=wait_reason, claim_attempts=1)
        store.save(record)

    assert loop._try_dispatch_project(summary)
    assert dispatched == ["execute"]


@pytest.mark.parametrize(("trigger", "summary_changes"), [
    ("initial", {"decide_generation": 0, "knowledge_revision": 1}),
    ("event", {"event_seq": 1, "decision_event_pending": True}),
])
def test_initial_and_event_decide_are_not_deferred_by_ready_work(
    trigger, summary_changes,
) -> None:
    loop, dispatched = _decision_queue_loop(2, trigger=trigger)
    summary = _summary(step_count=2, unclaimed_step_count=2, **summary_changes)
    loop._observe_decision_knowledge([summary])

    assert loop._try_dispatch_project(summary)
    assert dispatched == [trigger]


def test_observed_hint_replans_promptly_with_sufficient_ready_work() -> None:
    loop, dispatched = _decision_queue_loop(2)
    pending = _summary(knowledge_revision=2, step_count=2, unclaimed_step_count=2)
    loop._observe_decision_knowledge([pending])
    assert loop._try_dispatch_project(pending)
    assert dispatched == ["execute"]

    hint = pending.model_copy(update={"knowledge_revision": 3, "hint_count": 1})
    loop._observe_decision_knowledge([hint])
    # Hint priority survives a pass where a Decide could not be admitted.
    newer = hint.model_copy(update={"knowledge_revision": 4})
    loop._observe_decision_knowledge([newer])
    assert loop._try_dispatch_project(newer)
    assert dispatched == ["execute", "knowledge"]


def test_hint_added_between_summary_and_scheduling_detail_precedes_execute() -> None:
    loop, dispatched = _decision_queue_loop(2)
    summary = _summary(knowledge_revision=2, acknowledged_knowledge_revision=2, hint_count=0)
    loop._observe_decision_knowledge([summary])
    scheduling = loop.client.get_project_for_scheduling(summary.id)
    scheduling.project.hints.append(Hint(
        id="hint-1", content="Review the fixture again", creator="operator",
        created_at="2026-01-01T00:00:10Z",
    ))

    assert loop._try_dispatch_project(summary)
    assert dispatched == ["knowledge"]


@pytest.mark.parametrize("trigger", ["knowledge", None])
def test_zero_execute_slots_never_defer_decide_or_export_graph(trigger, caplog) -> None:
    loop, dispatched = _decision_queue_loop(1, trigger=trigger)
    loop._dispatch_execute = DispatcherLoop._dispatch_execute.__get__(loop)
    loop.config.workers[0].task_types = ["decide"]
    exported = []
    loop.client.export_project = lambda pid: exported.append(pid) or "graph"
    summary = _summary(knowledge_revision=2, acknowledged_knowledge_revision=1)
    loop._observe_decision_knowledge([summary])

    with caplog.at_level(logging.INFO):
        assert loop._try_dispatch_project(summary) is (trigger is not None)
    assert dispatched == ([trigger] if trigger is not None else [])
    assert exported == []
    assert "Decide deferred: sufficient ready work" not in caplog.text


def test_partial_knowledge_acknowledgement_does_not_reset_staleness(monkeypatch) -> None:
    now = 0.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    loop, dispatched = _decision_queue_loop(2)
    summary = _summary(knowledge_revision=5, acknowledged_knowledge_revision=1)
    loop._observe_decision_knowledge([summary])
    assert loop._try_dispatch_project(summary)

    now = DECIDE_MAX_KNOWLEDGE_WAIT_SECONDS - 1
    partial = summary.model_copy(update={"acknowledged_knowledge_revision": 2})
    loop._observe_decision_knowledge([partial])
    assert loop._try_dispatch_project(partial)
    now += 1
    loop._observe_decision_knowledge([partial])
    assert loop._try_dispatch_project(partial)

    assert dispatched == ["execute", "execute", "knowledge"]


def test_pending_knowledge_forces_decide_at_max_wait_without_reset(monkeypatch, caplog) -> None:
    now = 0.0
    monkeypatch.setattr("cairn.dispatcher.scheduler.loop.time.monotonic", lambda: now)
    loop, dispatched = _decision_queue_loop(2)
    pending = _summary(
        knowledge_revision=2, acknowledged_knowledge_revision=1,
        step_count=2, unclaimed_step_count=2,
    )
    for _ in range(loop.config.runtime.max_workers):
        loop.futures[Future()] = RunningTask("other", "runtime_event", None, None)
    loop._dispatch_available([pending])  # Observe the gap even when all slots are full.
    assert dispatched == []
    loop.futures.clear()

    with caplog.at_level(logging.INFO):
        now = DECIDE_MAX_KNOWLEDGE_WAIT_SECONDS - 1
        newer = pending.model_copy(update={
            "knowledge_revision": 3, "planning_revision": 5, "event_seq": 7,
            "decide_generation": 2, "decision_event_pending": True,
        })
        loop._observe_decision_knowledge([newer])
        assert loop._try_dispatch_project(newer)
        loop._clear_project_log_state(newer.id)  # Normal Execute activity must not reset dedup.
        assert loop._try_dispatch_project(newer)
        assert dispatched == ["execute", "execute"]

        now += 1
        loop._observe_decision_knowledge([newer])
        assert loop._try_dispatch_project(newer)
        assert loop._try_dispatch_project(newer)
        assert dispatched == ["execute", "execute", "knowledge", "knowledge"]
        assert caplog.text.count("Decide deferred: sufficient ready work") == 1
        assert caplog.text.count("Decide forced: max staleness") == 1

        acknowledged = newer.model_copy(update={
            "acknowledged_knowledge_revision": 3, "knowledge_revision": 4,
        })
        loop._observe_decision_knowledge([acknowledged])
        assert loop._try_dispatch_project(acknowledged)
        assert dispatched[-1] == "execute"
        assert caplog.text.count("Decide deferred: sufficient ready work") == 2


def _historical_execute_state(project, step, record) -> ExecuteExecutionState:
    return ExecuteExecutionState(
        project_id=project.project.id,
        step_id=step.id,
        execution_id=record["execution_id"],
        owner_actor="service:dispatcher",
        project_epoch=record["project_epoch"],
        generation=record["generation"],
        status="expired",
        current=False,
        project_status=project.project.status,
    )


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


def _failed_terminal_recovery_record(project, step, *, project_epoch: int = 0) -> dict:
    record = _summary_pending_recovery_record(project, step, project_epoch=project_epoch)
    record.update(
        status="needs_attention",
        session=None,
        runtime_seq=1,
        runtime_terminal_recorded=True,
        runtime_event={
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "payload": {"outcome": "cancelled", "exit_code": None, "reason": "failed"},
        },
        post_event_status="needs_attention",
        runtime_event_outcome="cancelled",
        last_outcome="cancelled",
        cleanup_confirmed=True,
        reason="cancelled",
    )
    return record


def test_execute_authority_lost_archives_journal_and_allows_cleanup_reclaim(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cairn.db")
    headers = configure_authenticated_test_client(monkeypatch)
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now)
    heartbeats: list[int] = []
    outcomes: list[str] = []

    with TestClient(app, headers=headers) as http:
        def request(method, url, *, json, headers, allow_redirects, **_kwargs):
            response = http.request(method, url, json=json, headers=headers, follow_redirects=allow_redirects)
            if url.endswith("/heartbeat"):
                heartbeats.append(response.status_code)
            return response

        client = CairnClient("http://testserver")
        monkeypatch.setattr(client, "_session", lambda: SimpleNamespace(request=request))
        created = http.post(
            "/projects", headers={"Idempotency-Key": "project"},
            json={"title": "test", "origin": "start", "goal": "finish"},
        )
        assert created.status_code == 201, created.text
        pid = created.json()["project"]["id"]
        created = http.post(f"/projects/{pid}/steps", json={
            "from": ["origin"], "description": "test", "creator": "decider",
        })
        assert created.status_code == 201, created.text
        sid = created.json()["id"]
        config = make_config()
        worker = config.workers[0]
        worker.type = "pi"
        claim = client.claim_step(pid, sid, worker.name, "claim", expected_project_epoch=0)
        assert claim.ok, claim.text
        identity = ExecuteIdentity.from_headers(claim.headers)
        cancelled = client.release_step(pid, sid, worker.name, identity, "server-fence")
        assert cancelled.ok, cancelled.text
        with db.get_conn() as conn:
            assert conn.execute(
                "SELECT status FROM executions WHERE execution_id = ?", (identity.execution_id,),
            ).fetchone()["status"] == "cancelled"
        project = ProjectDetail.model_validate(http.get(f"/projects/{pid}").json())
        step = next(item for item in project.steps if item.id == sid)
        record = _summary_pending_recovery_record(project, step, project_epoch=identity.project_epoch)
        cleanup = {
            "process_count": 1, "confirmed_count": 0, "confirmed_empty": False,
            "pipes_drained": False, "supervisor_id": None,
        }
        record.update(
            execution_id=identity.execution_id,
            generation=identity.generation,
            lease_expires_at=identity.lease_expires_at,
            worker_identity=worker_identity(worker),
            graph_yaml="graph",
            summary_attempts=0,
            cleanup_observation=cleanup,
        )
        store = StepRecoveryStore(tmp_path / "steps")
        store.save(record)

        class InlineExecutor:
            def submit(self, function, *args, **kwargs):
                outcome = function(*args, **kwargs)
                outcomes.append(outcome)
                future = Future()
                future.set_result(outcome)
                return future

        loop = DispatcherLoop.__new__(DispatcherLoop)
        loop.config = config
        loop.client = client
        loop.step_recovery = store
        loop.futures = {}
        loop.runtime_project_ids = set()
        loop._log_state = {}
        loop.executor = InlineExecutor()
        loop.container_manager = SimpleNamespace(
            ensure_running=lambda *_: pytest.fail("fenced summary must not start a worker"),
        )
        loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(worker, [], [], [], [], [])
        for _ in range(4):
            loop._dispatch_execute(project, "graph", step, fresh_claim_allowed=False)
            loop.futures.clear()
            now += 301

        terminal = client.record_runtime_event(
            pid, identity, 1, "runtime_terminal",
            {"outcome": "failed", "exit_code": None, "reason": "authority_transferred"},
            "cleanup-terminal",
        )
        cleanup_result = client.record_runtime_event(
            pid, identity, 2, "cleanup_confirmed",
            {
                "supervisor_id": "host-supervisor", "processes_remaining": 0,
                "reaped": True, "pipes_drained": True,
                "note": "process tree observed stopped",
            },
            "cleanup-confirmed",
        )
        reclaimed = client.claim_step(
            pid, sid, worker.name, "reclaim", expected_project_epoch=identity.project_epoch,
        )

    assert heartbeats == [409]
    assert outcomes == ["failed"]
    assert terminal.ok and cleanup_result.ok
    assert reclaimed.ok
    assert ExecuteIdentity.from_headers(reclaimed.headers).generation == identity.generation + 3
    assert store.load(pid, sid) is None
    [archive] = store.root.glob("archived-*.json")
    archived = json.loads(archive.read_text())
    assert archived["status"] == "summary_pending"
    assert archived["summary_attempts"] == 0
    assert archived["cleanup_observation"] == cleanup


def test_stopped_summary_recovery_prepares_terminal_and_cleanup_delivery(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.status = "stopped"
    project.project.project_epoch = 1
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        legacy_note="café",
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
    checkpoint_path = store._path(project.project.id, step.id)
    checkpoint_path.write_bytes(checkpoint_path.read_text(encoding="utf-8").encode("cp1252"))
    assert b"caf\xe9" in checkpoint_path.read_bytes()
    observations = []
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.client = SimpleNamespace(
        get_execute_execution_state=lambda *args: observations.append(args) or ApiResult(
            200, _historical_execute_state(project, step, record),
        ),
    )

    prepared = loop._prepare_execute_cleanup_recovery(project, step, record, None)

    assert len(observations) == 1
    assert prepared["status"] == "runtime_event_pending"
    assert prepared["post_event_status"] == "needs_attention"
    assert prepared["runtime_event_outcome"] == "failed"
    assert prepared["runtime_event"]["payload"]["outcome"] == "lost"
    assert prepared["cleanup_payload"]["supervisor_id"] == "windows-job-object-v1"
    assert store.load(project.project.id, step.id)["status"] == "runtime_event_pending"


def test_stopped_projection_requires_exact_state_to_confirm_still_stopped(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.status = "stopped"
    project.project.project_epoch = 1
    store = StepRecoveryStore(tmp_path / "stopped-resumed")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_confirmed=False,
    )
    store.save(record)
    resumed = replace(_historical_execute_state(project, step, record), project_status="active")
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
    loop.client = SimpleNamespace(
        get_execute_execution_state=lambda *_args: ApiResult(200, resumed),
    )

    prepared = loop._prepare_execute_cleanup_recovery(project, step, record, None)

    assert prepared["status"] == "summary_pending"
    assert "runtime_event" not in prepared
    assert store.load(project.project.id, step.id)["status"] == "summary_pending"


def test_stopped_abandoned_step_can_publish_event_only_historical_proof(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None, "abandoned": True})
    project = make_project(steps=[step])
    project.project.status = "stopped"
    project.project.project_epoch = 1
    store = StepRecoveryStore(tmp_path / "stopped-abandoned")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_confirmed=False,
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
    loop.client = SimpleNamespace(
        get_execute_execution_state=lambda *_args: ApiResult(
            200, _historical_execute_state(project, step, record),
        ),
    )

    prepared = loop._prepare_execute_cleanup_recovery(project, step, record, None)

    assert prepared["status"] == "runtime_event_pending"
    assert prepared["runtime_event"]["payload"]["outcome"] == "lost"


def test_active_abandoned_step_remains_blocked_from_event_only_recovery(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None, "abandoned": True})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "active-abandoned")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_confirmed=False,
    )
    store.save(record)
    scheduling = SchedulingProjectDetail(
        project, 0, 1, (step.id,), None,
        {step.id: record["generation"] + 1}, {}, True,
    )
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
    loop.client = SimpleNamespace(
        get_execute_execution_state=lambda *_args: pytest.fail(
            "active abandoned Step must not request historical authority"
        ),
    )

    prepared = loop._prepare_execute_cleanup_recovery(
        project, step, record, scheduling,
    )

    assert prepared["status"] == "summary_pending"
    assert "runtime_event" not in prepared


def test_historical_state_cas_preserves_concurrent_replacement_checkpoint(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.status = "stopped"
    project.project.project_epoch = 1
    store = StepRecoveryStore(tmp_path / "state-cas")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_confirmed=False,
    )
    store.save(record)
    replacement = {
        **record,
        "execution_id": "00000000-0000-4000-8000-000000000002",
        "status": "runtime_event_pending",
        "runtime_event": {
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "payload": {"outcome": "lost", "exit_code": None, "reason": "replacement"},
        },
        "post_event_status": "needs_attention",
        "runtime_event_outcome": "failed",
    }
    replacement_bytes = b""

    def replace_during_state_get(*_args):
        nonlocal replacement_bytes
        store.save(replacement)
        replacement_bytes = store._path(project.project.id, step.id).read_bytes()
        return ApiResult(200, _historical_execute_state(project, step, record))

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
    loop.client = SimpleNamespace(get_execute_execution_state=replace_during_state_get)

    prepared = loop._prepare_execute_cleanup_recovery(project, step, record, None)

    assert store._path(project.project.id, step.id).read_bytes() == replacement_bytes
    assert prepared is None


def test_direct_stopped_recovery_invalidates_replaced_candidate(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.status = "stopped"
    store = StepRecoveryStore(tmp_path / "direct-stopped-cas")
    admitted = _summary_pending_recovery_record(project, step, project_epoch=0)
    store.save(admitted)
    replacement = {**admitted, "retry_after": time.time() + 3600}
    store.save(replacement)
    before = store._path(project.project.id, step.id).read_bytes()
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store

    prepared = loop._prepare_stopped_cleanup_recovery(project, admitted)

    assert prepared is None
    assert store._path(project.project.id, step.id).read_bytes() == before


def test_checkpoint_digest_rejects_duplicate_member_replacement(tmp_path, monkeypatch) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.status = "stopped"
    store = StepRecoveryStore(tmp_path / "duplicate-digest")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_confirmed=False,
    )
    store.save(record)
    path = store._path(project.project.id, step.id)
    canonical = path.read_bytes()
    duplicate = canonical.replace(
        b'"status": "summary_pending"',
        b'"status": "running", "status": "summary_pending"',
        1,
    )
    assert duplicate != canonical
    original_load_with_digest = store.load_with_digest

    def replace_before_digest(project_id, step_id):
        path.write_bytes(duplicate)
        return original_load_with_digest(project_id, step_id)

    monkeypatch.setattr(store, "load_with_digest", replace_before_digest)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
    loop.client = SimpleNamespace(
        get_execute_execution_state=lambda *_args: pytest.fail(
            "ambiguous replacement must not reach exact execution state"
        ),
    )

    prepared = loop._prepare_execute_cleanup_recovery(project, step, record, None)

    assert prepared is None
    assert path.read_bytes() == duplicate


@pytest.mark.parametrize("candidate_kind", ["sdk", "pending"])
def test_preparation_cas_miss_invalidates_runtime_candidate_for_scan(
    tmp_path, monkeypatch, candidate_kind,
) -> None:
    step = make_step().model_copy(update={"worker": None, "to": None})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / f"cas-miss-{candidate_kind}")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_confirmed=False,
    )
    if candidate_kind == "sdk":
        record.update(
            status="running",
            session=None,
            sdk_domain_finished=True,
            sdk_outcome_fact_id="f-sdk",
        )
    else:
        record.update(
            status="runtime_event_pending",
            runtime_event={
                "runtime_seq": 1,
                "type": "runtime_terminal",
                "payload": {"outcome": "lost", "exit_code": None, "reason": "candidate-a"},
            },
            post_event_status="needs_attention",
            runtime_event_outcome="failed",
        )
    store.save(record)
    replacement = {**record, "retry_after": time.time() + 3600}
    replacement_bytes = b""
    original_save_if_digest = store.save_if_digest
    races = 0

    def replace_then_compare(value, digest):
        nonlocal replacement_bytes, races
        races += 1
        assert races == 1
        StepRecoveryStore(store.root).save(replacement)
        replacement_bytes = store._path(project.project.id, step.id).read_bytes()
        return original_save_if_digest(value, digest)

    monkeypatch.setattr(store, "save_if_digest", replace_then_compare)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
    loop.futures = {}
    loop._project_running_task_count = lambda _project_id: 0
    loop._project_running_execute_steps = lambda _project_id: set()
    loop.client = SimpleNamespace(get_project_without_evidence=lambda _pid: project)
    loop._project_scheduling_view = lambda _summary: (
        project,
        SchedulingProjectDetail(project, 1, 0, (), None),
        True,
    )
    loop.executor = SimpleNamespace(
        submit=lambda *_args, **_kwargs: pytest.fail("invalidated candidate must not dispatch")
    )

    assert loop._try_dispatch_runtime_event(_summary(step_count=1)) is False
    assert races == 1
    assert store._path(project.project.id, step.id).read_bytes() == replacement_bytes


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

    pending = loop._prepare_execute_cleanup_recovery(project, step, record, None)
    assert pending["retry_after"] == 12345.0

    pending.update(
        status="needs_attention",
        reason="cleanup_event_rejected",
        cleanup_delivery_blocked=True,
        retry_after=0,
    )
    blocked = loop._prepare_execute_cleanup_recovery(project, step, pending, None)
    assert blocked["status"] == "needs_attention"
    assert blocked["cleanup_delivery_blocked"] is True


def test_windows_terminal_receipt_queues_cleanup_on_later_tick(tmp_path) -> None:
    step = make_step()
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="done",
        runtime_seq=1,
        runtime_terminal_recorded=True,
        runtime_event={
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "payload": {"outcome": "success", "exit_code": 0, "reason": None},
        },
        post_event_status="done",
        runtime_event_outcome="success",
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_confirmed=False,
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)

    prepared = loop._prepare_execute_cleanup_recovery(project, step, record, None)

    assert prepared["status"] == "cleanup_event_pending"
    assert prepared["cleanup_event"]["runtime_seq"] == 2
    assert prepared["cleanup_event"]["type"] == "cleanup_confirmed"
    assert prepared["cleanup_post_event_status"] == "done"
    assert store.load(project.project.id, step.id)["status"] == "cleanup_event_pending"


def test_active_execute_proof_imports_before_exact_non_runnable_projection(tmp_path) -> None:
    step = make_step()
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        cleanup_observation={
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        cleanup_confirmed=False,
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)

    # An assigned Step is still runnable, so proof is imported but no lost
    # terminal is synthesized.
    assigned = SchedulingProjectDetail(
        project, 0, 0, (), None, {step.id: record["generation"]},
        {step.id: record["generation"]},
    )
    prepared = loop._prepare_execute_cleanup_recovery(
        project, step, record, assigned,
    )
    assert prepared["status"] == "summary_pending"
    assert prepared["cleanup_payload"]["supervisor_id"] == "windows-job-object-v1"
    assert "runtime_event" not in prepared


def test_lost_terminal_requires_exact_execution_generation_fence(tmp_path) -> None:
    observation = {
        "process_count": 1,
        "confirmed_count": 1,
        "confirmed_empty": True,
        "pipes_drained": True,
        "supervisor_id": "windows-job-object-v1",
    }
    cases = (
        ("assigned", False, 0, (), {"s001": 1}, "summary_pending"),
        ("ordinary-current", True, 0, (), {"s001": 1}, "runtime_event_pending"),
        ("reconciliation-stale", True, 1, ("s001",), {"s001": 1}, "summary_pending"),
        ("reconciliation-mismatch", True, 1, ("s001",), {"s001": 3}, "summary_pending"),
        ("reconciliation-missing", True, 1, ("s001",), {}, "summary_pending"),
        ("reconciliation-exact", True, 1, ("s001",), {"s001": 2}, "runtime_event_pending"),
        ("old-server", True, 1, ("s001",), {}, "summary_pending"),
        ("incomplete-sample", True, 65, ("s001",), {"s001": 2}, "summary_pending"),
    )
    for name, unassigned, reconciliation_count, sample, generations, expected in cases:
        step = make_step().model_copy(update={"worker": None if unassigned else "test-worker"})
        project = make_project(steps=[step])
        store = StepRecoveryStore(tmp_path / name)
        record = _summary_pending_recovery_record(project, step, project_epoch=0)
        record.update(cleanup_observation=observation, cleanup_confirmed=False)
        store.save(record)
        loop = DispatcherLoop.__new__(DispatcherLoop)
        loop.step_recovery = store
        loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
        loop.client = SimpleNamespace(
            get_execute_execution_state=lambda *_args: ApiResult(
                200, _historical_execute_state(project, step, record),
            ),
        )
        authoritative = (
            {
                step_id: generation
                for step_id, generation in generations.items()
                if step_id not in sample
            }
            if reconciliation_count <= 64
            else {}
        )
        scheduling = SchedulingProjectDetail(
            project, 0, reconciliation_count, sample, None, generations,
            authoritative,
            bool(generations) and reconciliation_count <= 64,
        )

        prepared = loop._prepare_execute_cleanup_recovery(
            project, step, record, scheduling,
        )
        assert prepared["status"] == expected, name
        assert prepared["cleanup_payload"]["supervisor_id"] == "windows-job-object-v1"


def test_execute_epoch_normalization_preserves_isolation_sentinel_bytes(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 2
    store = StepRecoveryStore(tmp_path / "isolated")
    sentinel = {
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "needs_attention",
        "reason": "checkpoint_identity_isolated",
        "instance": ["isolated-project", "isolated-step"],
        "worker": "isolated",
        "worker_identity": "isolated",
        "submission_key": "isolated-submission",
        "release_key": "isolated-release",
        "commit_key": "isolated-commit",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "isolated-terminal",
        "claim_attempts": 0,
        "summary_attempts": 0,
        "commit_attempts": 0,
        "created_at": 0,
        "retry_after": 0,
        "execution_id": None,
    }
    store.save(sentinel)
    path = store._path(project.project.id, step.id)
    before = path.read_bytes()
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store

    normalized = loop._normalize_execute_recovery_epoch(project, step, store.load(
        project.project.id, step.id,
    ))

    assert normalized is not None
    assert normalized["reason"] == "checkpoint_identity_isolated"
    assert path.read_bytes() == before


@pytest.mark.parametrize("quarantined", [False, True])
def test_pre_claim_attention_archives_only_when_server_step_is_claimable(
    tmp_path, quarantined: bool,
) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    if quarantined:
        project.reconciliation_required_step_ids = [step.id]
    worker = make_config().workers[0]
    store = StepRecoveryStore(tmp_path / f"pre-claim-{'quarantined' if quarantined else 'claimable'}")
    record = {
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "needs_attention",
        "instance": [project.project.created_at, step.created_at],
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "submission_key": "pre-claim-submission",
        "claim_project_epoch": 0,
        "release_key": "pre-claim-release",
        "commit_key": "pre-claim-commit",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "pre-claim-runtime-terminal",
        "cleanup_confirmed": False,
        "cleanup_event_key": "pre-claim-cleanup",
        "created_at": 1.0,
        "retry_after": 0,
        "execution_id": None,
    }
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_ordinary_step_generations = {
        project.project.id: {step.id: record["claim_project_epoch"] + 2},
    }

    assert loop._step_ready(
        project.project.id, step.id, project=project, step=step,
    ) is not quarantined
    assert (store.load(project.project.id, step.id) is not None) is quarantined
    assert len(list(store.root.glob("archived-*.json"))) == (0 if quarantined else 1)


def test_payload_bearing_attention_replays_commit_at_current_generation(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "attention-commit")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="needs_attention",
        reason="commit_failed",
        payload={"description": "validated frozen result"},
        session=None,
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_step_generations = {
        project.project.id: {step.id: record["generation"]},
    }

    normalized = loop._normalize_execute_recovery_epoch(
        project, step, store.load(project.project.id, step.id),
    )

    assert normalized is not None
    assert normalized["status"] == "commit_pending"
    assert "reason" not in normalized
    assert store.load(project.project.id, step.id)["status"] == "commit_pending"

    loop.futures = {}
    loop.client = SimpleNamespace(get_project_without_evidence=lambda _project_id: project)
    submitted = []
    loop.executor = SimpleNamespace(
        submit=lambda *args, **kwargs: submitted.append((args, kwargs)) or Future(),
    )

    assert loop._try_dispatch_execute_commit_replay(_summary()) is True
    assert submitted[0][0][0].__name__ == "run_execute_commit_replay"
    assert next(iter(loop.futures.values())).task_type == "execute_commit_replay"


def test_payload_bearing_attention_archives_when_server_generation_advanced(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "stale-attention-commit")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="needs_attention",
        reason="commit_failed",
        payload={"description": "stale frozen result"},
        session=None,
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop._scheduling_step_generations = {
        project.project.id: {step.id: record["generation"] + 1},
    }

    assert loop._normalize_execute_recovery_epoch(
        project, step, store.load(project.project.id, step.id),
    ) is None
    assert store.load(project.project.id, step.id) is None
    assert len(list(store.root.glob("archived-*.json"))) == 1


def test_payload_bearing_attention_archives_malformed_payload(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "malformed-attention-commit")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="needs_attention",
        reason="commit_failed",
        payload={"finding": {}},
        session=None,
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store

    assert loop._normalize_execute_recovery_epoch(
        project, step, store.load(project.project.id, step.id),
    ) is None
    assert store.load(project.project.id, step.id) is None
    assert len(list(store.root.glob("archived-*.json"))) == 1


def test_automatic_retry_archives_terminal_failure_only_after_server_g_plus_two(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "automatic-retry")
    record = _failed_terminal_recovery_record(project, step)
    assert record["execution_id"] is not None
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_ordinary_step_generations = {
        project.project.id: {step.id: record["generation"] + 1},
    }

    assert loop._step_ready(project.project.id, step.id, project=project, step=step) is False
    assert store.load(project.project.id, step.id) is not None

    loop._scheduling_ordinary_step_generations[project.project.id][step.id] += 1
    assert loop._step_ready(project.project.id, step.id, project=project, step=step) is True
    assert store.load(project.project.id, step.id) is None
    assert len(list(store.root.glob("archived-*.json"))) == 1


def test_v22_migrated_terminal_checkpoint_without_cleanup_marker_with_retained_session_archives(
    tmp_path,
) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "migrated-retry")
    record = _failed_terminal_recovery_record(project, step)
    record["cleanup_confirmed"] = False
    record["session"] = "retained-provider-session"
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_ordinary_step_generations = {
        project.project.id: {step.id: record["generation"] + 2},
    }

    assert loop._step_ready(project.project.id, step.id, project=project, step=step) is True
    assert store.load(project.project.id, step.id) is None


def test_more_than_sixty_four_migrated_terminal_checkpoints_all_archive(tmp_path) -> None:
    steps = [
        make_step().model_copy(update={"id": f"s{index:03d}", "worker": None})
        for index in range(65)
    ]
    project = make_project(steps=steps)
    store = StepRecoveryStore(tmp_path / "many-migrated-retries")
    generations = {}
    for step in steps:
        record = _failed_terminal_recovery_record(project, step)
        record["cleanup_confirmed"] = False
        store.save(record)
        generations[step.id] = record["generation"] + 2
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_ordinary_step_generations = {project.project.id: generations}

    assert all(
        loop._step_ready(project.project.id, step.id, project=project, step=step)
        for step in steps
    )
    assert len(list(store.root.glob("archived-*.json"))) == 65


def test_execute_recovery_archive_cas_miss_preserves_commit_pending_replacement(
    tmp_path, monkeypatch,
) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 2
    store = StepRecoveryStore(tmp_path / "archive-cas")
    record = _failed_terminal_recovery_record(project, step)
    store.save(record)
    replacement = {
        **record,
        "status": "commit_pending",
        "payload": {"description": "newer frozen receipt"},
        "retry_after": 0,
    }
    replacement_bytes = b""
    original_archive = store.archive_if_digest

    def replace_before_archive(project_id, step_id, expected_digest):
        nonlocal replacement_bytes
        StepRecoveryStore(store.root).save(replacement)
        replacement_bytes = store._path(project_id, step_id).read_bytes()
        return original_archive(project_id, step_id, expected_digest)

    monkeypatch.setattr(store, "archive_if_digest", replace_before_archive)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_ordinary_step_generations = {
        project.project.id: {step.id: record["generation"] + 2},
    }

    assert loop._step_ready(
        project.project.id, step.id, project=project, step=step,
    ) is False
    assert store._path(project.project.id, step.id).read_bytes() == replacement_bytes
    assert store.load(project.project.id, step.id)["status"] == "commit_pending"
    assert not list(store.root.glob("archived-*.json"))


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

    assert loop._dispatch_execute(
        project, "graph", step, fresh_claim_allowed=False,
    ) is False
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
    loop._scheduling_ordinary_step_generations = {project.project.id: {step.id: 2}}

    assert loop._step_ready(
        project.project.id, step.id, project=project, step=step,
    ) is False
    saved = store.load(project.project.id, step.id)
    assert saved is not None
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == "stale_project_epoch"


def test_rolled_preclaim_cannot_allocate_new_key_without_fresh_admission(
    tmp_path,
) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 2
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="claim_pending",
        execution_id=None,
        claim_project_epoch=0,
        submission_key="epoch-zero-key",
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_ordinary_step_generations = {project.project.id: {}}
    loop._select_worker = lambda *_args, **_kwargs: pytest.fail(
        "fresh admission must be checked before worker selection"
    )

    assert loop._dispatch_execute(
        project,
        "graph",
        step,
        fresh_claim_allowed=False,
    ) is False
    assert store.load(project.project.id, step.id) is None
    archived = list(store.root.glob("archived-*.json"))
    assert len(archived) == 1
    assert "epoch-zero-key" in archived[0].read_text()


def test_claim_pending_without_current_admission_uses_receipt_only(
    tmp_path,
) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "receipt-only")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="claim_pending",
        execution_id=None,
        claim_project_epoch=0,
        submission_key="stable-receipt-key",
    )
    store.save(record)

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    worker = loop.config.workers[0]
    loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
        worker=worker,
        blocked_busy=[],
        blocked_unhealthy=[],
        blocked_rejected=[],
        blocked_failed=[],
        blocked_task_type=[],
    )
    receipt_calls: list[tuple[str, str, str, str, int]] = []

    class Client:
        @staticmethod
        def claim_step(*_args, **_kwargs):
            raise AssertionError("a receipt retry must not create an execution")

        @staticmethod
        def replay_step_claim_receipt(*args, expected_project_epoch):
            receipt_calls.append((*args, expected_project_epoch))
            return ApiResult(
                409,
                {"detail": {"code": "CLAIM_RECEIPT_NOT_FOUND"}},
            )

    loop.client = Client()
    loop._clear_log_state = lambda _scope: None
    before_miss = time.time()

    assert loop._dispatch_execute(
        project, "graph", step, fresh_claim_allowed=False,
    ) is False
    assert receipt_calls == [(
        project.project.id,
        step.id,
        worker.name,
        "stable-receipt-key",
        project.project.project_epoch,
    )]
    saved = store.for_step(project, step)
    assert saved is not None
    assert saved["status"] == "claim_pending"
    assert saved["reason"] == "claim_receipt_not_committed"
    assert saved["submission_key"] == "stable-receipt-key"
    assert saved["retry_after"] >= (
        before_miss + loop.config.runtime.interval + 1
    )


@pytest.mark.parametrize(("reason", "replay_supported"), [
    ("claim_receipt_not_committed", True),
    ("claim_response_invalid", False),
    ("claim_receipt_replay_unsupported", False),
    ("claim_receipt_replay_unsupported", True),
])
def test_unreplayable_receipt_journal_yields_to_lower_admitted_step(
    tmp_path, reason: str, replay_supported: bool,
) -> None:
    blocked = make_step().model_copy(update={
        "worker": "other-worker",
        "priority": 100,
    })
    admitted = make_step().model_copy(update={
        "id": "s002",
        "worker": None,
        "priority": 1,
    })
    project = make_project(steps=[blocked, admitted])
    store = StepRecoveryStore(tmp_path / "receipt-yield")
    record = _summary_pending_recovery_record(project, blocked, project_epoch=0)
    record.update(
        status="claim_pending",
        execution_id=None,
        claim_project_epoch=0,
        submission_key="blocked-receipt-key",
        reason=reason,
        retry_after=0,
    )
    store.save(record)
    scheduling = SchedulingProjectDetail(
        project,
        1,
        0,
        (),
        None,
        {admitted.id: 0},
        {admitted.id: 0},
        True,
        claim_receipt_replay_supported=replay_supported,
    )

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.step_recovery = store
    loop.decision_recovery = None
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.container_manager = SimpleNamespace(
        container_name=lambda project_id: project_id,
    )
    scheduling_views = [scheduling]
    loop._project_scheduling_view = lambda _summary: (
        project, scheduling_views[0], True,
    )
    loop.client = SimpleNamespace(
        export_project=lambda _project_id: "graph",
        replay_step_claim_receipt=lambda *_args: pytest.fail(
            "a definitive miss must await fresh admission"
        ),
    )
    dispatched: list[tuple[str, bool]] = []
    loop._dispatch_execute = (
        lambda _project, _graph, step, *, fresh_claim_allowed:
            dispatched.append((step.id, fresh_claim_allowed)) or True
    )

    assert loop._try_dispatch_project(_summary(
        step_count=2,
        working_step_count=1,
        unclaimed_step_count=1,
    )) is True
    assert dispatched == [(admitted.id, True)]
    assert store.for_step(project, blocked)["submission_key"] == (
        "blocked-receipt-key"
    )

    if replay_supported:
        scheduling_views[0] = SchedulingProjectDetail(
            project,
            0,
            0,
            (),
            None,
            {},
            {},
            True,
            claim_receipt_replay_supported=True,
        )
        assert loop._try_dispatch_project(_summary(
            step_count=2,
            working_step_count=2,
            unclaimed_step_count=0,
        )) is True
        assert dispatched[-1] == (blocked.id, False)


def test_execute_recovery_after_safe_resume_starts_fresh_claim(tmp_path) -> None:
    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step])
    project.project.project_epoch = 2
    store = StepRecoveryStore(tmp_path / "recovery")
    resumed_record = _failed_terminal_recovery_record(project, step)
    store.save(resumed_record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = store
    loop._log_state = {}
    loop._scheduling_ordinary_step_generations = {project.project.id: {step.id: 3}}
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
            "claim_step": lambda _self, *_args, **_kwargs: ApiResult(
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
    assert loop._dispatch_execute(
        project, "graph", step, fresh_claim_allowed=True,
    ) is True

    record = store.for_step(project, step)
    assert record is not None
    assert record["project_epoch"] == 2
    assert record["execution_id"] == new_identity.execution_id
    assert submitted
    archived = list((tmp_path / "recovery").glob("archived-*.json"))
    assert archived
    assert '"last_outcome": "cancelled"' in archived[0].read_text()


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
    loop._scheduling_ordinary_step_generations = {project.project.id: {step.id: 3}}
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
        {"claim_step": lambda _self, *_args, **_kwargs: ApiResult(200, {}, headers={})},
    )()
    loop.executor = type(
        "Executor",
        (),
        {"submit": lambda _self, *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("malformed claim must not submit")
        )},
    )()
    project = make_project(steps=[make_step()])

    assert loop._dispatch_execute(
        project, "graph", project.steps[0], fresh_claim_allowed=True,
    ) is False


@pytest.mark.parametrize(
    "mutation",
    [
        "route_value", "env_mapping", "missing_key", "missing_profile",
        "provider_whitespace", "model_whitespace", "sdk_cli_command",
        "pi_cli_type", "nul_api_key", "surrogate_env",
    ],
)
def test_dispatch_execute_rejects_mutated_sdk_routing_without_stopping_scheduler(
    mutation: str,
) -> None:
    worker = WorkerConfig.model_validate({
        "name": "pi-sdk", "type": "pi", "pi_execute_backend": "sdk",
        "task_types": ["execute"], "max_running": 1, "priority": 0,
        "env": {
            "PI_SDK_CUSTOM_PROVIDER": "commandcode-v1",
            "PI_PROVIDER": "rabbit-commandcode",
            "PI_MODEL": "deepseek/deepseek-v4.1-flash",
            "PI_API_KEY": "secret",
            "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
            "PI_PROVIDER_API": "openai-completions",
            "PI_PROVIDER_AUTH_HEADER": "true",
            "PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1"}',
        },
    })
    if mutation == "route_value":
        worker.env = {**worker.env, "PI_BASE_URL": None}
    elif mutation == "env_mapping":
        worker.env = None
    elif mutation == "missing_key":
        worker.env = {key: value for key, value in worker.env.items() if key != "PI_API_KEY"}
    elif mutation == "missing_profile":
        worker.env = {
            key: worker.env[key] for key in ("PI_PROVIDER", "PI_MODEL", "PI_API_KEY")
        }
    elif mutation == "provider_whitespace":
        worker.env = {**worker.env, "PI_PROVIDER": " rabbit-commandcode "}
    elif mutation == "model_whitespace":
        worker.env = {**worker.env, "PI_MODEL": " deepseek/deepseek-v4.1-flash "}
    elif mutation == "sdk_cli_command":
        worker.env = {**worker.env, "PI_CLI_COMMAND_JSON": '["pi"]'}
    elif mutation == "pi_cli_type":
        worker.env = {**worker.env, "PI_CLI": 1}
    elif mutation == "nul_api_key":
        worker.env = {**worker.env, "PI_API_KEY": "secret\x00suffix"}
    else:
        worker.env = {**worker.env, "HOME": "invalid\ud800home"}
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.step_recovery = None
    loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
        worker=worker,
        blocked_busy=[], blocked_unhealthy=[], blocked_rejected=[],
        blocked_failed=[], blocked_task_type=[],
    )
    loop.client = type(
        "Client",
        (),
        {"claim_step": lambda _self, *_args: pytest.fail(
            "invalid worker must be rejected before claiming"
        )},
    )()
    project = make_project(steps=[make_step()])

    assert loop._dispatch_execute(
        project, "graph", project.steps[0], fresh_claim_allowed=True,
    ) is False


def test_dispatch_execute_submits_validated_sdk_snapshot_when_live_worker_mutates_during_claim() -> None:
    live_worker = WorkerConfig.model_validate({
        "name": "pi-sdk", "type": "pi", "pi_execute_backend": "sdk",
        "task_types": ["execute"], "max_running": 1, "priority": 0,
        "env": {
            "PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret",
        },
    })
    expected_identity = worker_identity(live_worker)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config().model_copy(update={"workers": [live_worker]})
    loop.step_recovery = None
    loop._select_worker = lambda *_args, **_kwargs: WorkerSelection(
        worker=live_worker,
        blocked_busy=[], blocked_unhealthy=[], blocked_rejected=[],
        blocked_failed=[], blocked_task_type=[],
    )
    identity = make_execute_identity()

    class Client:
        @staticmethod
        def claim_step(*_args, expected_project_epoch):
            assert expected_project_epoch == identity.project_epoch
            live_worker.env = {**live_worker.env, "PI_API_KEY": "secret\x00mutated"}
            return ApiResult(
                200, {}, headers=identity.request_headers()
                | {"X-Rabbit-Lease-Expires-At": identity.lease_expires_at},
            )

    loop.client = Client()
    submitted = []
    loop.executor = type(
        "Executor", (), {
            "submit": lambda _self, *args, **_kwargs: submitted.append((args, _kwargs))
            or Future(),
        },
    )()
    loop.container_manager = object()
    loop.futures = {}
    loop.runtime_project_ids = set()
    loop._clear_log_state = lambda _scope: None
    loop._clear_project_log_state = lambda _project_id: None
    project = make_project(steps=[make_step()])

    assert loop._dispatch_execute(
        project, "graph", project.steps[0], fresh_claim_allowed=True,
    ) is True

    task_worker = submitted[0][0][7]
    assert task_worker is not live_worker
    assert task_worker.env["PI_API_KEY"] == "secret"
    assert worker_identity(task_worker) == expected_identity
    with pytest.raises(ValueError):
        worker_identity(live_worker)


@pytest.mark.parametrize(
    "mutation", [
        "env_mapping", "missing_key", "blank_key", "missing_profile", "sdk_cli_command",
        "pi_cli_type", "nul_api_key", "surrogate_env",
    ],
)
def test_dispatch_execute_skips_mutated_sdk_worker_and_claims_with_healthy_worker(
    mutation: str,
) -> None:
    malformed = WorkerConfig.model_validate({
        "name": "malformed-sdk", "type": "pi", "pi_execute_backend": "sdk",
        "task_types": ["execute"], "max_running": 1, "priority": 0,
        "env": {
            "PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret",
        },
    })
    healthy = malformed.model_copy(
        update={"name": "healthy-sdk", "priority": 1, "env": dict(malformed.env)},
    )
    if mutation == "env_mapping":
        malformed.env = None
    elif mutation == "missing_key":
        malformed.env = {
            key: value for key, value in malformed.env.items() if key != "PI_API_KEY"
        }
    elif mutation == "blank_key":
        malformed.env = {**malformed.env, "PI_API_KEY": " \t "}
    elif mutation == "missing_profile":
        malformed.env = {
            **malformed.env,
            "PI_PROVIDER": "rabbit-commandcode",
            "PI_MODEL": "deepseek/deepseek-v4.1-flash",
        }
    elif mutation == "sdk_cli_command":
        malformed.env = {**malformed.env, "PI_CLI_COMMAND_JSON": '["pi"]'}
    elif mutation == "pi_cli_type":
        malformed.env = {**malformed.env, "PI_CLI": 1}
    elif mutation == "nul_api_key":
        malformed.env = {**malformed.env, "PI_API_KEY": "secret\x00suffix"}
    else:
        malformed.env = {**malformed.env, "HOME": "invalid\ud800home"}
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config().model_copy(
        update={"workers": [malformed, healthy]},
    )
    loop.step_recovery = None
    loop.futures = {}
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.local_startup_unready_workers = set()
    loop._log_state = {}
    claimed_by: list[str] = []

    class Client:
        def claim_step(self, _project_id, _step_id, worker_name, _submission_key, *, expected_project_epoch):
            claimed_by.append(worker_name)
            return ApiResult(409, {"detail": {"code": "CLAIM_CONFLICT"}})

    loop.client = Client()
    project = make_project(steps=[make_step()])

    pinned = loop._select_worker(
        project.project.id, "execute", preferred_worker="malformed-sdk",
    )
    assert pinned.worker is None
    assert pinned.blocked_unhealthy == ["malformed-sdk(invalid-config)"]
    assert loop._dispatch_execute(
        project, "graph", project.steps[0], fresh_claim_allowed=True,
    ) is False
    assert claimed_by == ["healthy-sdk"]


def test_active_decision_execute_claim_conflict_keeps_stable_retry_journal(tmp_path) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    store = StepRecoveryStore(tmp_path / "execute-active-decision")
    loop.step_recovery = store
    loop._normalize_execute_recovery_epoch = lambda _project, _step, record: record
    loop._step_ready = lambda *_args, **_kwargs: True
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
        {
            "claim_step": lambda _self, *_args, **_kwargs: ApiResult(
                409,
                {"detail": {
                    "code": "ACTIVE_DECISION",
                    "message": "fresh Execute is fenced",
                }},
            ),
        },
    )()
    loop.executor = type(
        "Executor",
        (),
        {"submit": lambda _self, *_args, **_kwargs: pytest.fail(
            "a rejected claim must not submit Execute"
        )},
    )()
    project = make_project(steps=[make_step().model_copy(update={"worker": None})])

    assert loop._dispatch_execute(
        project, "graph", project.steps[0], fresh_claim_allowed=True,
    ) is False

    record = store.load(project.project.id, project.steps[0].id)
    assert record["status"] == "claim_pending"
    assert record["reason"] == "active_decision"
    assert record["retry_after"] > time.time()
    assert record["submission_key"]
    assert "execution_id" not in record
    assert "release_outcome" not in record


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
    loop._dispatch_execute = (
        lambda *_args, **_kwargs: dispatched.append("execute") or True
    )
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


def test_commit_pending_is_never_epoch_normalized_by_active_fallback() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._cleanup_pending = set()
    project = make_project(steps=[make_step()])
    record = {"status": "commit_pending", "retry_after": time.time() + 60}
    loop.step_recovery = SimpleNamespace(
        for_step=lambda *_args: record,
        eligible=lambda _record: False,
    )
    loop.decision_recovery = None
    loop._project_scheduling_view = lambda _summary: (project, None, True)
    loop._normalize_execute_recovery_epoch = lambda *_args: pytest.fail(
        "ordinary fallback must not epoch-normalize commit_pending"
    )
    loop.client = SimpleNamespace(
        export_project=lambda *_args: pytest.fail(
            "ordinary fallback must not handle commit_pending"
        ),
    )
    loop.container_manager = SimpleNamespace(container_name=lambda _project_id: "container")

    assert loop._try_dispatch_project(_summary()) is False


@pytest.mark.parametrize("payload", [None, {}])
def test_malformed_commit_pending_is_quarantined_without_dispatch(payload) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._log_state = {}
    project = make_project(steps=[make_step()])
    record = {
        "status": "commit_pending",
        "step_id": project.steps[0].id,
        "payload": payload,
        "retry_after": 0,
    }
    saved = []
    loop.step_recovery = SimpleNamespace(
        commit_pending_for_project=lambda _project_id: [record],
        for_step=lambda *_args: record,
        eligible=lambda _record: pytest.fail("malformed payload must be routed before eligibility"),
        save=lambda value: saved.append(dict(value)),
    )
    loop.client = SimpleNamespace(
        get_project_without_evidence=lambda _project_id: project,
    )
    loop._project_running_task_count = lambda _project_id: 0
    loop._project_running_execute_steps = lambda _project_id: set()
    loop._dispatch_execute_commit_replay = lambda *_args: pytest.fail(
        "malformed payload must not submit"
    )

    assert loop._try_dispatch_execute_commit_replay(_summary()) is False
    assert saved[-1]["status"] == "needs_attention"
    assert saved[-1]["reason"] == "malformed_commit_pending_payload"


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
    loop._dispatch_execute = lambda *_args, **_kwargs: (_ for _ in ()).throw(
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


def test_invalid_replacement_sdk_worker_quarantines_decision_receipt_and_allows_healthy_work() -> None:
    malformed = WorkerConfig.model_validate({
        "name": "former-cli", "type": "pi", "pi_execute_backend": "sdk",
        "task_types": ["execute"], "max_running": 1, "priority": 0,
        "env": {
            "PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret",
        },
    })
    malformed.env = {**malformed.env, "PI_CLI_COMMAND_JSON": '["pi"]'}
    healthy = WorkerConfig.model_validate({
        "name": "healthy", "type": "mock", "task_types": ["execute"],
        "max_running": 1, "priority": 1, "env": {},
    })
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config().model_copy(update={"workers": [malformed, healthy]})
    loop.futures = {}
    loop._log_state = {}
    loop._project_has_running_decide = lambda _project_id: False
    loop._project_running_task_count = lambda _project_id: 0
    record = {
        "status": "release_pending", "release_key": "release-key",
        "worker": malformed.name, "worker_identity": "former-cli-identity",
    }
    saved = []
    loop.decision_recovery = type(
        "Store", (), {
            "for_project": lambda _self, _summary: record,
            "eligible": staticmethod(lambda _record: True),
            "save": lambda _self, value: saved.append(dict(value)),
        },
    )()
    loop.executor = type(
        "Executor", (), {
            "submit": lambda _self, *_args: pytest.fail(
                "invalid replacement worker must not run receipt recovery"
            ),
        },
    )()
    loop.container_manager = None

    assert loop._try_dispatch_decision_receipt(_summary()) is False
    assert saved[-1]["status"] == "needs_attention"
    assert saved[-1]["reason"] == "worker_identity_changed"

    loop.local_startup_unready_workers = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    selection = loop._select_worker("proj_001", "execute")
    assert selection.worker is healthy
    assert selection.blocked_unhealthy == ["former-cli(invalid-config)"]


def test_decide_selection_quarantines_mutated_worker_and_uses_healthy_peer() -> None:
    malformed = WorkerConfig.model_validate({
        "name": "malformed-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    malformed.env = {"BROKEN": "value\x00suffix"}
    healthy = WorkerConfig.model_validate({
        "name": "healthy-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 1, "env": {},
    })
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config().model_copy(update={"workers": [malformed, healthy]})
    loop.futures = {}
    loop.local_startup_unready_workers = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}

    selection = loop._select_worker("proj_001", "decide")

    assert selection.worker is healthy
    assert selection.blocked_unhealthy == ["malformed-decide(invalid-config)"]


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
    observation = {
        "process_count": 1, "confirmed_count": 1, "confirmed_empty": True,
        "pipes_drained": True, "supervisor_id": "windows-job-object-v1",
    }
    record = {
        "status": "running",
        "release_key": "release-key",
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "cleanup_observation": observation,
        "cleanup_payload": cleanup_payload(observation),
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


def test_running_decision_proof_enters_authority_pending_before_deadline_crossing() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._log_state = {}
    identity = make_decision_identity()
    worker = loop.config.workers[0]
    deadline = time.time() + 60
    record = {
        "status": "running",
        "release_key": "release-key",
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "cleanup_observation": {
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
        "cleanup_confirmed": False,
        "retry_after": deadline,
    }
    saved = []

    class Store:
        @staticmethod
        def for_project(_summary):
            return record

        @staticmethod
        def eligible(value):
            return value.get("retry_after", 0) <= time.time()

        @staticmethod
        def identity(_value):
            return identity

        @staticmethod
        def save(value):
            saved.append(dict(value))

    loop.decision_recovery = Store()
    submitted = []
    loop.executor = SimpleNamespace(
        submit=lambda *args: submitted.append(args) or Future(),
    )
    loop.client = object()

    assert loop._try_dispatch_decision_receipt(_summary()) is False
    assert saved[-1]["status"] == "authority_pending"
    assert saved[-1]["retry_after"] == deadline
    assert submitted == []

    record["retry_after"] = 0
    assert loop._try_dispatch_decision_receipt(_summary()) is True
    assert submitted[0][0].__name__ == "run_decision_receipt_recovery"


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


@pytest.mark.parametrize(
    ("execution", "platform", "should_archive"),
    [
        pytest.param("container", "linux", True, id="container"),
        pytest.param("local", "linux", False, id="local-linux"),
        pytest.param("local", "win32", False, id="local-windows-without-proof"),
        pytest.param("local", "darwin", True, id="local-unverifiable"),
    ],
)
def test_prior_decision_cleanup_gates_fresh_local_decision_only_when_verifiable(
    execution, platform, should_archive, caplog, monkeypatch,
) -> None:
    from cairn.dispatcher.tasks import decide

    monkeypatch.setattr(decide, "sys", SimpleNamespace(platform=platform))
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.config.runtime.execution = execution
    loop.container_manager = SimpleNamespace(
        linux_supervisor_store=object() if platform == "linux" else None,
    )
    loop._log_state = {}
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
            "confirmed_empty": False,
            "pipes_drained": True,
            "supervisor_id": None,
        },
        "cleanup_confirmed": False,
    }
    project = make_project()

    assert loop._dispatch_decision(
        project, _summary(), "event", record=record,
    ) is False
    assert archived == ([project.project.id] if should_archive else [])
    if execution == "local":
        assert ("allowing dispatch" if should_archive else "dispatch blocked") in caplog.text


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


@pytest.mark.parametrize("task_type", ["execute", "decide"])
def test_shutdown_at_final_claim_gate_leaves_claim_for_recovery(monkeypatch, tmp_path, task_type) -> None:
    from cairn.dispatcher.scheduler import loop as scheduler

    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step] if task_type == "execute" else [])
    project_id = project.project.id
    snapshot_bytes = project.model_dump_json(by_alias=True).encode()
    identity = replace(make_decision_identity(), snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest())
    loop, decision_store, _worker, state = _decision_dispatch_loop(tmp_path, project, identity)

    class Client(FakeClient):
        def claim_decision(self, *_args):
            return ApiResult(200, DecisionClaim(project.project, identity))

        def get_decision_state(self, *_args):
            return ApiResult(200, state)

        def get_decision_snapshot(self, *_args):
            return snapshot_bytes

    client = loop.client = Client(project)
    submitted = []
    cancellations = []
    make_cancellation = scheduler.TaskCancellation

    def track_cancellation():
        cancellation = make_cancellation()
        cancellations.append(cancellation)
        return cancellation

    monkeypatch.setattr(scheduler, "TaskCancellation", track_cancellation)
    loop.executor = SimpleNamespace(submit=lambda *args, **kwargs: submitted.append((args, kwargs)) or Future())
    if task_type == "execute":
        step_store = loop.step_recovery = StepRecoveryStore(tmp_path / "steps")

        def stop_during_tool_path_setup(*_args):
            loop.request_shutdown()
            return None

        loop._tool_recovery_path = stop_during_tool_path_setup
        dispatched = loop._dispatch_execute(project, "graph", step, fresh_claim_allowed=True)
        saved = step_store.load(project_id, step.id)
        expected = make_execute_identity()
        expected_status = "submit_pending"
        claim_key_field = "submission_key"
    else:
        save = decision_store.save

        def save_pin_then_stop(value):
            save(value)
            if value["status"] == "running":
                loop.request_shutdown()

        monkeypatch.setattr(decision_store, "save", save_pin_then_stop)
        dispatched = loop._dispatch_decision(project, _summary(), "initial")
        saved = decision_store.load(project_id)
        expected = identity
        expected_status = "running"
        claim_key_field = "claim_key"

    assert loop._shutdown_requested
    assert dispatched is False
    assert submitted == cancellations == []
    assert loop.futures == {}
    assert client.released == client.released_decisions == client.runtime_events == []
    assert saved["status"] == expected_status
    assert saved[claim_key_field] and saved["release_key"]
    assert (saved["execution_id"], saved["project_epoch"], saved["generation"]) == (
        expected.execution_id, expected.project_epoch, expected.generation,
    )
    assert saved.get("cleanup_observation") is None
    assert saved.get("cleanup_payload") is None


@pytest.mark.parametrize("task_type", ["execute", "decide"])
def test_shutdown_during_cancellation_construction_leaves_queued_runtime_unstarted(
    monkeypatch, tmp_path, task_type,
) -> None:
    from cairn.dispatcher.scheduler import loop as scheduler

    step = make_step().model_copy(update={"worker": None})
    project = make_project(steps=[step] if task_type == "execute" else [])
    pid = project.project.id
    snapshot = project.model_dump_json(by_alias=True).encode()
    identity = replace(make_decision_identity(), snapshot_sha256=hashlib.sha256(snapshot).hexdigest())
    loop, decisions, _worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    loop.step_recovery = StepRecoveryStore(tmp_path / "steps")
    backend_calls = []
    loop.container_manager = SimpleNamespace(
        ensure_running=lambda *args: backend_calls.append(args) or "fixture",
    )
    heartbeat_calls = []

    class Client(FakeClient):
        def claim_decision(self, *_args):
            return ApiResult(200, DecisionClaim(project.project, identity))

        def get_decision_state(self, *_args):
            return ApiResult(200, state)

        def get_decision_snapshot(self, *_args):
            return snapshot

        def step_heartbeat(self, *args):
            heartbeat_calls.append(args)
            return ApiResult(409)

        def heartbeat_decision(self, *args):
            if loop._shutdown_requested:
                heartbeat_calls.append(args)
                return ApiResult(409)
            return super().heartbeat_decision(*args)

    client = loop.client = Client(project)
    outcomes = []

    def submit(fn, *args, **kwargs):
        future = Future()
        result = fn(*args, **kwargs)
        future.set_result(result)
        outcomes.append(result)
        return future

    loop.executor = SimpleNamespace(submit=submit)
    make_cancellation = scheduler.TaskCancellation

    def shutdown_during_construction(*args, **kwargs):
        cancellation = make_cancellation(*args, **kwargs)
        loop.request_shutdown()
        return cancellation

    monkeypatch.setattr(scheduler, "TaskCancellation", shutdown_during_construction)
    if task_type == "execute":
        loop._dispatch_execute(project, "graph", step, fresh_claim_allowed=True)
        saved = loop.step_recovery.load(pid, step.id)
        assert saved["status"] == "submit_pending"
    else:
        loop._dispatch_decision(project, _summary(), "initial")
        saved = decisions.load(pid)
        assert saved["status"] == "running"
        assert saved.get("authority_attempts", 0) == 0

    assert loop._shutdown_requested
    assert outcomes in ([], ["cancelled"])
    assert heartbeat_calls == backend_calls == []
    assert client.released == client.released_decisions == client.runtime_events == []
    assert saved.get("cleanup_observation") is None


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
        policy=SELECTED_DECISION_CONTEXT_POLICY,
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
                return ApiResult(409, {"detail": "Decision identity is not current"})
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
    assert outcomes == ["needs_attention"]
    saved = store.load(project.project.id)
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == "decision_recovery_authority_lost"
    assert saved["authority_attempts"] == 1


@pytest.mark.parametrize("checkpoint_status", ["snapshot_pending", "running"])
@pytest.mark.parametrize(
    ("heartbeat", "expected_attempts", "expected_reason"),
    [
        (ApiResult(409, {"detail": "Decision identity is not current"}), 1, "decision_recovery_authority_lost"),
        (ApiResult(503), 3, "decision_recovery_attempts_exhausted"),
    ],
    ids=["fenced", "transient"],
)
def test_scheduler_decision_admission_heartbeat_quarantines_without_submitting(
    tmp_path, monkeypatch, checkpoint_status, heartbeat, expected_attempts, expected_reason,
) -> None:
    project = make_project()
    pid = project.project.id
    snapshot = project.model_dump_json(by_alias=True).encode()
    identity = replace(make_decision_identity(), snapshot_sha256=hashlib.sha256(snapshot).hexdigest())
    loop, store, worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        status=checkpoint_status,
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
    )
    if checkpoint_status == "running":
        pin = derive_decision_context_pin(
            snapshot, identity, project_id=pid, project_created_at=project.project.created_at,
        )
        record.update(snapshot_json=snapshot.decode(), context_policy=pin.policy, context_sha256=pin.sha256)
    store.save(record)
    calls = []
    loop.client = SimpleNamespace(
        get_project=lambda _project_id: project,
        get_decision_state=lambda *_args: ApiResult(200, state),
        heartbeat_decision=lambda *args: calls.append(args) or heartbeat,
    )
    loop.container_manager = SimpleNamespace(container_name=lambda project_id: project_id)
    loop._cleanup_pending = set()
    loop.executor = SimpleNamespace(
        submit=lambda *_: pytest.fail("no worker should be submitted after a failed heartbeat"),
    )
    summary = _summary(decision_event_pending=True)
    now = 10.0
    monkeypatch.setattr(time, "time", lambda: now)
    saved = []
    for _ in range(4):
        assert not loop._try_dispatch_project(summary)
        saved.append(DecisionRecoveryStore(store.root).load(pid))
        if saved[-1]["retry_after"] > now:
            calls_before_deadline = len(calls)
            assert not loop._try_dispatch_project(summary)
            assert len(calls) == calls_before_deadline
        now += 60

    assert calls == [(pid, worker.name, identity)] * expected_attempts
    for attempt, checkpoint in enumerate(saved[:expected_attempts - 1], start=1):
        assert checkpoint["status"] == checkpoint_status
        assert checkpoint["authority_attempts"] == attempt
        assert checkpoint["retry_after"] == 10.0 + 60 * (attempt - 1) + 2 ** attempt
    assert saved[-1]["status"] == "needs_attention"
    assert saved[-1]["reason"] == expected_reason
    assert saved[-1]["authority_attempts"] == expected_attempts
    assert saved[-1]["retry_after"] == 0


@pytest.mark.parametrize("policy", [DECISION_CONTEXT_POLICY, SELECTED_DECISION_CONTEXT_POLICY])
def test_scheduler_recovers_versioned_pins_and_preserves_admission_failures(tmp_path, policy) -> None:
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
        policy=policy,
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
                return ApiResult(503, text="admission unavailable")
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
    assert store.load(project.project.id)["reason"] == "decision_recovery_attempts_exhausted"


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
    assert saved["context_policy"] == SELECTED_DECISION_CONTEXT_POLICY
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


@pytest.mark.parametrize("policy,frozen_digest", [
    # Captured on 34b2c01, before the URL-first selected-v7 renderer was changed.
    (FINDING_COHORT_DECISION_CONTEXT_POLICY, "f1867ccf2c2a0d8c6aaec570751fc624e74915d47b96bb6460ef67f0b713b0bc"),
    (FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY, "c2e900e1648605f954e742a4262ff8621af7afc400e6bb71063776b52fdf8fd0"),
], ids=["v7-url-first", "v8-endpoint-only"])
@pytest.mark.parametrize("corrupt_digest", [False, True], ids=["matching-digest", "corrupt-digest"])
def test_running_finding_cohort_pin_checks_authority_only_if_frozen_digest_matches(
    tmp_path, policy, frozen_digest, corrupt_digest,
) -> None:
    project = make_project()
    project.findings.append(Finding(
        id="finding-001", title="Saved observation", description="Fixture record",
        kind="security_vulnerability", severity="medium", fact_id="f001", created_at=project.project.created_at,
        data={
            "url": "https://example.test/observations/finding-001",
            "endpoint": "https://example.test/known",
            "vulnerability_class": "fixture-record",
            "input_point": "status",
        },
    ))
    snapshot = project.model_dump_json(by_alias=True)
    identity = replace(make_decision_identity(), snapshot_sha256=hashlib.sha256(snapshot.encode()).hexdigest())
    loop, store, worker, state = _decision_dispatch_loop(tmp_path, project, identity)
    context_sha256 = f"{int(frozen_digest, 16) ^ 1:064x}" if corrupt_digest else frozen_digest
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(
        asdict(identity), status="running", snapshot_json=snapshot,
        context_policy=policy, context_sha256=context_sha256,
    )
    store.save(record)
    terminal = state.model_copy(update={"status": "expired", "reason": "lease_expired", "current": False})
    authority_calls = []
    loop.client = SimpleNamespace(get_decision_state=lambda *args: authority_calls.append(args) or ApiResult(200, terminal))
    loop.executor = SimpleNamespace(submit=lambda *_args: pytest.fail("terminal or corrupt checkpoint must not submit"))

    assert loop._dispatch_decision(
        project, _summary(decision_event_pending=True), "event", record=store.load(project.project.id),
    ) is False
    saved = store.load(project.project.id)
    if corrupt_digest:
        assert (saved["status"], saved["reason"]) == ("needs_attention", "decision_context_pin_mismatch")
        assert authority_calls == []
    else:
        assert (saved["status"], saved["reason"]) == ("done", "authority_terminal:expired")
        assert authority_calls == [(project.project.id, identity)]
    assert saved["context_policy"] == policy
    assert saved["context_sha256"] == context_sha256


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


@pytest.mark.parametrize("worker_state", ["removed", "identity_changed", "invalid_config"])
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
    if worker_state == "invalid_config":
        worker.env = {**worker.env, "BROKEN": "value\x00suffix"}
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
    loop._log_state = {}
    loop.futures = {}
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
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
        "worker": loop.config.workers[0].name,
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
            "get_project_for_scheduling": lambda _self, _id: SchedulingProjectDetail(
                project, 1, 0, (), None,
                {"s001": 0}, {"s001": 0}, True,
            ),
            "export_project": lambda _self, _id: "graph",
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    claim_keys = []
    loop._dispatch_execute = (
        lambda *_args, **_kwargs: claim_keys.append(record["submission_key"]) or True
    )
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
    loop._log_state = {}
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
            "get_project_for_scheduling": lambda _self, _id: SchedulingProjectDetail(
                project, 1, 0, (), None,
                {"s001": 0}, {"s001": 0}, True,
            ),
            "export_project": lambda *_args: (_ for _ in ()).throw(
                AssertionError("quarantined claim must not export")
            ),
        },
    )()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    loop._dispatch_execute = lambda *_args, **_kwargs: (_ for _ in ()).throw(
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
    loop._dispatch_execute = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("must not dispatch execute")
    )

    summary = ProjectSummary(
        id="proj_001", title="test", status="active", bootstrap_enabled=True,
        created_at="2026-01-01T00:00:00Z", decide=project.project.decide,
        fact_count=2, intent_count=1, working_intent_count=0, unclaimed_intent_count=1,
        step_count=1, working_step_count=0, unclaimed_step_count=1,
        goal_count=1, finding_count=0, hint_count=1,
    )

    assert loop._try_dispatch_project(summary) is False

def test_canonical_one_slot_filters_due_then_orders_by_deadline(monkeypatch) -> None:
    from cairn.dispatcher.scheduler import loop as scheduler

    loop = DispatcherLoop.__new__(DispatcherLoop)
    config = make_config()
    loop.config = config.model_copy(
        update={"runtime": config.runtime.model_copy(update={"max_workers": 1})},
    )
    loop.futures = {}
    loop.client = object()
    loop.container_manager = SimpleNamespace(linux_supervisor_store=object())
    loop.step_recovery = object()
    loop.decision_recovery = object()
    loop.cleanup_delivery = SimpleNamespace(pending=lambda: [])
    sent = []

    def grant(execution_id, due_at):
        record = {"project_id": "proj_001", "step_id": execution_id}
        return SimpleNamespace(
            execution_id=execution_id,
            due_at=due_at,
            kind="execute",
            project_id="proj_001",
            step_id=execution_id,
            store=SimpleNamespace(load=lambda *_args, value=record: value),
        )

    now = time.time()
    scans = iter([
        SimpleNamespace(
            canonical_authorized={
                "future": grant("future", now + 100),
                "later": grant("later", now - 1),
                "earlier": grant("earlier", now - 2),
            },
            authorized={},
        ),
        SimpleNamespace(
            canonical_authorized={"later": grant("later", now - 1)},
            authorized={},
        ),
    ])
    monkeypatch.setattr(scheduler, "reconcile_current_linux_cleanup", lambda **_kwargs: next(scans))
    monkeypatch.setattr(
        scheduler,
        "run_runtime_cleanup_task",
        lambda _client, _project_id, step_id, *_args, **_kwargs: sent.append(step_id),
    )

    assert loop._reconcile_linux_cleanup() is True
    assert sent == ["earlier"]
    assert loop._reconcile_linux_cleanup() is True
    assert sent == ["earlier", "later"]


def test_provider_probe_failure_allows_receipt_only_but_blocks_workers(monkeypatch) -> None:
    from cairn.dispatcher.runtime.startup_healthcheck import StartupHealthcheckResult
    from cairn.dispatcher.scheduler import loop as scheduler

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.worker_unhealthy_until = {}
    loop.local_startup_unready_workers = set()
    loop._internal_api_started = False
    failure = StartupHealthcheckResult(
        "test-worker", False, 503, 1, "provider unavailable", "provider",
    )
    monkeypatch.setattr(scheduler, "run_startup_healthchecks", lambda *_args, **_kwargs: [failure])

    loop._run_startup_healthchecks(show_commands=False, allow_receipt_only=True)
    assert loop.local_startup_unready_workers == {"test-worker"}
    assert loop.worker_unhealthy_until["test-worker"] > time.time()

    strict = DispatcherLoop.__new__(DispatcherLoop)
    strict.config = make_config()
    strict.worker_unhealthy_until = {}
    strict.local_startup_unready_workers = set()
    strict._internal_api_started = False
    with pytest.raises(RuntimeError, match="provider unavailable"):
        strict._run_startup_healthchecks(show_commands=False)


def test_stop_cancellation_reaches_running_task_before_failed_cleanup_scan(monkeypatch) -> None:
    from types import SimpleNamespace

    from cairn.dispatcher.models import RunningTask
    from cairn.dispatcher.runtime.cancellation import TaskCancellation
    from cairn.dispatcher.scheduler import loop as scheduler

    running = Future()
    assert running.set_running_or_notify_cancel()
    task = RunningTask(
        "proj_001", "execute", "worker", TaskCancellation(),
        execution_identity=make_execute_identity(), release_key="release-key", step_id="s001",
    )
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.futures = {running: task}
    loop.cleanup_futures = {}
    loop.config = make_config()
    loop._settings_checked = True
    loop.runtime_project_ids = {"proj_001"}
    loop._inactive_cleanup_done = {}
    loop.step_recovery = loop.decision_recovery = loop.cleanup_delivery = None
    loop.container_manager = SimpleNamespace(linux_supervisor_store=object())
    loop.client = SimpleNamespace(list_projects=lambda: [
        _summary(status="stopped"), _summary(id="proj_002", unclaimed_step_count=1),
    ])
    loop.run_startup_healthchecks = lambda **_kwargs: None
    loop._local_runtime_root = None
    drains = []
    loop.close = lambda *, drain: drains.append(drain)
    loop._dispatch_available = lambda _: pytest.fail("failed scan must block new dispatch")
    loop._queue_container_cleanups = lambda _: pytest.fail("failed scan must block container cleanup")
    scans = []

    def fail_scan(**kwargs):
        scans.append(kwargs["active_execution_ids"])
        assert task.cancellation.reason == "stopped"
        raise OSError("cleanup journal unavailable")

    monkeypatch.setattr(scheduler, "reconcile_current_linux_cleanup", fail_scan)
    monkeypatch.setattr(scheduler, "deliver_cleanup_record", lambda *_a, **_kw: pytest.fail("failed scan must block outbox delivery"))
    loop.run(once=True)

    assert scans == [frozenset({task.execution_identity.execution_id})]
    assert task.cancellation.reason == "stopped"
    assert running.running()
    assert drains == [True]


def test_once_drains_in_flight_task_when_list_projects_fails(monkeypatch) -> None:
    from cairn.dispatcher.models import RunningTask
    from cairn.dispatcher.runtime.cancellation import TaskCancellation
    from cairn.dispatcher.scheduler import loop as scheduler

    cancellation = TaskCancellation()
    running = Future()
    assert running.set_running_or_notify_cancel()
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {running: RunningTask(
        "proj_001", "execute", "worker", cancellation,
        execution_identity=make_execute_identity(), release_key="release-key", step_id="s001",
    )}
    loop.cleanup_futures = {}
    loop._settings_checked = True
    loop._local_runtime_root = None
    loop.run_startup_healthchecks = lambda **_kwargs: None
    loop.executor = loop.cleanup_executor = SimpleNamespace(shutdown=lambda *, wait: None)
    loop.container_manager = SimpleNamespace(close=lambda: None)

    def fail_poll():
        raise requests.RequestException("projects unavailable")

    def finish_during_wait(pending, *, timeout):
        assert pending == {running}
        assert cancellation.reason is None
        running.set_result("success")
        return {running}, set()

    loop.client = SimpleNamespace(list_projects=fail_poll, close=lambda: None)
    monkeypatch.setattr(scheduler, "wait", finish_during_wait)

    with pytest.raises(requests.RequestException, match="projects unavailable"):
        loop.run(once=True)

    assert running.result() == "success"
    assert cancellation.reason is None


@pytest.mark.parametrize("status", ["completed", "stopped"])
def test_shutdown_during_container_cleanup_probe_prevents_submission(status) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop._inactive_cleanup_done = {}
    loop._cleanup_pending = set()
    loop.cleanup_futures = {}

    def needs_cleanup(_project_id):
        loop.request_shutdown()
        return True

    loop.container_manager = SimpleNamespace(
        container_name=lambda project_id: f"container-{project_id}",
        needs_completed_cleanup=needs_cleanup,
        needs_stopped_cleanup=needs_cleanup,
        cleanup_completed=lambda _project_id: True,
        cleanup_stopped=lambda _project_id: True,
    )
    loop.cleanup_executor = SimpleNamespace(
        submit=lambda *_args: pytest.fail("shutdown must stop new cleanup submission"),
    )

    loop._queue_container_cleanups([_summary(status=status)])

    assert loop._shutdown_requested
    assert loop.cleanup_futures == {}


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


def test_repeated_unhealthy_outcomes_ramp_worker_failure_backoff() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.runtime_project_ids = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.task_history = deque(maxlen=10)
    loop._log_state = {}
    failure_key = ("proj_001", "execute", "test-worker")
    deadlines = []

    with patch("cairn.dispatcher.scheduler.loop.time.time", return_value=100.0):
        for _ in range(3):
            future: Future[str] = Future()
            future.set_result("unhealthy")
            loop.futures = {
                future: RunningTask(
                    "proj_001", "execute", "test-worker", None,
                    execution_identity=make_execute_identity(), release_key="release-key",
                    step_id="s001",
                )
            }
            loop._reap_futures()
            deadlines.append(loop.worker_failed_until[failure_key])

    assert loop.worker_failure_counts[failure_key] == 3
    assert deadlines == [105.0, 110.0, 120.0]
    assert loop.worker_unhealthy_until["test-worker"] == 105.0
    assert [item["outcome"] for item in loop.task_history] == ["failed"] * 3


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
            return SchedulingProjectDetail(
                healthy, 1, 0, (), None,
                {"s001": 0}, {"s001": 0}, True,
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

    def dispatch_once(project, *_args, **_kwargs) -> bool:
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
    ("status_code", "code", "expected_reason"),
    [
        (409, "INVALID_EVIDENCE_HISTORY", "claim_projection_unavailable:INVALID_EVIDENCE_HISTORY"),
        (413, "EVIDENCE_PROJECTION_TOO_LARGE", "claim_projection_unavailable:EVIDENCE_PROJECTION_TOO_LARGE"),
        (409, "EXECUTIONS_ACTIVE", "executions_active"),
    ],
)
def test_retryable_decision_claim_failure_reuses_same_key_then_succeeds(
    tmp_path, monkeypatch, status_code, code, expected_reason,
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
    assert record["reason"] == expected_reason
    if code == "EXECUTIONS_ACTIVE":
        assert record["retry_after"] == 0  # Eligible to retry on the next pass.
    else:
        assert monotonic_now < record["retry_after"] <= monotonic_now + 60
        record["retry_after"] = 0
        store.save(record)
    stable_key = record["claim_key"]

    assert loop._dispatch_decision(
        project, summary, "knowledge", record=record
    ) is True
    saved = store.for_project(project)
    assert saved["status"] == "running"
    assert saved["claim_key"] == stable_key
    assert not saved.get("reason")
    assert claim_keys == [stable_key, stable_key]


def test_grantless_linux_cleanup_does_not_take_runtime_receipt_slot() -> None:
    first = make_step()
    second = first.model_copy(update={"id": "s002", "created_at": "2026-01-02T00:00:00Z"})
    project = make_project(steps=[first, second])
    identity = make_execute_identity()
    common = {
        "project_id": project.project.id,
        "execution_id": identity.execution_id,
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
        "retry_after": 0,
    }
    records = {
        first.id: {
            **common, "step_id": first.id, "status": "cleanup_event_pending",
            "cleanup_payload": {
                "supervisor_id": "linux-subreaper-v1", "processes_remaining": 0,
                "reaped": True, "pipes_drained": True, "note": "complete",
            },
        },
        second.id: {
            **common, "step_id": second.id, "status": "runtime_event_pending",
            "runtime_event": {
                "runtime_seq": 1, "type": "runtime_terminal",
                "payload": {"outcome": "lost", "exit_code": None, "reason": "recovery"},
            },
        },
    }
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._log_state = {}
    loop.client = object()
    loop.container_manager = SimpleNamespace(linux_supervisor_store=object())
    loop._project_running_task_count = lambda _project_id: 0
    loop._project_running_execute_steps = lambda _project_id: set()
    loop._project_scheduling_view = lambda _summary: (project, None, True)
    loop._prepare_execute_cleanup_recovery = lambda _project, step, record, _scheduling: record
    loop._checkpoint_digest_for_record = lambda *_args: "test-digest"
    loop.step_recovery = SimpleNamespace(
        for_step=lambda _project, step: records[step.id],
        eligible=lambda _record: True,
        sdk_finish_marker_due=lambda _record: False,
    )
    submitted = []
    loop.executor = SimpleNamespace(
        submit=lambda *args, **kwargs: submitted.append((args, kwargs)) or Future(),
    )

    assert loop._try_dispatch_runtime_event(_summary()) is True
    assert submitted[0][0][3] == second.id


def test_cleanup_batch_rescans_after_each_attempt_and_sends_second_candidate(monkeypatch) -> None:
    from cairn.dispatcher.scheduler import loop as scheduler

    loop = DispatcherLoop.__new__(DispatcherLoop)
    config = make_config()
    loop.config = config.model_copy(
        update={"runtime": config.runtime.model_copy(update={"max_workers": 2})},
    )
    loop.futures = {}
    loop.client = object()
    loop.container_manager = SimpleNamespace(linux_supervisor_store=object())
    loop.step_recovery = loop.decision_recovery = object()
    loop.cleanup_delivery = SimpleNamespace(pending=lambda: [])
    sent = []

    def grant(execution_id):
        return SimpleNamespace(
            execution_id=execution_id, due_at=0, kind="execute",
            project_id="project", step_id=execution_id,
        )

    scans = iter([
        SimpleNamespace(canonical_authorized={"a": grant("a"), "b": grant("b")}, authorized={}),
        SimpleNamespace(canonical_authorized={"b": grant("b")}, authorized={}),
    ])
    monkeypatch.setattr(scheduler, "reconcile_current_linux_cleanup", lambda **_kwargs: next(scans))
    monkeypatch.setattr(
        scheduler, "run_runtime_cleanup_task",
        lambda _client, _project, step_id, *_args, **_kwargs: sent.append(step_id),
    )

    assert loop._reconcile_linux_cleanup() is True
    assert sent == ["a", "b"]


def test_global_capacity_still_transitions_verified_decision_proof() -> None:
    from cairn.dispatcher.models import RunningTask

    loop = DispatcherLoop.__new__(DispatcherLoop)
    config = make_config()
    loop.config = config.model_copy(
        update={"runtime": config.runtime.model_copy(update={"max_workers": 1})},
    )
    held = Future()
    loop.futures = {
        held: RunningTask("other", "container_cleanup", "worker", None),
    }
    loop._log_state = {}
    loop._cleanup_pending = set()
    loop.project_cursor = 0
    observation = {
        "process_count": 1, "confirmed_count": 1, "confirmed_empty": True,
        "pipes_drained": True, "supervisor_id": "windows-job-object-v1",
    }
    deadline = time.time() + 60
    record = {
        "status": "running", "cleanup_observation": observation,
        "cleanup_confirmed": False, "retry_after": deadline,
    }
    saved = []
    loop.decision_recovery = SimpleNamespace(
        for_project=lambda _summary: record,
        save=lambda value: saved.append(dict(value)),
    )
    loop.step_recovery = None
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)

    loop._dispatch_available([_summary(status="stopped")])

    assert saved[-1]["status"] == "authority_pending"
    assert saved[-1]["retry_after"] == deadline


@pytest.mark.parametrize("shutdown_during_read", [False, True])
def test_commit_receipt_uses_evidence_free_project_read(tmp_path, shutdown_during_read) -> None:
    project = make_project(steps=[make_step()])
    step = project.steps[0]
    store = StepRecoveryStore(tmp_path / "steps")
    record = _summary_pending_recovery_record(project, step, project_epoch=0)
    record.update(
        status="commit_pending", payload={"description": "frozen result"},
        retry_after=0,
    )
    store.save(record)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop._log_state = {}
    loop.step_recovery = store

    def read_project(_project_id):
        if shutdown_during_read:
            loop.request_shutdown()
        return project

    loop.client = SimpleNamespace(
        get_project_without_evidence=read_project,
        get_project_for_scheduling=lambda *_args: pytest.fail(
            "receipt replay must not request evidence projection",
        ),
    )
    submitted = []
    loop.executor = SimpleNamespace(
        submit=lambda *args, **kwargs: submitted.append((args, kwargs)) or Future(),
    )

    assert loop._try_dispatch_execute_commit_replay(_summary()) is (not shutdown_during_read)
    if shutdown_during_read:
        assert loop._shutdown_requested
        assert not submitted
    else:
        assert submitted[0][0][0].__name__ == "run_execute_commit_replay"


def test_no_commit_journal_performs_no_project_or_scheduling_read() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop.step_recovery = SimpleNamespace(
        commit_pending_for_project=lambda _project_id: [],
    )
    loop.client = SimpleNamespace(
        get_project_without_evidence=lambda *_args: pytest.fail(
            "no project read without a local receipt",
        ),
    )
    loop._project_scheduling_view = lambda *_args: pytest.fail(
        "commit lane must not request scheduling projection",
    )

    assert loop._try_dispatch_execute_commit_replay(_summary()) is False


def test_local_startup_outage_is_receipt_only_but_healthcheck_only_is_strict() -> None:
    normal = DispatcherLoop.__new__(DispatcherLoop)
    config = make_config()
    normal.config = config.model_copy(
        update={"runtime": config.runtime.model_copy(update={"execution": "local"})},
    )
    normal._startup_healthchecks_checked = False
    calls = []

    def preflight(*, allow_receipt_only=False):
        calls.append(allow_receipt_only)
        if not allow_receipt_only:
            raise RuntimeError("local unavailable")

    normal._run_local_binary_check = preflight
    normal.run_startup_healthchecks(allow_receipt_only=True)
    assert calls == [True]

    strict = DispatcherLoop.__new__(DispatcherLoop)
    strict.config = normal.config
    strict._startup_healthchecks_checked = False
    strict._run_local_binary_check = preflight
    with pytest.raises(RuntimeError, match="local unavailable"):
        strict.run_startup_healthchecks(force=True)
