from __future__ import annotations

from collections import deque
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import stat
import sys
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import rfc8785

from cairn.context_capacity import (
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY,
    RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
)
from cairn.dispatcher.config import LocalConfig
from cairn.dispatcher.execute_context import COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES
from cairn.dispatcher.decision_context import (
    DECISION_CONTEXT_POLICY,
    DecisionContextPin,
    derive_decision_context_pin,
)
from cairn.dispatcher.decision_context_selection import (
    DECISION_ANNEX_FILENAME,
    DECISION_CONTEXT_FILENAME,
    DECISION_INDEX_FILENAME,
    LEGACY_SELECTED_DECISION_CONTEXT_POLICY,
    SELECTED_DECISION_CONTEXT_POLICY,
)
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import ApiResult, DecisionIdentity, ProtocolError
from cairn.server.models import (
    DecisionState,
    EvidenceFactAssessment,
    EvidenceView,
    EvidenceViewV2,
    Fact,
    Hint,
)
from cairn.dispatcher.prompting import operator_context, serialize_graph
from cairn.dispatcher.runtime import cli_output, process as process_module
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.cli_output import CliStreamCapture
from cairn.dispatcher.runtime.cleanup_delivery import CleanupDeliveryStore
from cairn.dispatcher.runtime.cleanup_recovery import reconcile_current_linux_cleanup
from cairn.dispatcher.runtime.process import (
    ManagedProcess,
    ProcessPreLaunchError,
    ProcessResult,
    ProcessStartRejected,
)
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorStore
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.runtime_terminal import (
    CleanupAttempt,
    LegacyCleanupAttempt,
    WINDOWS_JOB_CLEANUP_SUPERVISOR,
    begin_cleanup_observation,
    cleanup_payload,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.sessions import pi_sdk
from cairn.dispatcher.tools import ToolRecoveryStore
from cairn.dispatcher.workers.adapters.pi import PiDriver
from cairn.dispatcher.workers.base import DriverResult
from cairn.dispatcher.workers.health import HealthResult
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.tasks import common, decide, execute
from cairn.dispatcher.tasks.common import write_conclude_result_with_fact_id
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task

from conftest import (
    FakeClient,
    FakeContainerManager,
    FakeDriver,
    FakeLease,
    make_config,
    make_execute_identity,
    make_step,
    make_project,
)


def _lease_factory(lease: FakeLease):
    return lambda *_args, **_kwargs: lease


def _add_evidence(project):
    project.evidence = EvidenceView(
        policy="rabbit:evidence-current-use:v1",
        condition_heads=[],
        fact_assessments=[
            EvidenceFactAssessment(
                fact_id="f001",
                status="condition_unrecorded",
                reason_codes=["condition_never_bound"],
            )
        ],
        step_reviews=[],
    )
    return project


def _add_relation_evidence(project):
    scope_ref = {"scope_id": f"ecs_{'0' * 32}", "generation": 1}
    bind_audit = {
        "event_seq": 1,
        "event_type": "evidence.condition.bound",
        "actor_id": "user:test",
        "actor_kind": "operator",
        "created_at": "2026-01-01T00:00:00Z",
    }
    project.evidence = EvidenceViewV2.model_validate({
        "policy": "rabbit:evidence-current-use:v2",
        "condition_heads": [{
            "condition_ref": scope_ref,
            "scope_label": "frozen witness",
            "version_event": bind_audit,
        }],
        "condition_history": [{
            "command": "bind",
            "event_seq": 1,
            "fact_id": "f001",
            "condition_ref": scope_ref,
            "creates_scope": True,
            "expected_assertion_event_seq": None,
        }],
        "fact_assessments": [
            {
                "fact_id": fact_id,
                "status": "needs_review",
                "reason_codes": [
                    "conflict_candidate",
                    (
                        "current_generation_match"
                        if fact_id == "f001"
                        else "condition_never_bound"
                    ),
                ],
                "bound_ref": scope_ref if fact_id == "f001" else None,
                "current_ref": scope_ref if fact_id == "f001" else None,
                "assertion_event": bind_audit if fact_id == "f001" else None,
                "review": {
                    "reason_code": "conflict_candidate",
                    "root_fact_id": fact_id,
                    "path_fact_ids": [fact_id],
                },
            }
            for fact_id in ("f001", "origin")
        ],
        "step_reviews": [],
        "relations": [{
            "command": "conflict_candidate",
            "fact_ids": ["f001", "origin"],
            "evidence_ref": {"kind": "fact", "fact_id": "f001"},
            "reason": "operator evidence",
            "audit": {
                "event_seq": 2,
                "event_type": "evidence.relation.conflict_candidate",
                "actor_id": "user:test",
                "actor_kind": "operator",
                "authority": "operator_report",
                "created_at": "2026-01-01T00:00:00Z",
            },
        }],
    }, strict=True)
    return project


def _decision_context(tmp_path, project, config, *, policy=SELECTED_DECISION_CONTEXT_POLICY):
    content = project.model_dump_json(by_alias=True).encode()
    identity = DecisionIdentity(
        execution_id="00000000-0000-4000-8000-000000000002",
        project_epoch=0,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
        knowledge_revision=0,
        planning_revision=0,
        event_seq=1,
        snapshot_sha256=hashlib.sha256(content).hexdigest(),
    )
    store = DecisionRecoveryStore(tmp_path / "decision-recovery")
    record = store.new_record(
        project.project, config.workers[0], "initial",
        worker_identity(config.workers[0]),
    )
    pin = derive_decision_context_pin(
        content,
        identity,
        project_id=project.project.id,
        project_created_at=project.project.created_at,
        policy=policy,
    )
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
        context_policy=pin.policy,
        context_sha256=pin.sha256,
    )
    store.save(record)
    return content, identity, store, record


@pytest.mark.parametrize("invalid_env", [None, {1: "invalid"}])
def test_decide_task_entry_invalid_worker_checkpoints_without_launch(
    tmp_path, invalid_env,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    worker = config.workers[0]
    worker.env = invalid_env

    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id, worker,
        identity, record["release_key"], record["commit_key"],
        TaskCancellation(), store,
    )

    assert outcome == "needs_attention"
    saved = store.load(project.project.id)
    assert saved is not None
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == "worker_identity_changed"


def test_decision_cleanup_checkpoint_failure_precedes_worker_launch(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    original_save = store.save

    def fail_cleanup_checkpoint(value):
        if value.get("cleanup_observation") is not None:
            raise OSError("cleanup checkpoint save failed")
        original_save(value)

    store.save = fail_cleanup_checkpoint  # type: ignore[method-assign]
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("checkpoint failure must precede worker launch")
        ),
    )

    with pytest.raises(OSError, match="cleanup checkpoint save failed"):
        decide.run_decide_task(
            config,
            client,
            FakeContainerManager(),
            project.project.id,
            config.workers[0],
            identity,
            record["release_key"],
            record["commit_key"],
            TaskCancellation(),
            store,
        )


def test_worker_process_admission_runs_after_lookup_and_before_start() -> None:
    events: list[str] = []

    class Process:
        def start(self, admission=None) -> None:
            if admission is not None and not admission():
                raise ProcessStartRejected("rejected")
            events.append("start")

    class Backend:
        @staticmethod
        def build_exec_process(*_args, **_kwargs):
            events.append("lookup")
            return Process()

    with pytest.raises(common.WorkerProcessAdmissionError):
        common.run_worker_process(
            Backend(), "container", make_config().workers[0], ["command"],
            phase="decide", timeout_seconds=10,
            pre_start_admission=lambda: events.append("admission") or False,
        )

    assert events == ["lookup", "admission"]


def test_managed_pi_sdk_without_checkpoint_never_reaches_bridge_or_helper_launch(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    config.workers[0].type = "pi"
    config.workers[0].pi_execute_backend = "sdk"
    project = make_project(steps=[make_step()])
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "work")))
    backend._linux_supervisor_store = LinuxSupervisorStore(  # type: ignore[attr-defined]
        tmp_path / "supervision"
    )
    bridge_calls = 0

    def forbidden_bridge(**_kwargs):
        nonlocal bridge_calls
        bridge_calls += 1
        raise AssertionError("checkpoint guard must precede bridge and helper launch")

    monkeypatch.setattr(
        execute.HeartbeatLease, "for_step", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(execute, "run_pi_sdk_execute", forbidden_bridge)

    outcome = execute._run_pi_sdk_task(
        config,
        FakeClient(project),
        backend,
        project,
        "graph",
        project.steps[0],
        config.workers[0],
        make_execute_identity(),
        "release-key",
        TaskCancellation(),
        recovery=None,
        checkpoint=None,
        tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
        tool_recovery_path=None,
        runtime_observation={},
    )

    assert outcome == "failed"
    assert bridge_calls == 0
    assert not list((tmp_path / "supervision").glob("*.json"))


def test_managed_pi_sdk_first_pending_checkpoint_failure_precedes_process_construction(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    worker = config.workers[0]
    worker.type = "pi"
    worker.pi_execute_backend = "sdk"
    worker.env.update(
        PI_PROVIDER="test-provider", PI_MODEL="test-model", PI_API_KEY="test-key",
    )
    project = make_project(steps=[make_step()])
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "work")))
    backend._linux_supervisor_store = LinuxSupervisorStore(  # type: ignore[attr-defined]
        tmp_path / "supervision"
    )
    recovery = StepRecoveryStore(tmp_path / "recovery")
    original_save = recovery.save
    pending_save_failures = 0
    process_constructions = 0

    def fail_first_pending_attempt(value):
        nonlocal pending_save_failures
        observation = value.get("cleanup_observation")
        attempts = observation.get("attempts", []) if isinstance(observation, dict) else []
        if pending_save_failures == 0 and attempts and attempts[-1].get("state") == "pending":
            pending_save_failures += 1
            raise OSError("pending cleanup checkpoint save failed")
        original_save(value)

    def forbidden_process(*_args, **_kwargs):
        nonlocal process_constructions
        process_constructions += 1
        raise AssertionError("pending save failure must precede process construction")

    recovery.save = fail_first_pending_attempt  # type: ignore[method-assign]
    monkeypatch.setattr(
        execute.HeartbeatLease, "for_step", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(
        pi_sdk, "default_adapter_argv",
        lambda: (sys.executable, "unused-managed-sidecar.py"),
    )
    monkeypatch.setattr(pi_sdk, "InteractiveJsonlProcess", forbidden_process)

    outcome = execute.run_execute_task(
        config,
        FakeClient(project),
        backend,
        project,
        "graph",
        project.steps[0],
        worker,
        make_execute_identity(),
        "release-key",
        "commit-key",
        TaskCancellation(),
        recovery_store=recovery,
        tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
    )

    assert outcome == "failed"
    assert pending_save_failures == 1
    assert process_constructions == 0
    assert not list((tmp_path / "supervision").glob("*.json"))


def test_pi_sdk_process_boundary_does_not_forward_legacy_accounting_token(
    monkeypatch, tmp_path,
) -> None:
    worker = make_config().workers[0]
    worker.type = "pi"
    worker.pi_execute_backend = "sdk"
    worker.env.update(
        PI_PROVIDER="test-provider", PI_MODEL="test-model", PI_API_KEY="test-key",
    )
    captured = []

    def constructor(*_args, **kwargs):
        captured.append(kwargs.get("cleanup_attempt"))
        raise OSError("construction observed")

    monkeypatch.setattr(pi_sdk, "InteractiveJsonlProcess", constructor)
    legacy = LegacyCleanupAttempt(
        {
            "process_count": 0,
            "confirmed_count": 0,
            "confirmed_empty": False,
            "pipes_drained": True,
            "supervisor_id": None,
        },
        1,
    )

    with pytest.raises(OSError, match="construction observed"):
        pi_sdk.run_pi_sdk_execute(
            worker=worker,
            prompt="prompt",
            cwd=tmp_path,
            dispatcher=object(),
            cancellation=TaskCancellation(),
            deadline_monotonic=10**20,
            on_domain_finish=lambda _fact_id: None,
            on_process_launch=lambda: legacy,  # type: ignore[arg-type]
            adapter_argv=[sys.executable, "-c", "raise AssertionError('spawned')"],
        )

    assert captured == [None]


@pytest.mark.parametrize(("reason", "grace"), [("dispatcher_shutdown", 4.0), ("stopped", 1.0)])
def test_execute_sdk_uses_configured_grace_only_for_dispatcher_shutdown(
    monkeypatch, tmp_path, reason, grace,
) -> None:
    config = make_config()
    config.runtime.shutdown_grace_seconds = 4.0
    worker = config.workers[0]
    worker.type = "pi"
    worker.pi_execute_backend = "sdk"
    worker.env.update(PI_PROVIDER="test-provider", PI_MODEL="test-model", PI_API_KEY="test-key")
    step = make_step()
    project = make_project(steps=[step])
    cancellation = TaskCancellation()
    hello = {
        "v": pi_sdk.PROTOCOL_VERSION, "type": "hello", "pi_package": pi_sdk.PI_PACKAGE,
        "pi_version": pi_sdk.PI_VERSION, "registry_sha256": pi_sdk.DEFAULT_TOOL_REGISTRY.sha256,
    }
    now = 10.0
    deadlines = []
    force_stops = []

    class Sidecar:
        cancel_reason = None
        force_requested = False

        def __init__(self, *_args, **_kwargs):
            self.hello_sent = False

        def start(self, admission):
            assert admission()

        def next_frame(self, _timeout):
            nonlocal now
            if not self.hello_sent:
                self.hello_sent = True
                return hello
            now += 1.0
            return None

        def write(self, frame, *, deadline_monotonic, stopped):
            assert not stopped()
            if frame["type"] == "start":
                cancellation.cancel(reason)
            else:
                assert frame["type"] == "cancel"
                deadlines.append(deadline_monotonic)

        def cancel(self, reason):
            self.cancel_reason = reason

        def kill(self):
            force_stops.append(now)

        def finish(self, *, timed_out):
            return ProcessResult(-9, "", "", cancelled=True, cancel_reason=self.cancel_reason)

    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(FakeLease()))
    monkeypatch.setattr(pi_sdk, "sys", SimpleNamespace(platform="darwin"))
    monkeypatch.setattr(pi_sdk, "default_adapter_argv", lambda: ("fake-sidecar",))
    monkeypatch.setattr(pi_sdk, "InteractiveJsonlProcess", Sidecar)
    client = FakeClient(project)
    assert execute.run_execute_task(
        config, client, SimpleNamespace(ensure_running=lambda _pid: tmp_path), project,
        "graph", step, worker, make_execute_identity(), "release-key", "commit-key", cancellation,
        tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
    ) == "cancelled"
    assert deadlines == force_stops == [10.0 + grace]


def test_worker_process_forwards_only_supervision_cleanup_attempt(tmp_path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    forwarded = []

    class Process:
        @staticmethod
        def start(admission=None) -> None:
            assert admission is None or admission()

        @staticmethod
        def communicate(timeout=None) -> ProcessResult:
            return ProcessResult(0, "", "")

    def build_process(*_args, **kwargs):
        forwarded.append(kwargs.get("cleanup_attempt"))
        return Process()

    backend.build_exec_process = build_process  # type: ignore[method-assign]
    legacy = LegacyCleanupAttempt(
        {
            "process_count": 0,
            "confirmed_count": 0,
            "confirmed_empty": False,
            "pipes_drained": True,
            "supervisor_id": None,
        },
        1,
    )
    common.run_worker_process(
        backend, str(tmp_path), make_config().workers[0], ["command"],
        phase="execute", timeout_seconds=1, cleanup_attempt=legacy,
    )
    actual = CleanupAttempt("1" * 32, "2" * 64, None)
    common.run_worker_process(
        backend, str(tmp_path), make_config().workers[0], ["command"],
        phase="execute", timeout_seconds=1, cleanup_attempt=actual,
    )

    assert forwarded == [None, actual]


def test_worker_process_classifies_definitive_prelaunch_failure() -> None:
    class Process:
        @staticmethod
        def start(admission=None) -> None:
            raise ProcessPreLaunchError("spawn failed before target launch")

    class Backend:
        @staticmethod
        def build_exec_process(*_args, **_kwargs):
            return Process()

    with pytest.raises(common.WorkerProcessPreLaunchError):
        common.run_worker_process(
            Backend(), "container", make_config().workers[0], ["command"],
            phase="execute", timeout_seconds=10,
        )


def test_worker_process_latches_cancellation_before_spawn() -> None:
    cancellation = TaskCancellation()
    cancellation.cancel("project stopped during setup")

    class Process:
        started = False
        cancelled = False

        def start(self, admission=None) -> None:
            if admission is not None and not admission():
                raise ProcessStartRejected("cancelled")
            self.started = True

        def cancel(self, _reason: str) -> None:
            self.cancelled = True

        def kill(self) -> None:
            return None

    process = Process()

    class Backend:
        @staticmethod
        def build_exec_process(*_args, **_kwargs):
            return process

    with pytest.raises(common.WorkerProcessAdmissionError):
        common.run_worker_process(
            Backend(),
            "container",
            make_config().workers[0],
            ["command"],
            phase="execute",
            timeout_seconds=10,
            cancellation=cancellation,
        )

    assert process.cancelled
    assert not process.started


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (ApiResult(0, text="transport lost"), "commit_pending"),
        (ApiResult(200, text="{broken", uncertain=True), "commit_pending"),
        (ApiResult(503, text="upstream error"), "commit_pending"),
        (ApiResult(403, text="inactive"), "needs_attention"),
        (ApiResult(409, text="stale"), "needs_attention"),
        (ApiResult(422, text="invalid"), "needs_attention"),
    ],
)
def test_conclude_response_classification_preserves_uncertain_commands(
    response: ApiResult, expected: str,
) -> None:
    client = FakeClient(make_project(steps=[make_step()]))
    client.conclude_step = lambda *_args, **_kwargs: response  # type: ignore[method-assign]

    result = write_conclude_result_with_fact_id(
        client,
        "proj_001",
        "s001",
        "test-worker",
        "result",
        make_execute_identity(),
        "stable-commit-key",
        source="classification-test",
    )

    assert result.status == expected
    assert client.released == []


def test_decide_package_excludes_frozen_condition_history(tmp_path) -> None:
    config = make_config()
    project = _add_relation_evidence(make_project())
    project.facts[1].artifact_ids = ["visible-artifact"]
    snapshot_bytes, identity, _, _ = _decision_context(tmp_path, project, config)

    assert b'"condition_history":[' in snapshot_bytes
    assert b'"condition_history":[]' not in snapshot_bytes
    assert b'"command":"bind"' in snapshot_bytes
    pin = derive_decision_context_pin(
        snapshot_bytes,
        identity,
        project_id=project.project.id,
        project_created_at=project.project.created_at,
        policy=SELECTED_DECISION_CONTEXT_POLICY,
    )
    hints_text = operator_context(pin.frozen.detail)
    for _, content in pin.model_package().files():
        assert b'"condition_history"' not in content
    assert "condition_history" not in hints_text
    assert "frozen witness" not in hints_text
    assert b'"relations":' in pin.model_package().context
    assert b"condition_never_bound" in pin.model_package().context
    assert json.loads(pin.model_package().index)["artifacts"] == [{"artifact_id": "visible-artifact"}]


@pytest.mark.parametrize("policy", [
    DECISION_CONTEXT_POLICY, LEGACY_SELECTED_DECISION_CONTEXT_POLICY, FINDING_SUMMARY_DECISION_CONTEXT_POLICY,
    RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY, SELECTED_DECISION_CONTEXT_POLICY,
])
def test_decide_recovers_versioned_pin_stages_bounded_context_and_applies_one_plan(
    monkeypatch, tmp_path, policy,
) -> None:
    config = make_config()
    project = _add_evidence(make_project())
    tail_identifier = "[fixture-revision: POLAR-LARCH-042]"
    frozen_description = "가" * 400 + " " + tail_identifier
    project.facts[1].description = frozen_description
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    _, identity, store, record = _decision_context(tmp_path, project, config, policy=policy)
    client.project.hints[0].content = "live hint mutation {max_steps} 유니코드"
    client.project.facts[1].description = "live fact mutation"

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_args, **_kwargs: ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next step"}]}}',
            "",
        ),
    )

    outcome = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "success"
    assert client.created_steps == []
    assert len(client.applied_plans) == 1
    delta = client.applied_plans[0][2]
    assert delta.steps[0].client_key == "step-000"
    assert delta.steps[0].description == "next step"
    assert client.released_decisions == []
    assert lease.started and lease.stopped
    assert store.load(project.project.id)["context_policy"] == policy
    assert len(containers.writes) == 3
    assert {name for name, _, _ in containers.writes} == {"container-proj_001"}
    paths = {Path(path).name: path for _, path, _ in containers.writes}
    assert set(paths) == {DECISION_CONTEXT_FILENAME, DECISION_ANNEX_FILENAME, DECISION_INDEX_FILENAME}
    assert len({Path(path).parent for path in paths.values()}) == 1
    assert all(path.startswith("/tmp/cairn-prompts/decide-") for path in paths.values())
    contents = {Path(path).name: content for _, path, content in containers.writes}
    # Pins from the fixO1 audit journals for this frozen fixture, not today's renderer.
    historical_pins = {
        FINDING_SUMMARY_DECISION_CONTEXT_POLICY: "0517515ead2619445a526d1bf349a50d35500462def4d4356a9bca925a511214",
        RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY: "72a1ec669220ecf35fe67679175ed5718895f172f53d1b3fe6118f5a8eee553f",
    }
    if policy in historical_pins:
        assert hashlib.sha256(rfc8785.dumps(contents)).hexdigest() == historical_pins[policy]
    selected = json.loads(contents[DECISION_CONTEXT_FILENAME])
    assert selected["policy"] == (LEGACY_SELECTED_DECISION_CONTEXT_POLICY if policy == DECISION_CONTEXT_POLICY else policy)
    assert selected["project"]["title"] == "test"
    assert selected["evidence"]["policy"] == "rabbit:evidence-current-use:v1"
    [excerpt] = [row for row in selected["facts"] if row["id"] == "f001"]
    assert excerpt["description_truncated"] is True
    assert excerpt["description"] == "가" * 341
    assert tail_identifier not in contents[DECISION_CONTEXT_FILENAME]
    assert tail_identifier in contents[DECISION_ANNEX_FILENAME]
    [reread] = json.loads(contents[DECISION_ANNEX_FILENAME])["facts"]
    assert reread["id"] == "f001"
    assert reread["description"] == frozen_description
    assert reread["reread_of_selected"] is True
    assert "use the clue" not in contents[DECISION_CONTEXT_FILENAME]
    [prompt] = driver.execute_prompts
    assert prompt.startswith("# Project hints\n")
    assert prompt.count("use the clue") == 1
    assert "live hint mutation" not in prompt
    assert all("live fact mutation" not in content for content in contents.values())
    assert all(path in prompt for path in paths.values())
    assert "snapshot.json" not in prompt
    assert "read the entire file" not in prompt
    assert "reread indexed Facts, including truncated selections" in prompt
    assert "omission is not absence" in prompt.lower()
    assert "Only when a diagnostic or exploratory question genuinely compares explanations" in prompt
    assert "do not invent hypotheses" in prompt
    assert "neither an execution limitation nor a missing observation refutes the expectation" in prompt
    [ordinary_example] = [
        line for line in prompt.splitlines()
        if "fixture-v2.csv를 열어 읽고 status가 READY인 행을 센다" in line
    ]
    assert "H1" not in ordinary_example and "H2" not in ordinary_example


@pytest.mark.parametrize("capture_state", ["ordinary", "complete-spill", "incomplete-short"])
def test_decide_uses_complete_cli_answer_not_diagnostic_stdout(monkeypatch, tmp_path, request, capture_state: str) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _, identity, store, record = _decision_context(tmp_path, project, config)
    monkeypatch.setattr(cli_output, "CLI_PREVIEW_BYTES", 256)
    monkeypatch.setattr(cli_output, "CLI_LOG_BYTES", 128)
    answer = '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"Read a local fixture"}]}}'
    capture = CliStreamCapture(response=True)
    if capture_state == "complete-spill":
        capture.append("p" * 256 + "\n" + answer + "\n" + "s" * 256)
    else:
        capture.append(answer)
    complete = capture_state != "incomplete-short"
    stdout, overflow = capture.finish(complete=complete)
    if capture_state == "complete-spill":
        assert answer not in stdout and len(stdout.encode()) == 256
        assert overflow is not None and overflow.log_truncated and overflow.log is not None
        request.addfinalizer(overflow.log.close)
        assert overflow.log.read() == b"p" * 128
        overflow.log.seek(0)
    else:
        assert stdout == answer
    monkeypatch.setattr(decide, "get_driver", lambda *_args: FakeDriver())
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(FakeLease()))
    monkeypatch.setattr(decide, "run_worker_process", lambda *_a, **_kw: ProcessResult(
        0, stdout, "", pipes_drained=complete, stdout_overflow=overflow,
    ))

    worker = config.workers[0]
    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id, worker,
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    if complete:
        assert outcome == "success" and client.released_decisions == []
        [(_, _, plan, commit_key)] = client.applied_plans
        assert commit_key == record["commit_key"]
        assert [step.description for step in plan.steps] == ["Read a local fixture"]
    else:
        assert outcome == "failed" and saved["release_outcome"] == "parse_failed"
        assert client.applied_plans == []
        assert client.released_decisions == [(project.project.id, worker.name, identity, record["release_key"])]


def test_decide_compatibility_near_arg_limit_preserves_frozen_hint(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    # Leave space for the current template and staged paths while staying near the limit.
    frozen_hint = "x" * 119_700
    project.hints[0].id = "h"
    project.hints[0].content = frozen_hint
    client = FakeClient(project)
    driver = FakeDriver()
    _, identity, store, record = _decision_context(tmp_path, project, config)
    live_hint = "live replacement hint after snapshot"
    client.project.hints[0].content = live_hint

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(FakeLease()))
    monkeypatch.setattr(
        decide, "run_worker_process",
        lambda *_a, **_k: ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next step"}]}}',
            "",
        ),
    )

    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "success"
    [prompt] = driver.execute_prompts
    assert prompt.count(frozen_hint) == 1
    assert live_hint not in prompt
    prompt_bytes = len(prompt.encode("utf-8"))
    assert COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES - 1024 < prompt_bytes <= COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES


def test_decide_candidate_is_checkpointed_once_and_receipt_recovery_never_reruns_worker(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    process_runs = 0
    apply_responses = deque([ApiResult(503, text="uncertain"), ApiResult(200, {})])
    applied_requests: list[tuple[dict, str]] = []

    def run_candidate(*_args, **_kwargs):
        nonlocal process_runs
        process_runs += 1
        return ProcessResult(
            0,
            json.dumps({
                "accepted": True,
                "data": {
                    "steps": [{"from": ["f001"], "description": "review safely"}],
                    "conflict_candidates": [{
                        "fact_ids": ["origin", "f001"],
                        "evidence_ref": {"kind": "fact", "fact_id": "origin"},
                        "reason": "frozen observations may conflict",
                    }],
                },
            }),
            "",
        )

    def apply_plan(_project_id, _identity, delta, key):
        applied_requests.append((delta.model_dump(mode="json", by_alias=True), key))
        return apply_responses.popleft()

    client.apply_plan = apply_plan  # type: ignore[method-assign]
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(decide, "run_worker_process", run_candidate)

    first = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    )
    assert first == "commit_pending"
    checkpoint = store.load(project.project.id)
    assert checkpoint["version"] == 2
    assert checkpoint["status"] == "commit_pending"
    assert checkpoint["plan_delta"] == applied_requests[0][0]
    assert applied_requests[0][1] == checkpoint["commit_key"]
    assert checkpoint["plan_delta"]["candidate_model"] == {
        "driver": "mock", "configured_model_id": None,
    }

    monkeypatch.setattr(
        decide, "get_driver",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("worker reran")),
    )
    second = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert second == "success"
    assert process_runs == 1
    assert applied_requests == [
        (checkpoint["plan_delta"], checkpoint["commit_key"]),
        (checkpoint["plan_delta"], checkpoint["commit_key"]),
    ]
    assert store.load(project.project.id)["status"] == "done"


def test_malformed_candidate_and_release_checkpoint_failure_do_not_log_reason(
    monkeypatch, tmp_path, caplog,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    secret = "MODEL-SECRET-MALFORMED-REASON"

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_args, **_kwargs: ProcessResult(
            0,
            json.dumps({
                "accepted": True,
                "data": {
                    "conflict_candidates": [{
                        "fact_ids": ["origin", "f001"],
                        "evidence_ref": {"kind": "fact", "fact_id": "origin"},
                        "reason": secret,
                        "unexpected": "forces bounded validation failure",
                    }],
                },
            }),
            "",
        ),
    )
    original_save = store.save
    failed = False

    def fail_first_release_checkpoint(value):
        nonlocal failed
        if value.get("status") == "release_pending" and not failed:
            failed = True
            raise OSError("injected release checkpoint failure")
        return original_save(value)

    monkeypatch.setattr(store, "save", fail_first_release_checkpoint)
    caplog.set_level("WARNING", logger="cairn.dispatcher.tasks.decide")

    outcome = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "release_pending"
    assert failed is True
    assert "错误类型=ValueError" in caplog.text
    assert "invalid conflict_candidates" not in caplog.text
    assert "injected release checkpoint failure" in caplog.text
    assert secret not in caplog.text


@pytest.mark.parametrize(
    "failure_kind", ["stderr", "provider_error", "unknown_invalid", "unknown_empty"]
)
def test_pi_extraction_failure_and_release_checkpoint_failure_never_log_payload(
    monkeypatch, tmp_path, caplog, failure_kind: str,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    secret = f"MODEL-SECRET-{failure_kind}-PAYLOAD"
    if failure_kind == "stderr":
        stdout = json.dumps({"type": "session", "id": "secret-session"})
        stderr = f"provider stderr included malformed candidate {secret}"
    else:
        stdout = json.dumps({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": (
                    "error" if failure_kind == "provider_error" else secret
                ),
                "errorMessage": (
                    f"provider echoed malformed candidate {secret}"
                    if failure_kind == "provider_error"
                    else None
                ),
                "content": None if failure_kind == "unknown_invalid" else [],
            },
        })
        stderr = ""

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: PiDriver(local=True))
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_args, **_kwargs: ProcessResult(0, stdout, stderr),
    )
    original_save = store.save
    failed = False

    def fail_first_release_checkpoint(value):
        nonlocal failed
        if value.get("status") == "release_pending" and not failed:
            failed = True
            raise OSError("injected release checkpoint failure")
        return original_save(value)

    monkeypatch.setattr(store, "save", fail_first_release_checkpoint)
    caplog.set_level("WARNING", logger="cairn.dispatcher.tasks.decide")

    outcome = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "release_pending"
    assert failed is True
    assert "决策解析失败" in caplog.text
    assert "injected release checkpoint failure" in caplog.text
    assert secret not in caplog.text
    assert "provider echoed malformed candidate" not in caplog.text


def test_execute_and_conclude_mock_prompts_remain_single_raw_json_documents(monkeypatch) -> None:
    config = make_config()
    config.runtime.prompt_group = "mock"
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    results = iter([
        ProcessResult(0, "not-json", ""),
        ProcessResult(0, '{"accepted":true,"data":{"description":"mock summary"}}', ""),
    ])

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, containers, project, "facts: []", step, config.workers[0],
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    assert json.loads(driver.execute_prompts[0]) == {"phase": "execute", "step_id": "s001"}
    assert json.loads(driver.conclude_prompts[0]) == {
        "phase": "execute_conclude", "step_id": "s001",
    }
    assert "Execute working context" not in driver.execute_prompts[0]
    assert "Execute working context" not in driver.conclude_prompts[0]


_READY_ROW_STEP = (
    "fixture-v2.csv를 열어 읽고 status가 READY인 행을 센다. "
    "한 개 이상이면 기대를 확인하고, 전체를 읽어 0개면 이 버전에 한해 반박한다. "
    "끝까지 읽지 못하면 미결정이다. 개수나 읽기를 막는 문제가 확인되면 중단한다."
)
_READY_ROW_COMPLETE_ZERO = (
    "fixture-v2.csv의 데이터 행 24개를 모두 읽었고 READY는 0개였다. "
    "기대한 1개 이상과 달라 이 파일 버전에 한해 기대를 반박한다. "
    "읽기 제한은 없었다. 이 버전은 READY 행이 필요한 작업의 전제 조건을 충족하지 않는다."
)


def test_execute_nonmock_context_precedes_hints_and_unchanged_staged_graph(monkeypatch) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    step = make_step().model_copy(update={"goal_id": "g001", "description": _READY_ROW_STEP})
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    graph_yaml = "facts:\n- id: f001\n  description: immutable graph bytes\n"

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(
        execute,
        "_run_process",
        lambda *_args, **_kwargs: ProcessResult(
            0, json.dumps({"accepted": True, "data": {"description": _READY_ROW_COMPLETE_ZERO}}), "",
        ),
    )

    outcome = execute.run_execute_task(
        config, client, containers, project, graph_yaml, step, worker,
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    [prompt] = driver.execute_prompts
    assert prompt.index("# Execute working context") < prompt.index("# Project hints")
    assert prompt.index("# Project hints") < prompt.index("# Task")
    assert prompt.index("# Task") < prompt.index("## Graph")
    assert prompt.count("immutable graph bytes") == 0
    assert containers.writes[0][2] == graph_yaml.strip()
    assert containers.writes[0][1].endswith("/graph.yaml")
    assert _READY_ROW_STEP in prompt
    assert "state what you actually observed" in prompt
    assert "say explicitly that no observation was obtained" in prompt
    assert "An unmade observation is not a negative result" in prompt
    assert client.concluded == [("proj_001", "s001", "test-worker", _READY_ROW_COMPLETE_ZERO)]
    assert driver.conclude_prompts == []


def test_execute_compatibility_near_arg_limit_sheds_only_context(monkeypatch) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    description = "x" * 122_010
    step = make_step().model_copy(update={"description": description, "goal_id": "g001"})
    project = make_project(steps=[step])
    latest_hint = "latest-authority-hint-".ljust(1_450, "h")
    latest_project = project.model_copy(update={
        "hints": [Hint(
            id="h-new",
            content=latest_hint,
            creator="human",
            created_at="2026-01-01T00:00:03Z",
        )],
    })
    client = FakeClient(project)
    driver = FakeDriver()
    lease = FakeLease()

    monkeypatch.setattr(client, "get_project_without_evidence", lambda _: latest_project)
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    results = iter([
        ProcessResult(0, "not-json", ""),
        ProcessResult(0, '{"accepted":true,"data":{"description":"verified"}}', ""),
    ])
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), project,
        "facts:\n- id: f001", step, worker, make_execute_identity(),
        "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    [prompt] = driver.execute_prompts
    prompt_bytes = len(prompt.encode("utf-8"))
    assert 126 * 1024 < prompt_bytes <= COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES
    assert latest_hint not in prompt
    assert prompt.count(description) == 1
    assert "Execution time budget:" in prompt
    assert "leave follow-up work to Decide" in prompt
    [conclude_prompt] = driver.conclude_prompts
    assert conclude_prompt.count(latest_hint) == 1
    conclude_prompt_bytes = len(conclude_prompt.encode("utf-8"))
    assert conclude_prompt_bytes <= COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES
    assert conclude_prompt.count(description) == 1
    assert "Dispatcher interruption reason: invalid_response" in conclude_prompt
    assert "Do not relabel these as timeouts" in conclude_prompt


@pytest.mark.parametrize(
    ("interrupted_process", "reason", "summary"),
    [
        pytest.param(
            ProcessResult(0, "not-json", ""),
            "invalid_response",
            _READY_ROW_COMPLETE_ZERO + " 최종 응답은 invalid_response로 거부됐다.",
            id="invalid_response",
        ),
        pytest.param(
            ProcessResult(-1, "", "", timed_out=True),
            "execution_timeout",
            "fixture-v2.csv의 헤더에서 status 열을 확인했다. "
            "execution_timeout으로 데이터 행을 끝까지 읽지 못했다. "
            "기대한 READY 행의 개수는 미검증이고, 이 버전에 READY 행이 있는지는 미결정이다.",
            id="execution_timeout",
        ),
    ],
)
def test_execute_conclude_nonmock_uses_no_optional_evidence_lookup_and_keeps_session(
    monkeypatch, interrupted_process: ProcessResult, reason: str, summary: str,
) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    step = make_step().model_copy(update={"goal_id": "g001", "description": _READY_ROW_STEP})
    project = make_project(steps=[step])
    client = FakeClient(project)
    monkeypatch.setattr(client, "get_project", lambda _: pytest.fail("unexpected evidence lookup"))
    containers = FakeContainerManager()

    class CapturingDriver(FakeDriver):
        def __init__(self) -> None:
            super().__init__()
            self.conclude_sessions: list[str] = []

        def build_conclude(self, worker, prompt, session):
            self.conclude_sessions.append(session)
            return super().build_conclude(worker, prompt, session)

    driver = CapturingDriver()
    lease = FakeLease()
    results = iter([
        interrupted_process,
        ProcessResult(0, json.dumps({"accepted": True, "data": {"description": summary}}), ""),
    ])

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, containers, project, "facts: []", step, worker,
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    [conclude_prompt] = driver.conclude_prompts
    assert conclude_prompt.startswith("# Execute working context\n")
    assert '"availability":"unavailable"' in conclude_prompt
    assert f"Dispatcher interruption reason: {reason}." in conclude_prompt
    assert _READY_ROW_STEP in conclude_prompt
    assert "Available tool: read only" in conclude_prompt
    assert "retain verified observations, including partial ones" in conclude_prompt
    assert "Name any decisive check that remains unverified" in conclude_prompt
    assert "If no observation was obtained at all, say that too" in conclude_prompt
    assert "An unmade observation is not a negative result" in conclude_prompt
    assert driver.conclude_sessions == ["session-001"]
    assert client.concluded == [("proj_001", "s001", "test-worker", summary)]


def test_interrupted_step_evidence_survives_conclude_and_is_readable_by_next_execute(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    config.runtime.execution = "local"
    config.container = None
    config.local = LocalConfig(workspace_root=str(tmp_path / "workspace"))
    worker = config.workers[0].model_copy(update={"type": "claudecode"})
    step = make_step().model_copy(update={"goal_id": "g001", "description": "Read the fixture header.\nDo not change it."})
    project = make_project(steps=[step])
    client = FakeClient(project)
    driver = FakeDriver()

    class FakeWorkspaceBackend:
        def ensure_running(self, project_id: str) -> str:
            workspace = tmp_path / "workspace" / project_id
            workspace.mkdir(parents=True, exist_ok=True)
            return str(workspace)

        def write_text_file(self, _workspace: str, path: str, content: str) -> None:
            target = Path(path)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")

    backend = FakeWorkspaceBackend()
    monkeypatch.setattr(common, "GRAPH_SNAPSHOT_ROOT", str(tmp_path / "prompts"))
    note_path = "evidence/s001.md"
    confirmed = "The fixture has a status header."
    evidence_note = (
        f"# Confirmed observations\n{confirmed}\n# Conditions\nFixture revision 2.\n"
        "# Evidence file locations\nfixture-v2.csv\n# What remains unconfirmed\nREADY row count.\n"
        "# Next questions worth checking\nAre any rows READY?\n"
    )

    def interrupted_worker(_backend, cwd, *_args, phase, **_kwargs):
        note = Path(cwd) / note_path
        if phase == "execute":
            [prompt] = driver.execute_prompts
            assert note_path in prompt
            assert "Maintain" in prompt and "what remains unconfirmed" in prompt
            note.parent.mkdir()
            note.write_text(evidence_note, encoding="utf-8")
            return ProcessResult(-1, "", "", timed_out=True)
        assert phase == "execute_conclude"
        [prompt] = driver.conclude_prompts
        assert note_path in prompt
        assert "Available tool: read only" in prompt and "Never create a file" in prompt
        assert note.read_text(encoding="utf-8") == evidence_note
        return ProcessResult(0, json.dumps({"accepted": True, "data": {"description": confirmed}}), "")

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(execute, "_run_process", interrupted_worker)
    assert execute.run_execute_task(
        config, client, backend, project, serialize_graph(project), step, worker,
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    ) == "success"
    assert client.concluded == [(project.project.id, step.id, worker.name, confirmed)]
    # Mirror the successful server conclusion in the in-process client.
    step.worker = None
    step.to = "f002"
    step.concluded_at = step.created_at
    project.facts.append(Fact(id="f002", description=confirmed, producer_step_id=step.id))
    _, identity, store, record = _decision_context(tmp_path, project, config)

    def decide_from_note(_backend, cwd, *_args, **_kwargs):
        prompt = driver.execute_prompts[-1]
        context_path = re.search(r"^(.+/decision-context\.json)$", prompt, re.MULTILINE)
        assert context_path is not None
        context = json.loads(Path(context_path.group(1)).read_bytes())
        assert context["step_evidence"] == [{
            "step_id": step.id, "path": note_path, "summary": "Read the fixture header. Do not change it.",
        }]
        assert "include its evidence path in the Step description" in prompt
        assert "READY row count" not in json.dumps(context)
        assert (Path(cwd) / note_path).read_text(encoding="utf-8") == evidence_note
        return ProcessResult(0, json.dumps({"accepted": True, "data": {"steps": [{
            "from": ["f002"], "description": f"Read {note_path} before reviewing the recorded row count.",
        }]}}), "")

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(decide, "run_worker_process", decide_from_note)
    assert decide.run_decide_task(
        config, client, backend, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "success"
    [planned] = client.applied_plans[0][2].steps
    next_step = make_step("s002").model_copy(update={"from_": planned.from_, "description": planned.description})
    project.steps.append(next_step)

    def execute_from_note(_backend, cwd, *_args, phase, **_kwargs):
        assert phase == "execute"
        prompt = driver.execute_prompts[-1]
        assert next_step.description in prompt and "evidence/s002.md" in prompt
        assert f'"step_evidence_paths":["{note_path}"]' in prompt
        assert (Path(cwd) / note_path).read_text(encoding="utf-8") == evidence_note
        assert len(prompt.encode("utf-8")) <= COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES
        return ProcessResult(0, '{"accepted":true,"data":{"description":"Reviewed the prior evidence."}}', "")

    monkeypatch.setattr(execute, "_run_process", execute_from_note)
    assert execute.run_execute_task(
        config, client, backend, project, serialize_graph(project), next_step, worker,
        make_execute_identity(), "release-key-2", "commit-key-2", TaskCancellation(),
    ) == "success"


def test_execute_conclude_uses_matching_advisory_evidence_and_latest_hint_baseline(
    monkeypatch,
) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    description = "d" * 115_000
    step = make_step().model_copy(update={"goal_id": "g001", "description": description})
    advisory = _add_evidence(make_project(steps=[step]))
    latest_hint = "latest-authority-hint-" + "h" * 1000
    latest = make_project(steps=[step]).model_copy(update={
        "hints": [Hint(
            id="h-latest",
            content=latest_hint,
            creator="human",
            created_at="2026-01-01T00:00:03Z",
        )],
    })
    client = FakeClient(advisory)
    ordinary_reads: list[str] = []
    client.get_project = lambda project_id: ordinary_reads.append(project_id) or advisory  # type: ignore[method-assign]
    client.get_project_without_evidence = lambda _project_id: latest  # type: ignore[method-assign]
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    results = iter([
        ProcessResult(0, "not-json", ""),
        ProcessResult(0, '{"accepted":true,"data":{"description":"evidence summary"}}', ""),
    ])

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, containers, advisory, "facts: []", step, worker,
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    [conclude_prompt] = driver.conclude_prompts
    assert len(conclude_prompt.encode("utf-8")) <= COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES
    assert conclude_prompt.count(description) == 1
    assert latest_hint in conclude_prompt
    assert "use the clue" not in conclude_prompt
    assert '"availability":"available"' in conclude_prompt
    assert '"fact_id":"f001"' in conclude_prompt
    assert ordinary_reads == []
    # Authority graph staging still comes from the evidence-free latest projection.
    assert "evidence:" not in containers.writes[-1][2]


def test_execute_conclude_accepts_own_fresh_claim_transition_without_lookup(
    monkeypatch,
) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    held_step = make_step().model_copy(update={"worker": None, "goal_id": "g001"})
    advisory = _add_evidence(make_project(steps=[held_step]))
    latest_step = held_step.model_copy(update={
        "worker": worker.name,
        "last_heartbeat_at": "2026-01-01T00:00:04Z",
    })
    latest = make_project(steps=[latest_step])
    client = FakeClient(advisory)
    ordinary_reads: list[str] = []
    client.get_project = lambda project_id: ordinary_reads.append(project_id) or advisory  # type: ignore[method-assign]
    client.get_project_without_evidence = lambda _project_id: latest  # type: ignore[method-assign]
    driver = FakeDriver()
    results = iter([
        ProcessResult(0, "not-json", ""),
        ProcessResult(0, '{"accepted":true,"data":{"description":"fresh claim"}}', ""),
    ])

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(FakeLease()))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), advisory, "facts: []", held_step, worker,
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    [conclude_prompt] = driver.conclude_prompts
    assert '"availability":"available"' in conclude_prompt
    assert '"fact_id":"f001"' in conclude_prompt
    assert ordinary_reads == []


def test_conclude_advisory_rejects_fresh_claim_by_unexpected_worker() -> None:
    held_step = make_step().model_copy(update={"worker": None})
    advisory = _add_evidence(make_project(steps=[held_step]))
    latest_step = held_step.model_copy(update={"worker": "other-worker"})
    latest = make_project(steps=[latest_step])

    result = execute._matching_conclude_advisory_project(
        latest, advisory, held_step, "test-worker",
    )

    assert result is latest


def test_execute_conclude_mismatched_advisory_step_state_degrades_without_lookup(
    monkeypatch,
) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    step = make_step().model_copy(update={"goal_id": "g001"})
    latest = make_project(steps=[step])
    advisory_step = step.model_copy(update={"goal_id": "g-stale"})
    advisory = _add_evidence(make_project(steps=[advisory_step]))
    client = FakeClient(advisory)
    client.get_project = lambda _project_id: (_ for _ in ()).throw(AssertionError("no optional GET"))  # type: ignore[method-assign]
    client.get_project_without_evidence = lambda _project_id: latest  # type: ignore[method-assign]
    driver = FakeDriver()
    results = iter([
        ProcessResult(0, "not-json", ""),
        ProcessResult(0, '{"accepted":true,"data":{"description":"fallback"}}', ""),
    ])

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(FakeLease()))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), advisory, "facts: []", step, worker,
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    [conclude_prompt] = driver.conclude_prompts
    assert '"availability":"unavailable"' in conclude_prompt
    assert '"fact_id":"f001"' not in conclude_prompt


@pytest.mark.parametrize(
    ("updates", "matches"),
    [
        ({"goal_id": "g-other"}, False),
        ({"from_": ["f-other"]}, False),
        ({"to": "f-result"}, False),
        ({"concluded_at": "2026-01-02T00:00:00Z"}, False),
        ({"abandoned": True}, False),
        ({"worker": "other-worker"}, False),
        ({"last_heartbeat_at": "2026-01-02T00:00:00Z"}, True),
    ],
)
def test_conclude_advisory_step_match_uses_relevant_state_not_heartbeat(
    updates, matches,
) -> None:
    step = make_step()
    latest = make_project(steps=[step])
    advisory_step = step.model_copy(update=updates)
    advisory = _add_evidence(make_project(steps=[advisory_step]))

    result = execute._matching_conclude_advisory_project(
        latest, advisory, step, "test-worker",
    )

    assert (result is advisory) is matches
    assert (result is latest) is (not matches)


def test_conclude_repair_budget_starts_after_advisory_rendering(monkeypatch) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    driver = FakeDriver()
    now = [0.0]
    timeouts: list[int] = []
    results = iter([
        ProcessResult(0, "not-json", ""),
        ProcessResult(0, '{"accepted":true,"data":{"description":"repaired"}}', ""),
    ])

    monkeypatch.setattr(execute.time, "perf_counter", lambda: now[0])
    monkeypatch.setattr(execute, "project_allows_conclude_fallback", lambda *_a, **_k: True)

    def delayed_compose(**kwargs):
        now[0] = 9.2
        return kwargs["task_prompt"]

    def observed(*_args, timeout, **_kwargs):
        timeouts.append(timeout)
        now[0] = 10.1
        return next(results)

    monkeypatch.setattr(execute, "compose_execute_prompt", delayed_compose)
    monkeypatch.setattr(execute, "_run_observed_process", observed)

    outcome = execute._try_conclude_fallback(
        config,
        client,
        FakeContainerManager(),
        "container",
        worker,
        make_execute_identity(),
        "release-key",
        "commit-key",
        driver,
        project.project.id,
        step,
        "facts: []",
        project,
        "session-001",
        FakeLease(),
        TaskCancellation(),
        10,
    )

    assert outcome == "success"
    assert timeouts == [10, 9]
    assert client.concluded == [("proj_001", "s001", "test-worker", "repaired")]


def test_pi_unknown_stop_reason_is_absent_from_execute_and_conclude_logs(
    monkeypatch, caplog,
) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()
    secret = "MODEL-SECRET-EXECUTE-CONCLUDE-STOP"
    malformed = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": secret,
            "content": None,
        },
    })
    empty = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": secret,
            "content": [],
        },
    })
    results: Iterator[ProcessResult] = iter([
        ProcessResult(0, malformed, ""),
        ProcessResult(0, empty, ""),
    ])

    driver = PiDriver(local=True)
    monkeypatch.setattr(driver, "prepare_session", lambda: "secret-free-session")
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))
    caplog.set_level("WARNING", logger="cairn.dispatcher.tasks.execute")

    outcome = execute.run_execute_task(
        config,
        client,
        containers,
        project,
        "graph",
        step,
        worker,
        make_execute_identity(),
        "release-key",
        "commit-key",
        TaskCancellation(),
    )

    assert outcome == "failed"
    assert "执行解析失败" in caplog.text
    assert "收尾响应读取失败" in caplog.text
    assert "错误类型=ValueError" in caplog.text
    assert "stopReason=unknown" not in caplog.text
    assert secret not in caplog.text


def test_pi_overlong_integer_line_is_skipped_through_execute_task(
    monkeypatch, caplog,
) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()
    malformed = '{"too_large":' + ('9' * 5000) + '}'

    def stream(description: str, *, include_session: bool) -> str:
        lines = [malformed]
        if include_session:
            lines.append(json.dumps({"type": "session", "id": "valid-session"}))
        lines.append(json.dumps({
            "type": "message_end",
            "message": {
                "role": "assistant", "stopReason": "stop",
                "content": [{"type": "text", "text": json.dumps({
                    "accepted": True, "data": {"description": description},
                })}],
            },
        }))
        return "\n".join(lines)

    results: Iterator[ProcessResult] = iter([
        ProcessResult(0, stream("draft fact", include_session=True), ""),
        ProcessResult(0, stream("confirmed fact", include_session=False), ""),
    ])
    driver = PiDriver(local=True)
    monkeypatch.setattr(driver, "prepare_session", lambda: None)
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))
    caplog.set_level("WARNING", logger="cairn.dispatcher.tasks.execute")

    outcome = execute.run_execute_task(
        config, client, containers, project, "graph", step, worker,
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    assert client.concluded == [("proj_001", "s001", "test-worker", "draft fact")]
    assert "999999" not in caplog.text


def test_pi_schema_field_names_are_absent_from_execute_and_conclude_logs(
    monkeypatch, caplog,
) -> None:
    config = make_config()
    worker = config.workers[0].model_copy(update={"type": "pi"})
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()
    secret = "MODEL-SECRET-UNEXPECTED-FIELD"

    def pi_message() -> str:
        return json.dumps({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "stop",
                "content": [{
                    "type": "text",
                    "text": json.dumps({
                        "accepted": True,
                        "data": {
                            "description": "valid extracted text",
                            secret: "must never reach logs",
                        },
                    }),
                }],
            },
        })

    results: Iterator[ProcessResult] = iter([
        ProcessResult(0, pi_message(), ""),
        ProcessResult(0, pi_message(), ""),
    ])
    driver = PiDriver(local=True)
    monkeypatch.setattr(driver, "prepare_session", lambda: "schema-secret-session")
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))
    caplog.set_level("WARNING", logger="cairn.dispatcher.tasks.execute")

    outcome = execute.run_execute_task(
        config,
        client,
        containers,
        project,
        "graph",
        step,
        worker,
        make_execute_identity(),
        "release-key",
        "commit-key",
        TaskCancellation(),
    )

    assert outcome == "failed"
    assert "执行解析失败" in caplog.text
    assert "收尾解析失败" in caplog.text
    assert "错误类型=ValueError" in caplog.text
    assert secret not in caplog.text
    assert "must never reach logs" not in caplog.text


def test_decide_package_is_exact_fsynced_alive_during_run_and_cleaned(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    config.runtime.execution = "local"
    config.container = None
    config.local = LocalConfig(workspace_root=str(tmp_path / "workspace"))
    backend = LocalBackend(config.local)
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    pin = derive_decision_context_pin(
        snapshot_bytes, identity, project_id=project.project.id,
        project_created_at=project.project.created_at, policy=SELECTED_DECISION_CONTEXT_POLICY,
    )
    expected_files = dict(pin.model_package().files())
    package_path = tmp_path / "package-parent" / "rabbit-decision-package-fixed"
    fsynced_kinds: list[str] = []
    original_fsync = common.os.fsync

    def make_package(*, prefix: str) -> str:
        assert prefix == "rabbit-decision-package-"
        package_path.mkdir(parents=True)
        return str(package_path)

    def observe_fsync(descriptor: int) -> None:
        mode = common.os.fstat(descriptor).st_mode
        fsynced_kinds.append(
            "directory" if stat.S_ISDIR(mode) else "file" if stat.S_ISREG(mode) else "other"
        )
        original_fsync(descriptor)

    def run_while_package_exists(*_args, **_kwargs) -> ProcessResult:
        assert package_path.stat().st_mode & 0o777 == 0o700
        assert {path.name for path in package_path.iterdir()} == set(expected_files)
        for name, content in expected_files.items():
            path = package_path / name
            assert path.read_bytes() == content
            assert path.stat().st_mode & 0o777 == 0o600
            assert str(path) in driver.execute_prompts[0]
        # Stage all three files before the cleanup-observation checkpoint.
        assert fsynced_kinds[-6:] == [
            "file", "file", "file", "directory", "file", "directory",
        ]
        return ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}',
            "",
        )

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(common.tempfile, "mkdtemp", make_package)
    monkeypatch.setattr(common.os, "fsync", observe_fsync)
    monkeypatch.setattr(decide, "run_worker_process", run_while_package_exists)

    assert decide.run_decide_task(
        config, client, backend, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "success"
    assert not package_path.exists()


def test_decide_package_rejects_effective_local_workspace_root(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    workspace_root = tmp_path / "effective-workspace"
    config.runtime.execution = "local"
    config.container = None
    config.local = LocalConfig(workspace_root=str(workspace_root))
    backend = LocalBackend(config.local)
    assert backend.workspace_root == workspace_root
    package_path = backend.workspace_root / "rabbit-decision-package-overlap"
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)

    def make_overlapping_package(*, prefix: str) -> str:
        assert prefix == "rabbit-decision-package-"
        package_path.mkdir(parents=True)
        return str(package_path)

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(common.tempfile, "mkdtemp", make_overlapping_package)
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("overlapping package must not launch")
        ),
    )

    assert decide.run_decide_task(
        config, client, backend, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "failed"
    assert driver.execute_prompts == []
    assert not package_path.exists()


@pytest.mark.parametrize(
    ("mode", "expected_outcome"),
    [("normal", "success"), ("error", "failed"), ("cancel", "cancelled")],
)
def test_local_decide_context_is_private_and_attempt_scoped(
    monkeypatch, tmp_path, mode, expected_outcome,
) -> None:
    config = make_config()
    config.runtime.execution = "local"
    config.container = None
    config.local = LocalConfig(workspace_root=str(tmp_path / "workspace"))
    backend = LocalBackend(config.local)
    project = make_project()
    client = FakeClient(project)
    cancellation = TaskCancellation()
    snapshot_bytes, identity, store, record = _decision_context(
        tmp_path, project, config,
    )
    pin = derive_decision_context_pin(
        snapshot_bytes, identity, project_id=project.project.id,
        project_created_at=project.project.created_at, policy=SELECTED_DECISION_CONTEXT_POLICY,
    )
    expected_files = dict(pin.model_package().files())
    observed_paths = []

    class PathDriver(FakeDriver):
        def build_decide(self, worker, prompt, session):
            self.execute_prompts.append(prompt)
            match = re.search(
                r"(/[^\n]+/decision-context\.json)", prompt,
            )
            assert match is not None
            path = match.group(1)
            return DriverResult(["decide", "--context", path], session=session)

    driver = PathDriver()

    def run_with_private_context(*args, **_kwargs):
        path = args[3][-1]
        observed_paths.append(path)
        target = Path(path)
        assert target.parent.stat().st_mode & 0o777 == 0o700
        assert {item.name for item in target.parent.iterdir()} == set(expected_files)
        for name, content in expected_files.items():
            item = target.parent / name
            assert item.stat().st_mode & 0o777 == 0o600
            assert item.read_bytes() == content
            assert str(item) in driver.execute_prompts[0]
        if mode == "error":
            raise RuntimeError("provider exploded")
        if mode == "cancel":
            cancellation.cancel("cancel during local Decide")
            return ProcessResult(143, "", "", cancelled=True, cancel_reason="cancelled")
        return ProcessResult(0, '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}', "")

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(decide, "run_worker_process", run_with_private_context)

    assert decide.run_decide_task(
        config, client, backend, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], cancellation, store,
    ) == expected_outcome
    assert len(observed_paths) == 1
    staged = Path(observed_paths[0])
    assert not staged.exists()
    assert not staged.parent.exists()


def test_decide_mock_prompt_remains_one_raw_json_document(monkeypatch, tmp_path) -> None:
    config = make_config()
    config.runtime.prompt_group = "mock"
    project = make_project(steps=[make_step().model_copy(update={"worker": None})])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_a, **_k: ProcessResult(0, '{"accepted":true,"data":{}}', ""),
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "success"

    assert containers.writes == []
    assert len(driver.execute_prompts) == 1
    payload = json.loads(driver.execute_prompts[0])
    assert payload["phase"] == "decide"
    assert payload["fact_ids"] == ["origin", "f001"]
    assert payload["fact_count"] == 2
    assert [step["id"] for step in payload["open_steps"]] == ["s001"]
    assert "Project hints" not in driver.execute_prompts[0]


def test_decide_private_package_failure_releases_without_worker(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    config.runtime.execution = "local"
    config.container = None
    config.local = LocalConfig(workspace_root=str(tmp_path / "workspace"))
    backend = LocalBackend(config.local)
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        common,
        "_write_private_file",
        lambda *_a, **_k: (_ for _ in ()).throw(OSError("fsync failed")),
    )
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("package failure must not launch")
        ),
    )

    assert decide.run_decide_task(
        config, client, backend, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "failed"
    assert driver.execute_prompts == []
    assert client.released_decisions


def test_decide_cancellation_during_package_staging_starts_no_worker(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    cancellation = TaskCancellation()

    class CancellingContainers(FakeContainerManager):
        def write_text_file(self, container_name: str, path: str, content: str) -> None:
            super().write_text_file(container_name, path, content)
            cancellation.cancel("test cancellation after staging")

    containers = CancellingContainers()
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("cancelled staged task must not launch")
        ),
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], cancellation, store,
    ) == "cancelled"
    assert len(containers.writes) == 3
    assert driver.execute_prompts == []
    assert client.released_decisions


@pytest.mark.parametrize("failure_cut", ["before_replace", "after_replace"])
@pytest.mark.parametrize("quarantine_reason", ["pin_mismatch", "rebuild_failed"])
def test_decide_context_quarantine_save_failure_never_releases(
    monkeypatch, tmp_path, failure_cut, quarantine_reason,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    if quarantine_reason == "pin_mismatch":
        record["context_sha256"] = "0" * 64
        store.save(record)
    else:
        monkeypatch.setattr(
            decide,
            "derive_decision_context_pin",
            lambda *_a, **_k: (_ for _ in ()).throw(ValueError("rebuild cut")),
        )
    durable_before = store.load(project.project.id)
    original_save = store.save
    original_fsync_directory = store._fsync_directory

    def fail_quarantine_save(value):
        if value.get("status") != "needs_attention":
            original_save(value)
            return
        if failure_cut == "before_replace":
            raise OSError("cut before os.replace")
        store._fsync_directory = lambda: (_ for _ in ()).throw(  # type: ignore[method-assign]
            OSError("cut after os.replace during directory fsync")
        )
        try:
            original_save(value)
        finally:
            store._fsync_directory = original_fsync_directory  # type: ignore[method-assign]

    store.save = fail_quarantine_save  # type: ignore[method-assign]
    monkeypatch.setattr(
        decide,
        "get_driver",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("quarantine must stop before worker setup")
        ),
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "needs_attention"
    durable_after = store.load(project.project.id)
    if failure_cut == "before_replace":
        assert durable_after == durable_before
        assert durable_after["status"] == "running"
    else:
        assert durable_after["status"] == "needs_attention"
        assert durable_after["reason"] == (
            "decision_context_pin_mismatch"
            if quarantine_reason == "pin_mismatch"
            else "context_rebuild_failed:ValueError"
        )
    assert client.released_decisions == []
    assert client.applied_plans == []
    assert containers.writes == []


@pytest.mark.parametrize(
    ("admission", "expected_outcome", "expected_reason"),
    [
        ("rejected", "needs_attention", "decision_recovery_authority_lost"),
        ("uncertain", "heartbeat_pending", "admission_heartbeat_unresolved:409"),
        ("malformed", "needs_attention", "admission_heartbeat_malformed"),
        ("fence_changed", "needs_attention", "admission_heartbeat_fence_changed"),
    ],
)
def test_decide_admission_heartbeat_failure_starts_no_worker(
    monkeypatch, tmp_path, admission, expected_outcome, expected_reason,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)

    def heartbeat(*_args, **_kwargs):
        if admission in {"rejected", "uncertain"}:
            return ApiResult(409, {"detail": "Decision identity is not current"}, uncertain=admission == "uncertain")
        if admission == "malformed":
            return ApiResult(200, {}, headers={})
        headers = {
            **identity.request_headers(),
            "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(identity.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(identity.planning_revision),
            "X-Rabbit-Event-Seq": str(identity.event_seq),
            "X-Rabbit-Snapshot-SHA256": identity.snapshot_sha256,
        }
        headers["X-Rabbit-Generation"] = str(identity.generation + 1)
        return ApiResult(200, {}, headers=headers)

    client.heartbeat_decision = heartbeat  # type: ignore[method-assign]
    monkeypatch.setattr(
        decide,
        "get_driver",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("failed admission must stop before driver lookup")
        ),
    )
    monkeypatch.setattr(
        decide.HeartbeatLease,
        "for_decision",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("failed admission must not start heartbeat thread")
        ),
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == expected_outcome
    saved = store.load(project.project.id)
    assert saved["status"] == ("running" if expected_outcome == "heartbeat_pending" else "needs_attention")
    assert saved["reason"] == expected_reason
    if admission in {"rejected", "uncertain"}:
        assert saved["authority_attempts"] == 1
    assert client.released_decisions == []
    assert containers.writes == []


@pytest.mark.parametrize(
    (
        "expiry_cut", "prior_attempts", "expected_reason",
        "expected_durable_expiry", "expected_status", "expected_attempts",
        "expected_outcome",
    ),
    [
        (
            "receipt_already_expired", 0, "admission_heartbeat_expired",
            "2099-01-01T00:00:00Z", "running", 1, "heartbeat_pending",
        ),
        (
            "during_lease_save", 2, "decision_recovery_attempts_exhausted",
            "2030-01-01T00:00:00Z", "needs_attention", 3, "needs_attention",
        ),
    ],
)
def test_decide_delayed_admission_expiry_starts_no_worker_or_apply(
    monkeypatch,
    tmp_path,
    expiry_cut,
    prior_attempts,
    expected_reason,
    expected_durable_expiry,
    expected_status,
    expected_attempts,
    expected_outcome,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    if prior_attempts:
        record["authority_attempts"] = prior_attempts
        store.save(record)
    refreshed = replace(identity, lease_expires_at="2030-01-01T00:00:00Z")
    client.heartbeat_decision = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        200, {}, headers={
            **refreshed.request_headers(),
            "X-Rabbit-Lease-Expires-At": refreshed.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(refreshed.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(refreshed.planning_revision),
            "X-Rabbit-Event-Seq": str(refreshed.event_seq),
            "X-Rabbit-Snapshot-SHA256": refreshed.snapshot_sha256,
        },
    )
    now_values = iter(
        [datetime(2031, 1, 1, tzinfo=timezone.utc)]
        if expiry_cut == "receipt_already_expired"
        else [
            datetime(2029, 1, 1, tzinfo=timezone.utc),
            datetime(2031, 1, 1, tzinfo=timezone.utc),
        ]
    )
    monkeypatch.setattr(decide, "_utc_now", lambda: next(now_values))
    monkeypatch.setattr(
        decide,
        "get_driver",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("expired admission must stop before driver lookup")
        ),
    )
    monkeypatch.setattr(
        decide.HeartbeatLease,
        "for_decision",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("expired admission must not start heartbeat thread")
        ),
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == expected_outcome
    saved = store.load(project.project.id)
    assert saved["status"] == expected_status
    assert saved["reason"] == expected_reason
    assert saved["lease_expires_at"] == expected_durable_expiry
    assert saved["authority_attempts"] == expected_attempts
    assert client.applied_plans == []
    assert client.released_decisions == []
    assert containers.writes == []


def test_decide_admission_attempts_survive_lease_save_and_worker_setup(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record["authority_attempts"] = 2
    store.save(record)
    refreshed = replace(identity, lease_expires_at="2098-01-01T00:00:00Z")
    client.heartbeat_decision = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        200,
        {},
        headers={
            **refreshed.request_headers(),
            "X-Rabbit-Lease-Expires-At": refreshed.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(refreshed.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(refreshed.planning_revision),
            "X-Rabbit-Event-Seq": str(refreshed.event_seq),
            "X-Rabbit-Snapshot-SHA256": refreshed.snapshot_sha256,
        },
    )

    def run_after_setup(*_args, **_kwargs):
        saved = store.load(project.project.id)
        assert saved["lease_expires_at"] == refreshed.lease_expires_at
        assert saved["authority_attempts"] == 2
        return ProcessResult(0, "{broken", "")

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(decide, "run_worker_process", run_after_setup)

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "failed"
    saved = store.load(project.project.id)
    assert saved["authority_attempts"] == 2
    assert client.released_decisions


def test_decide_final_admission_renews_before_start_and_commit_clears_attempts(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record["authority_attempts"] = 2
    store.save(record)
    renewals = iter([
        replace(identity, lease_expires_at="2097-01-01T00:00:00Z"),
        replace(identity, lease_expires_at="2098-01-01T00:00:00Z"),
    ])
    heartbeat_calls = 0

    def heartbeat(*_args, **_kwargs):
        nonlocal heartbeat_calls
        heartbeat_calls += 1
        renewed = next(renewals)
        return ApiResult(200, {}, headers={
            **renewed.request_headers(),
            "X-Rabbit-Lease-Expires-At": renewed.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(renewed.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(renewed.planning_revision),
            "X-Rabbit-Event-Seq": str(renewed.event_seq),
            "X-Rabbit-Snapshot-SHA256": renewed.snapshot_sha256,
            "X-Rabbit-Receipt-Replayed": "false",
        })

    client.heartbeat_decision = heartbeat  # type: ignore[method-assign]
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(503)  # type: ignore[method-assign]

    class Process:
        started = False

        def start(self, admission=None) -> None:
            if admission is not None and not admission():
                raise ProcessStartRejected("rejected")
            self.started = True
            saved = store.load(project.project.id)
            assert saved["lease_expires_at"] == "2098-01-01T00:00:00Z"
            assert saved["authority_attempts"] == 2

        def communicate(self, timeout):
            assert self.started
            return ProcessResult(
                0,
                '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}',
                "",
            )

        def kill(self) -> None:
            return None

        def cancel(self, _reason: str) -> None:
            return None

    process = Process()

    class Containers(FakeContainerManager):
        def build_exec_process(self, *_args, **_kwargs):
            return process

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )

    assert decide.run_decide_task(
        config, client, Containers(), project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "commit_pending"
    saved = store.load(project.project.id)
    assert heartbeat_calls == 2
    assert process.started
    assert saved["status"] == "commit_pending"
    assert "authority_attempts" not in saved


@pytest.mark.parametrize("backend", ["linux-store", "windows-job", "windows-job-without-proof"])
def test_decision_with_unconfirmed_prior_attempt_never_launches(monkeypatch, tmp_path, backend) -> None:
    config = make_config()
    config.runtime.execution = "local"
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    if backend == "linux-store":
        containers.linux_supervisor_store = LinuxSupervisorStore(tmp_path / "linux")
        begin_cleanup_observation(record)
    else:
        monkeypatch.setattr(decide, "sys", SimpleNamespace(platform="win32"), raising=False)
        has_proof = backend == "windows-job"
        record.update(
            cleanup_observation={
                "process_count": 1,
                "confirmed_count": 1,
                "confirmed_empty": has_proof,
                "pipes_drained": True,
                "supervisor_id": WINDOWS_JOB_CLEANUP_SUPERVISOR if has_proof else None,
            },
            cleanup_delivery_blocked=has_proof,
        )
    store.save(record)
    monkeypatch.setattr(decide, "run_worker_process", lambda *_a, **_kw: pytest.fail("prior attempt is still unconfirmed"))

    outcome = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    )
    assert outcome == "needs_attention"
    saved = store.load(project.project.id)
    assert saved["cleanup_observation"] == record["cleanup_observation"]
    assert saved["reason"] == "prior_decision_cleanup_unconfirmed"


def test_decision_with_unverifiable_legacy_cleanup_can_launch(monkeypatch, tmp_path, caplog) -> None:
    monkeypatch.setattr(decide, "sys", SimpleNamespace(platform="darwin"), raising=False)
    config = make_config()
    config.runtime.execution = "local"
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(cleanup_observation={
        "process_count": 1,
        "confirmed_count": 1,
        "confirmed_empty": False,
        "pipes_drained": True,
        "supervisor_id": None,
    })
    store.save(record)
    monkeypatch.setattr(
        decide, "run_worker_process", lambda *_a, **_kw: ProcessResult(
            0, '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}', "",
        ),
    )

    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "success"
    assert client.applied_plans
    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    assert saved["cleanup_observation"]["process_count"] == 2
    assert saved["cleanup_payload"] is None
    assert caplog.text.count("Decision cleanup cannot be verified on this platform") == 1


def test_decision_cleanup_sender_rejects_restored_legacy_linux_ledger(tmp_path) -> None:
    config = make_config()
    project = make_project()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    legacy = {
        "process_count": 1, "confirmed_count": 1, "confirmed_empty": True,
        "pipes_drained": True, "supervisor_id": WINDOWS_JOB_CLEANUP_SUPERVISOR,
    }
    record.update(status="done", cleanup_observation=legacy, cleanup_payload=cleanup_payload(legacy))
    store.save(record)

    class Client(FakeClient):
        def get_decision_state(self, project_id, identity):
            return ApiResult(200, DecisionState(
                project_id=project_id, execution_id=identity.execution_id,
                owner_actor="service:dispatcher", project_epoch=identity.project_epoch,
                generation=identity.generation, status="cancelled", current=False, project_status="active",
            ))

    client = Client(project)
    decide.run_decision_receipt_recovery(
        client, store, record, linux_store=LinuxSupervisorStore(tmp_path / "linux"),
    )

    assert client.runtime_events == []
    assert store.load(project.project.id)["cleanup_confirmed"] is False


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux recovery")
def test_native_decision_v1_cleanup_recovery_is_durably_quarantined(tmp_path) -> None:
    config = make_config()
    config.runtime.execution = "local"
    project = make_project()
    client = FakeClient(project)
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "work")))
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    legacy = {
        "process_count": 1,
        "confirmed_count": 0,
        "confirmed_empty": False,
        "pipes_drained": True,
        "supervisor_id": None,
    }
    record.update(cleanup_observation=legacy, cleanup_payload=None)
    store.save(record)

    for _ in range(2):
        assert decide.run_decide_task(
            config, client, backend, project.project.id, config.workers[0], identity,
            record["release_key"], record["commit_key"], TaskCancellation(), store,
        ) == "needs_attention"
    saved = DecisionRecoveryStore(store.root).load(project.project.id)
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == "legacy_cleanup_observation_unresolved"
    assert saved["cleanup_observation"] == legacy
    assert saved["cleanup_delivery_blocked"] is True
    assert not client.applied_plans
    assert not client.released_decisions
    assert not client.runtime_events
    supervision = backend.private_root / "linux-supervision"
    assert not supervision.exists() or not list(supervision.iterdir())


def test_live_decision_renewed_lease_publishes_linux_cleanup_before_return(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    linux = LinuxSupervisorStore(tmp_path / "linux")
    calls = []

    class Client(FakeClient):
        def get_decision_state(self, project_id, used_identity):
            calls.append(("state", used_identity))
            return ApiResult(200, DecisionState(
                project_id=project_id,
                execution_id=used_identity.execution_id,
                owner_actor="service:dispatcher",
                project_epoch=used_identity.project_epoch,
                generation=used_identity.generation,
                status="succeeded",
                reason=None,
                lease_expires_at=used_identity.lease_expires_at,
                current=False,
                project_status="active",
            ))

        def record_runtime_event(
            self, project_id, used_identity, runtime_seq, type, payload,
            idempotency_key, *, single_attempt=False,
        ):
            calls.append(("post", used_identity, runtime_seq, type, idempotency_key, single_attempt))
            return ApiResult(200)

    client = Client(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    setup = replace(identity, lease_expires_at="2097-01-01T00:00:00Z")
    final = replace(identity, lease_expires_at="2098-01-01T00:00:00Z")
    renewals = iter([setup, final])

    def heartbeat(*_args, **_kwargs):
        renewed = next(renewals)
        return ApiResult(200, {}, headers={
            **renewed.request_headers(),
            "X-Rabbit-Lease-Expires-At": renewed.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(renewed.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(renewed.planning_revision),
            "X-Rabbit-Event-Seq": str(renewed.event_seq),
            "X-Rabbit-Snapshot-SHA256": renewed.snapshot_sha256,
            "X-Rabbit-Receipt-Replayed": "false",
        })

    client.heartbeat_decision = heartbeat  # type: ignore[method-assign]

    def run_model(*_args, cleanup_attempt, pre_start_admission, **_kwargs):
        assert pre_start_admission()
        spec = linux.spec(cleanup_attempt.attempt_id, cleanup_attempt.owner_digest, 1)
        evidence = {
            "version": 1,
            "attempt_id": cleanup_attempt.attempt_id,
            "owner_digest": cleanup_attempt.owner_digest,
            "supervisor_id": "linux-subreaper-v1",
            "state": "complete",
            "boot_id": "11111111-1111-4111-8111-111111111111",
            "helper_pid": 10,
            "helper_start_ticks": 20,
            "target_started": True,
            "target_pid": 11,
            "target_start_ticks": 21,
            "target_returncode": 0,
            "shutdown_reason": "normal_exit",
            "root_reaped": True,
            "adopted_reaped": 0,
            "processes_remaining": 0,
            "completed_at_unix_ns": 1,
            "failure": None,
        }
        encoded = json.dumps(evidence, sort_keys=True, separators=(",", ":")).encode()
        digest = hashlib.sha256(encoded).hexdigest()
        spec.record_path.write_bytes(encoded)
        Path(str(spec.record_path) + ".durable").write_text(digest, encoding="ascii")
        return ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}',
            "",
            reaped=True,
            processes_remaining=0,
            pipes_drained=True,
            cleanup_supervisor_id="linux-subreaper-v1",
            cleanup_evidence_sha256=digest,
        )

    class Containers(FakeContainerManager):
        linux_supervisor_store = linux

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(decide, "run_worker_process", run_model)

    assert decide.run_decide_task(
        config, client, Containers(), project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "success"
    assert calls == []

    # Live completion persists proof only.  The first complete scheduler scan
    # imports and freezes the exact request without authorizing publication; a
    # later complete scan supplies the sole ephemeral Linux send grant.
    step_store = StepRecoveryStore(tmp_path / "steps")
    delivery = CleanupDeliveryStore(tmp_path / "delivery")
    imported = reconcile_current_linux_cleanup(
        step_store=step_store,
        decision_store=store,
        linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    saved = store.load(project.project.id)
    assert saved["execution_id"] not in imported.canonical_authorized
    assert calls == []

    authorized = reconcile_current_linux_cleanup(
        step_store=step_store,
        decision_store=store,
        linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert decide.run_decision_receipt_recovery(
        client,
        store,
        saved,
        linux_store=linux,
        cleanup_grant=authorized.canonical_authorized[saved["execution_id"]],
    ) == "continue"
    assert calls == [
        ("state", final),
        ("post", final, 1, "cleanup_confirmed", store.load(project.project.id)["cleanup_event_key"], True),
    ]
    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    assert saved["cleanup_confirmed"] is True


@pytest.mark.parametrize(
    ("veto", "expected_outcome", "expected_release_outcome", "failure_accounted"),
    [
        ("cancellation", "cancelled", "cancelled", False),
        ("lease_failure", "failed", "heartbeat_failed", True),
    ],
)
def test_decide_post_renewal_veto_during_final_lease_save_never_starts_process(
    monkeypatch, tmp_path, veto, expected_outcome, expected_release_outcome,
    failure_accounted,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    lease = FakeLease()
    cancellation = TaskCancellation()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    setup_identity = replace(identity, lease_expires_at="2097-01-01T00:00:00Z")
    final_identity = replace(identity, lease_expires_at="2098-01-01T00:00:00Z")
    renewals = iter([setup_identity, final_identity])
    heartbeat_calls = 0

    def heartbeat(*_args, **_kwargs):
        nonlocal heartbeat_calls
        heartbeat_calls += 1
        renewed = next(renewals)
        return ApiResult(200, {}, headers={
            **renewed.request_headers(),
            "X-Rabbit-Lease-Expires-At": renewed.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(renewed.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(renewed.planning_revision),
            "X-Rabbit-Event-Seq": str(renewed.event_seq),
            "X-Rabbit-Snapshot-SHA256": renewed.snapshot_sha256,
            "X-Rabbit-Receipt-Replayed": "false",
        })

    client.heartbeat_decision = heartbeat  # type: ignore[method-assign]
    original_save = store.save
    final_lease_save_completed = False

    def save_then_veto(value):
        nonlocal final_lease_save_completed
        original_save(value)
        if (
            not final_lease_save_completed
            and heartbeat_calls == 2
            and value.get("status") == "running"
            and value.get("lease_expires_at") == final_identity.lease_expires_at
        ):
            final_lease_save_completed = True
            assert store.load(project.project.id)["lease_expires_at"] == (
                final_identity.lease_expires_at
            )
            if veto == "cancellation":
                cancellation.cancel("cancelled during final lease save")
            else:
                lease.failure = ApiResult(409, text="heartbeat failed during final lease save")

    store.save = save_then_veto  # type: ignore[method-assign]

    class Process:
        started = False

        def start(self, admission=None) -> None:
            if admission is not None and not admission():
                raise ProcessStartRejected("rejected")
            self.started = True

        def cancel(self, _reason: str) -> None:
            return None

        def kill(self) -> None:
            return None

    process = Process()

    class Containers(FakeContainerManager):
        process_built = False

        def build_exec_process(self, *_args, **_kwargs):
            self.process_built = True
            return process

    containers = Containers()
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: lease,
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], cancellation, store,
    ) == expected_outcome
    saved = store.load(project.project.id)
    assert heartbeat_calls == 2
    assert final_lease_save_completed
    assert containers.process_built
    assert not process.started
    assert client.released_decisions == [(
        project.project.id,
        config.workers[0].name,
        final_identity,
        record["release_key"],
    )]
    assert saved["status"] == "done"
    assert saved["release_outcome"] == expected_release_outcome
    assert saved["failure_accounted"] is failure_accounted
    assert saved["reason"] == "release_confirmed"


@pytest.mark.parametrize("failure_cut", ["before_replace", "after_replace"])
def test_decide_first_commit_checkpoint_failure_retains_admission_attempts(
    monkeypatch, tmp_path, failure_cut,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record["authority_attempts"] = 2
    store.save(record)
    original_save = store.save
    original_fsync_directory = store._fsync_directory
    failed = False
    first_checkpoint_had_attempts = False

    def fail_commit_checkpoint(value):
        nonlocal failed, first_checkpoint_had_attempts
        if value.get("status") == "commit_pending" and not failed:
            failed = True
            first_checkpoint_had_attempts = value.get("authority_attempts") == 2
            if failure_cut == "before_replace":
                raise OSError("commit checkpoint failed before replace")
            store._fsync_directory = lambda: (_ for _ in ()).throw(  # type: ignore[method-assign]
                OSError("commit checkpoint failed after replace")
            )
            try:
                original_save(value)
            finally:
                store._fsync_directory = original_fsync_directory  # type: ignore[method-assign]
            return
        original_save(value)

    store.save = fail_commit_checkpoint  # type: ignore[method-assign]
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(
        decide, "run_worker_process",
        lambda *_a, **_k: ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}',
            "",
        ),
    )

    assert decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "needs_attention"
    saved = store.load(project.project.id)
    assert first_checkpoint_had_attempts
    assert saved["status"] == "needs_attention"
    assert saved["authority_attempts"] == 2
    assert saved["commit_key"] == record["commit_key"]
    assert saved["plan_delta"]["basis"] == identity.basis()
    assert saved["plan_delta"]["steps"] == [{
        "client_key": "step-000",
        "from": ["f001"],
        "description": "next",
        "goal_id": None,
        "priority": 0,
    }]
    assert client.applied_plans == []
    assert client.released_decisions == []


def test_decide_authority_attempt_cleanup_failure_preserves_receipt_recovery(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record["authority_attempts"] = 2
    store.save(record)
    original_save = store.save
    cleanup_failed = False
    commit_checkpoint_saves = 0
    first_checkpoint = None
    model_runs = 0
    apply_calls = []

    def fail_attempt_cleanup(value):
        nonlocal cleanup_failed, commit_checkpoint_saves, first_checkpoint
        if value.get("status") == "commit_pending" and value.get("commit_attempts") == 0:
            commit_checkpoint_saves += 1
            if commit_checkpoint_saves == 1:
                first_checkpoint = json.loads(json.dumps(value))
            elif commit_checkpoint_saves == 2 and "authority_attempts" not in value:
                cleanup_failed = True
                raise OSError("attempt cleanup failed before replace")
        original_save(value)

    def run_model(*_args, **_kwargs):
        nonlocal model_runs
        model_runs += 1
        return ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}',
            "",
        )

    def apply_plan(project_id, apply_identity, delta, idempotency_key):
        apply_calls.append((project_id, apply_identity, delta, idempotency_key))
        return ApiResult(503 if len(apply_calls) == 1 else 200)

    store.save = fail_attempt_cleanup  # type: ignore[method-assign]
    client.apply_plan = apply_plan  # type: ignore[method-assign]
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(decide, "run_worker_process", run_model)

    assert decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "commit_pending"
    pending = store.load(project.project.id)
    expected_delta = pending["plan_delta"]
    assert cleanup_failed
    assert first_checkpoint is not None
    assert first_checkpoint["authority_attempts"] == 2
    assert first_checkpoint["plan_delta"] == expected_delta
    assert first_checkpoint["commit_key"] == record["commit_key"]
    assert pending["authority_attempts"] == 2
    assert pending["commit_key"] == record["commit_key"]

    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("receipt recovery must not rerun the model")
        ),
    )
    assert decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "success"

    assert model_runs == 1
    assert len(apply_calls) == 2
    assert [call[3] for call in apply_calls] == [record["commit_key"]] * 2
    assert [
        call[2].model_dump(mode="json", by_alias=True) for call in apply_calls
    ] == [expected_delta, expected_delta]


def test_decide_final_admission_failure_builds_but_never_starts_process(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    heartbeat_calls = 0

    def heartbeat(*_args, **_kwargs):
        nonlocal heartbeat_calls
        heartbeat_calls += 1
        if heartbeat_calls == 2:
            return ApiResult(409, {"detail": "Decision identity is not current"})
        return FakeClient.heartbeat_decision(client, *_args, **_kwargs)

    client.heartbeat_decision = heartbeat  # type: ignore[method-assign]

    class Process:
        started = False

        def start(self, admission=None) -> None:
            if admission is not None and not admission():
                raise ProcessStartRejected("rejected")
            self.started = True

    process = Process()

    class Containers(FakeContainerManager):
        process_built = False

        def build_exec_process(self, *_args, **_kwargs):
            self.process_built = True
            return process

    containers = Containers()
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "needs_attention"
    saved = store.load(project.project.id)
    assert heartbeat_calls == 2
    assert containers.process_built
    assert not process.started
    assert saved["authority_attempts"] == 1
    assert saved["reason"] == "decision_recovery_authority_lost"
    assert saved.get("cleanup_observation") is None
    assert saved.get("cleanup_payload") is None


def test_decide_lookup_latched_lease_failure_never_starts_process(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    driver = FakeDriver()
    lease = FakeLease()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    heartbeat_calls = 0

    def heartbeat(*args, **kwargs):
        nonlocal heartbeat_calls
        heartbeat_calls += 1
        return FakeClient.heartbeat_decision(client, *args, **kwargs)

    client.heartbeat_decision = heartbeat  # type: ignore[method-assign]

    class Process:
        started = False

        def start(self, admission=None) -> None:
            if admission is not None and not admission():
                raise ProcessStartRejected("rejected")
            self.started = True

    process = Process()

    class Containers(FakeContainerManager):
        process_built = False

        def build_exec_process(self, *_args, **_kwargs):
            self.process_built = True
            lease.failure = ApiResult(409, text="heartbeat failed during lookup")
            return process

    containers = Containers()
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: lease,
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "failed"
    saved = store.load(project.project.id)
    assert heartbeat_calls == 1
    assert containers.process_built
    assert not process.started
    assert len(client.released_decisions) == 1
    assert client.released_decisions[0][3] == record["release_key"]
    assert saved["status"] == "done"
    assert saved["release_outcome"] == "heartbeat_failed"
    assert saved["reason"] == "release_confirmed"


@pytest.mark.parametrize("backend_kind", ["local", "container"])
def test_decide_staging_expiry_persists_recovery_and_launches_nothing(
    monkeypatch, tmp_path, backend_kind,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    expired = False

    class ExpiringContainers(FakeContainerManager):
        def write_text_file(self, container_name: str, path: str, content: str) -> None:
            nonlocal expired
            super().write_text_file(container_name, path, content)
            expired = True

    if backend_kind == "local":
        config.runtime.execution = "local"
        config.container = None
        config.local = LocalConfig(workspace_root=str(tmp_path / "workspace"))
        backend = LocalBackend(config.local)
    else:
        backend = ExpiringContainers()
    driver = FakeDriver()
    lease = FakeLease()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    refreshed = replace(identity, lease_expires_at="2030-01-01T00:00:00Z")
    client.heartbeat_decision = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        200,
        {},
        headers={
            **refreshed.request_headers(),
            "X-Rabbit-Lease-Expires-At": refreshed.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(refreshed.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(refreshed.planning_revision),
            "X-Rabbit-Event-Seq": str(refreshed.event_seq),
            "X-Rabbit-Snapshot-SHA256": refreshed.snapshot_sha256,
        },
    )
    monkeypatch.setattr(
        decide,
        "_utc_now",
        lambda: datetime(2031 if expired else 2029, 1, 1, tzinfo=timezone.utc),
    )
    original_write_private_file = common._write_private_file

    def expire_during_package(path, content):
        nonlocal expired
        original_write_private_file(path, content)
        expired = True

    monkeypatch.setattr(common, "_write_private_file", expire_during_package)
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: lease,
    )
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("expired setup must not launch worker")
        ),
    )

    assert decide.run_decide_task(
        config, client, backend, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "heartbeat_pending"
    saved = store.load(project.project.id)
    assert saved["status"] == "running"
    assert saved["reason"] == "admission_lease_expired_during_setup"
    assert saved["authority_attempts"] == 1
    assert driver.execute_prompts == []
    if isinstance(backend, ExpiringContainers):
        assert len(backend.writes) == 3
    assert client.applied_plans == []
    assert client.released_decisions == []
    assert lease.started and lease.stopped


@pytest.mark.parametrize(
    ("expiry_stage", "forbidden_next"),
    [
        ("ensure_running", "health"),
        ("health", "template"),
        ("template", "package"),
        ("package", "stage_files"),
        ("stage_files", "session"),
        ("session", "command"),
        ("command", "launch"),
    ],
)
def test_decide_checks_expiry_after_each_blocking_setup_boundary(
    monkeypatch, tmp_path, expiry_stage, forbidden_next,
) -> None:
    config = make_config()
    config.runtime.worker_healthcheck = "startup_and_task"
    project = make_project()
    client = FakeClient(project)
    expired = False
    events: list[str] = []

    def mark(stage: str) -> None:
        nonlocal expired
        events.append(stage)
        if stage == expiry_stage:
            expired = True

    class Containers(FakeContainerManager):
        def ensure_running(self, project_id: str) -> str:
            result = super().ensure_running(project_id)
            mark("ensure_running")
            return result

        def write_text_file(self, container_name: str, path: str, content: str) -> None:
            super().write_text_file(container_name, path, content)
            mark("stage_files")

    class Driver(FakeDriver):
        def check_health(self, worker, *, timeout):
            result = super().check_health(worker, timeout=timeout)
            mark("health")
            return result

        def prepare_session(self):
            result = super().prepare_session()
            mark("session")
            return result

        def build_decide(self, worker, prompt, session):
            result = super().build_decide(worker, prompt, session)
            mark("command")
            return result

    containers = Containers()
    driver = Driver()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    refreshed = replace(identity, lease_expires_at="2030-01-01T00:00:00Z")
    client.heartbeat_decision = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        200, {}, headers={
            **refreshed.request_headers(),
            "X-Rabbit-Lease-Expires-At": refreshed.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(refreshed.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(refreshed.planning_revision),
            "X-Rabbit-Event-Seq": str(refreshed.event_seq),
            "X-Rabbit-Snapshot-SHA256": refreshed.snapshot_sha256,
        },
    )
    monkeypatch.setattr(
        decide, "_utc_now",
        lambda: datetime(2031 if expired else 2029, 1, 1, tzinfo=timezone.utc),
    )
    original_load_prompt = decide.load_prompt

    def load_template(*args, **kwargs):
        value = original_load_prompt(*args, **kwargs)
        mark("template")
        return value

    monkeypatch.setattr(decide, "load_prompt", load_template)
    original_model_package = DecisionContextPin.model_package

    def model_package(pin):
        value = original_model_package(pin)
        mark("package")
        return value

    monkeypatch.setattr(DecisionContextPin, "model_package", model_package)
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(
        decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease(),
    )
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_a, **_k: mark("launch") or (_ for _ in ()).throw(
            AssertionError("expired setup must not launch")
        ),
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "heartbeat_pending"
    assert expiry_stage in events
    assert forbidden_next not in events
    assert store.load(project.project.id)["reason"] == "admission_lease_expired_during_setup"


def test_decide_pin_mismatch_starts_no_worker(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record["context_sha256"] = "0" * 64
    store.save(record)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide,
        "get_driver",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("mismatched pin must stop before driver lookup")
        ),
    )

    assert decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0], identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "needs_attention"
    saved = store.load(project.project.id)
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == "decision_context_pin_mismatch"
    assert saved["snapshot_json"] == record["snapshot_json"]
    assert saved["context_sha256"] == "0" * 64
    assert containers.writes == []


def test_conclude_fallback_rejects_active_project_with_new_epoch() -> None:
    project = make_project()
    project.project.project_epoch = 2
    client = FakeClient(project)

    assert common.project_allows_conclude_fallback(
        client,
        project.project.id,
        worker_name="test-worker",
        step_id="s001",
        expected_project_epoch=0,
    ) is False


@pytest.mark.parametrize("projection_status", [409, 413])
def test_execute_early_plain_text_exit_uses_conclude_fallback(
    monkeypatch, projection_status,
) -> None:
    config = make_config()
    step = make_step()
    project = _add_evidence(make_project(steps=[step]))
    project.steps[0].description = "refreshed step guidance"
    project.hints = [
        Hint(
            id="h001",
            content="refreshed operator guidance",
            creator="operator",
            created_at="2026-01-01T00:00:00Z",
        )
    ]
    client = FakeClient(project)
    evidence_free_reads: list[str] = []

    def ordinary_read_fails(_project_id: str):
        raise ProtocolError("projection unavailable", projection_status)

    def evidence_free_read(project_id: str):
        evidence_free_reads.append(project_id)
        return project.model_copy(update={"evidence": None})

    client.get_project = ordinary_read_fails  # type: ignore[method-assign]
    client.get_project_without_evidence = evidence_free_read  # type: ignore[method-assign]
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    results: Iterator[ProcessResult] = iter([
        ProcessResult(0, "Need inspect files and keep working.", ""),
        ProcessResult(0, '{"accepted":true,"data":{"description":"confirmed fact"}}', ""),
    ])

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, containers, project, "facts:\n- id: f001\n", step, config.workers[0],
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    assert ("proj_001", "s001", "test-worker") == (client.concluded[0][0], client.concluded[0][1], client.concluded[0][2])
    assert len(containers.writes) == 2
    assert "/execute-" in containers.writes[0][1]
    assert "/execute_conclude-" in containers.writes[1][1]
    assert "evidence:" not in containers.writes[1][2]
    assert "rabbit:evidence-current-use:v1" not in containers.writes[1][2]
    assert "refreshed step guidance" in containers.writes[1][2]
    assert "refreshed operator guidance" in containers.writes[1][2]
    assert len(driver.execute_prompts) == 1
    assert len(driver.conclude_prompts) == 1
    assert "refreshed operator guidance" not in driver.conclude_prompts[0]
    assert evidence_free_reads == ["proj_001", "proj_001"]
    assert lease.started and lease.stopped


def test_execute_conclude_fallback_preserves_finding_and_test_metadata(monkeypatch) -> None:
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    test = {"key": "fixture-ready", "question": "Does the fixture contain READY rows?", "condition_fact_ids": ["f001"]}
    finding = {"title": "finding", "severity": "high", "description": "details"}
    results: Iterator[ProcessResult] = iter([
        ProcessResult(0, "plain text", ""),
        ProcessResult(0, json.dumps({"accepted": True, "data": {
            "description": "confirmed", "finding": finding, "test_result": "supported", "test": test,
        }}), ""),
    ])
    original = client.conclude_step
    submitted_tests = []

    def conclude_with_test(*args, test_result, test, **kwargs):
        submitted_tests.append((test_result, test, kwargs["finding"]))
        return original(*args, **kwargs)

    monkeypatch.setattr(client, "conclude_step", conclude_with_test)

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, containers, project, "graph", step, config.workers[0],
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    assert client.concluded == [("proj_001", "s001", "test-worker", "confirmed")]
    assert submitted_tests == [("supported", test, finding | {"kind": "finding", "data": {}})]


@pytest.mark.parametrize("mutation", ["nul", "null_env", "non_string_key"])
def test_execute_task_entry_invalid_sdk_worker_releases_accepted_claim(
    tmp_path, mutation: str,
) -> None:
    config = make_config()
    worker = config.workers[0]
    worker.type = "pi"
    worker.pi_execute_backend = "sdk"
    worker.task_types = ["execute"]
    worker.env = {
        "PI_PROVIDER": "anthropic",
        "PI_MODEL": "model",
        "PI_API_KEY": "secret",
    }
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    identity = make_execute_identity()
    store = StepRecoveryStore(tmp_path / "recovery")
    store.save({
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "running",
        "instance": [project.project.created_at, step.created_at],
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "submission_key": "submission-key",
        "release_key": "release-key",
        "commit_key": "commit-key",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "terminal-key",
        "cleanup_confirmed": False,
        "cleanup_event_key": "cleanup-key",
        "claim_attempts": 1,
        "summary_attempts": 0,
        "commit_attempts": 0,
        "created_at": 0,
        "retry_after": 0,
        "execution_id": identity.execution_id,
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
        "session": None,
        "graph_yaml": "graph",
    })
    if mutation == "nul":
        worker.env = {**worker.env, "PI_API_KEY": "secret\x00mutated"}
    elif mutation == "null_env":
        worker.env = None
    else:
        worker.env = {1: "invalid"}

    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "graph", step, worker,
        identity, "release-key", "commit-key", TaskCancellation(),
        recovery_store=store,
    )

    assert outcome == "needs_attention"
    assert client.released == [(project.project.id, step.id, worker.name)]
    saved = store.load(project.project.id, step.id)
    assert saved is not None
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == "worker_identity_changed"
    assert saved["release_outcome"]["status_code"] == 200


def test_execute_healthcheck_failure_releases_claim(monkeypatch) -> None:
    config = make_config()
    config.runtime.worker_healthcheck = "startup_and_task"
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()

    driver = FakeDriver()
    driver.health = HealthResult(ok=False, status=401, detail="unauthorized")
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))

    outcome = execute.run_execute_task(
        config, client, containers, project, "graph", step, config.workers[0],
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "unhealthy"
    assert client.released == [("proj_001", "s001", "test-worker")]
    assert containers.writes == []


@pytest.mark.parametrize("state", ["start-pending", "stop-pending", "start-resolves", "ordinary-timeout"])
def test_execute_docker_timeout_blocks_conclude_only_for_pending_stop(monkeypatch, tmp_path, state) -> None:
    config = make_config()
    worker = config.workers[0]
    worker.type = "pi"
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "steps")
    blocked = state in {"start-pending", "stop-pending"}
    monkeypatch.setattr(process_module, "EXEC_KILL_JOIN_TIMEOUT_SECONDS", 0.05 if blocked else 1)

    start_entered = threading.Event()
    start_allowed = threading.Event()
    stop_allowed = threading.Event()
    reader_allowed = threading.Event()
    killed = threading.Event()
    if state not in {"start-pending", "start-resolves"}:
        start_allowed.set()
    if state != "stop-pending":
        stop_allowed.set()
    if state != "ordinary-timeout":
        reader_allowed.set()

    def output():
        assert killed.wait(5) and reader_allowed.wait(5)
        yield b"", None

    def exec_start(*_args, **_kwargs):
        start_entered.set()
        assert start_allowed.wait(5)
        return output()

    def kill_pid(*_args, **_kwargs):
        assert stop_allowed.wait(5)
        killed.set()
        return SimpleNamespace(exit_code=0)

    api = SimpleNamespace(
        exec_create=lambda *_args, **_kwargs: {"Id": "execute"},
        exec_start=exec_start,
        exec_inspect=lambda _: (
            {"Running": False, "ExitCode": 137} if killed.is_set()
            else {"Running": True, "Pid": 42, "ExitCode": None}
        ),
    )
    container = SimpleNamespace(id="test", client=SimpleNamespace(api=api), exec_run=kill_pid)

    class Process(ManagedProcess):
        def _stop_started_exec(self) -> None:
            if state == "start-resolves":
                start_allowed.set()
            super()._stop_started_exec()

    process = Process(container, ["execute"], {})
    phases = []
    first = None

    def run_process(*_args, phase, **_kwargs):
        nonlocal first
        phases.append(phase)
        if phase == "execute":
            process.start()
            assert start_entered.wait(5)
            first = process.communicate(timeout=0)
            return first
        assert killed.is_set()
        return ProcessResult(0, '{"accepted":true,"data":{"description":"summary"}}', "")

    driver = FakeDriver()
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(FakeLease()))
    monkeypatch.setattr(execute, "_run_process", run_process)
    try:
        outcome = execute.run_execute_task(
            config, client, FakeContainerManager(), project, "graph", step, worker,
            make_execute_identity(), "release-key", "commit-key", TaskCancellation(), recovery_store=store,
        )
        saved = store.load(project.project.id, step.id)
        assert first is not None and first.timed_out and not first.cancelled
        assert first.docker_stop_pending is blocked
        assert first.pipes_drained is (state == "start-resolves")
        assert saved["session"] == "session-001"
        if blocked:
            assert outcome == saved["status"] == "needs_attention"
            assert saved["interruption_reason"] == "docker_stop_pending"
            assert phases == ["execute"] and not killed.is_set()
            assert saved["summary_attempts"] == 0 and not store.eligible(saved)
            assert driver.conclude_prompts == [] and client.concluded == []
            assert client.released == [(project.project.id, step.id, worker.name)]
        else:
            assert outcome == "success" and saved["status"] == "done"
            assert saved["interruption_reason"] == "execution_timeout"
            assert phases == ["execute", "execute_conclude"]
            assert client.concluded == [(project.project.id, step.id, worker.name, "summary")]
    finally:
        start_allowed.set()
        stop_allowed.set()
        reader_allowed.set()
        if start_entered.is_set():
            assert killed.wait(5)
            process.communicate(timeout=5)


@pytest.mark.parametrize("ordering", ["before-start", "in-start-rpc", "ordinary-timeout"])
def test_execute_stop_during_docker_phase_wait(monkeypatch, tmp_path, ordering: str) -> None:
    config = make_config()
    worker = config.workers[0]
    worker.type = "pi"
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    driver = FakeDriver()
    session_statuses: list[str] = []

    class Store(StepRecoveryStore):
        def save(self, value: dict) -> None:
            super().save(value)
            if value.get("session"):
                session_statuses.append(value["status"])

    store = Store(tmp_path / "steps")
    cancellation = TaskCancellation()
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(FakeLease()))
    cleanup_window = 0.5
    monkeypatch.setattr(process_module, "EXEC_KILL_JOIN_TIMEOUT_SECONDS", cleanup_window)
    if ordering == "ordinary-timeout":
        monkeypatch.setattr(common, "communicate_timeout", lambda _: 0.05)

    reader_at_gate = threading.Event()
    release_reader = threading.Event()
    phase_waiting = threading.Event()
    killed = threading.Event()
    starts: list[str] = []

    def output():
        assert killed.wait(5)
        yield b"", None

    def exec_start(exec_id, **_kwargs):
        starts.append(exec_id)
        if exec_id == "conclude":
            return [(b'{"accepted":true,"data":{"description":"summary"}}', None)]
        reader_at_gate.set()
        if ordering == "in-start-rpc":
            assert release_reader.wait(5)
        return output()

    def inspect(exec_id):
        if exec_id == "conclude" or killed.is_set():
            return {"Running": False, "ExitCode": 0 if exec_id == "conclude" else 137}
        return {"Running": True, "Pid": 42, "ExitCode": None}

    api = SimpleNamespace(
        exec_create=lambda _, argv, **_kwargs: {"Id": argv[0]},
        exec_start=exec_start, exec_inspect=Mock(side_effect=inspect),
    )

    def kill_pid(*_args, **_kwargs):
        killed.set()
        return SimpleNamespace(exit_code=0)

    kill = Mock(side_effect=kill_pid)
    container = SimpleNamespace(id="test", client=SimpleNamespace(api=api), exec_run=kill)
    results: list[ProcessResult] = []

    class FirstPhase(ManagedProcess):
        def _read_stream(self) -> None:
            if ordering == "before-start":
                reader_at_gate.set()
                assert release_reader.wait(5)
            super()._read_stream()

        def communicate(self, timeout: float | None) -> ProcessResult:
            assert reader_at_gate.wait(5)
            result = super().communicate(timeout)
            results.append(result)
            return result

    first = FirstPhase(container, ["execute"], {})
    wait = first._state_changed.wait

    def observed_wait(timeout=None):
        if not phase_waiting.is_set() and ordering != "ordinary-timeout":
            assert timeout > 5  # The real phase budget outlasts the blocked fake RPC.
        # The task owns the condition until wait() releases it. Stop cannot latch before then.
        phase_waiting.set()
        return wait(timeout)

    monkeypatch.setattr(first._state_changed, "wait", observed_wait)

    class Containers(FakeContainerManager):
        def build_exec_process(self, _name, env, argv, **_kwargs):
            return first if argv == ["execute"] else ManagedProcess(container, argv, env)

    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(
            execute.run_execute_task, config, client, Containers(), project, "graph", step,
            worker, make_execute_identity(), "release-key", "commit-key", cancellation,
            recovery_store=store,
        )
        try:
            assert phase_waiting.wait(5)
            if ordering != "ordinary-timeout":
                # One budget from Stop, not one per waiter (plus scheduling and journal I/O).
                limit = time.monotonic() + cleanup_window + 0.4
                assert cancellation.cancel("project stopped")
                outcome = task.result(timeout=max(0, limit - time.monotonic()))
                assert time.monotonic() < limit
            else:
                outcome = task.result(timeout=5)
            result, = results
            saved = store.load(project.project.id, step.id)
            assert saved is not None and saved["session"] == "session-001"
            if ordering == "ordinary-timeout":
                assert result.timed_out and not result.cancelled and not result.docker_stop_pending
                assert result.reaped and result.pipes_drained
                assert outcome == "success" and saved["status"] == "done"
                assert saved["interruption_reason"] == "execution_timeout"
                assert starts == ["execute", "conclude"]
            else:
                assert outcome == "cancelled" and result.cancel_reason == "project stopped"
                assert result.cancelled and result.docker_stop_pending is (ordering == "in-start-rpc")
                assert not result.reaped and not result.pipes_drained and result.processes_remaining is None
                assert saved["status"] == "needs_attention" and not store.eligible(saved)
                if ordering == "in-start-rpc":
                    assert session_statuses and "summary_pending" not in session_statuses
                assert driver.conclude_prompts == [] and client.concluded == []
                assert starts == (["execute"] if ordering == "in-start-rpc" else [])
                api.exec_inspect.assert_not_called()
                kill.assert_not_called()
        finally:
            release_reader.set()
            if first._reader is not None:
                first._reader.join(5)
                assert not first._reader.is_alive()
            if first._stopper is not None:
                first._stopper.join(5)
                assert not first._stopper.is_alive()

    if ordering == "before-start":
        assert starts == []  # Releasing the delayed reader must not launch the vetoed exec.
        kill.assert_not_called()
    else:
        assert starts.count("execute") == 1
        kill.assert_called_once_with(["kill", "-KILL", "42"], stdout=False, stderr=False)


@pytest.mark.parametrize("stop_pending", [False, True], ids=["settled-stop", "pending-stop"])
def test_execute_conclude_timeout_only_keeps_recovery_eligible_after_settled_stop(
    monkeypatch, tmp_path, stop_pending: bool,
) -> None:
    config = make_config()
    worker = config.workers[0]
    worker.type = "pi"
    step = make_step()
    project = make_project(steps=[step])
    pid, identity = project.project.id, make_execute_identity()
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "steps")
    phases, at_release = [], []
    now = 1000.0
    monkeypatch.setattr(time, "time", lambda: now)

    def run_process(*_args, phase, **_kwargs):
        phases.append(phase)
        pending = phase == "execute_conclude" and stop_pending
        return ProcessResult(
            137, "", "", timed_out=True, reaped=not pending, pipes_drained=not pending, docker_stop_pending=pending,
        )

    def release(*args):
        at_release.append((args, StepRecoveryStore(store.root).load(pid, step.id)))
        return ApiResult(503 if stop_pending else 200)

    monkeypatch.setattr(client, "release_step", release)
    monkeypatch.setattr(execute, "get_driver", lambda *_args: FakeDriver())
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(FakeLease()))
    monkeypatch.setattr(execute, "_run_process", run_process)
    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "graph", step, worker,
        identity, "release-key", "commit-key", TaskCancellation(), recovery_store=store,
    )

    assert phases == ["execute", "execute_conclude"] and client.concluded == []
    [(args, before_release)] = at_release
    assert args == (pid, step.id, worker.name, identity, "release-key")
    reopened = StepRecoveryStore(store.root)
    saved = reopened.load(pid, step.id)
    assert before_release["session"] == saved["session"] == "session-001"
    assert before_release["summary_attempts"] == 1
    assert saved["summary_attempts"] == (1 if stop_pending else 2)
    if not stop_pending:
        assert saved["retry_after"] > now and not reopened.ready(saved, identity)
    now = max(now, saved["retry_after"])
    if stop_pending:
        assert not reopened.ready(saved, identity)
        assert not reopened.ready(before_release, identity)
        assert before_release["status"] == saved["status"] == outcome == "needs_attention"
        assert saved["interruption_reason"] == "docker_stop_pending"
    else:
        assert reopened.ready(saved, identity)
        assert saved["status"] == outcome == "summary_pending"


def test_execute_checkpoints_pi_session_from_incomplete_capture_without_accepting_answer(monkeypatch, tmp_path) -> None:
    config = make_config()
    worker = config.workers[0]
    worker.type = "pi"
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "steps")
    capture = CliStreamCapture(response=True)
    capture.use_pi_jsonl()
    capture.append('{"type":"session","id":"observed-session"}\n')
    capture.append(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "stop", "content": [{
            "type": "text", "text": '{"accepted":true,"data":{"description":"untrusted answer"}}',
        }],
    }}) + "\n")
    stdout, overflow = capture.finish(complete=False)
    driver = PiDriver()
    monkeypatch.setattr(driver, "build_execute", lambda *_: DriverResult(["execute"]))

    def build_conclude(_worker, _prompt, session):
        assert session == store.load(project.project.id, step.id)["session"] == "observed-session"
        return ["conclude"]

    monkeypatch.setattr(driver, "build_conclude", build_conclude)
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(FakeLease()))
    results = iter([
        ProcessResult(0, stdout, "", stdout_overflow=overflow),
        ProcessResult(0, json.dumps({"type": "message_end", "message": {
            "role": "assistant", "content": [{"type": "text", "text": '{"accepted":false}'}],
        }}), ""),
    ])
    monkeypatch.setattr(execute, "_run_process", lambda *_a, **_k: next(results))

    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "graph", step, worker,
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(), recovery_store=store,
    )

    saved = store.load(project.project.id, step.id)
    assert outcome == "rejected" and saved["status"] == "needs_attention"
    assert saved["session"] == "observed-session"
    assert saved["interruption_reason"] == "incomplete_response"
    assert "payload" not in saved and client.concluded == []


def test_first_execute_timeout_retries_saved_summary_after_transient_start_heartbeat(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    worker = config.workers[0]
    worker.type = "pi"
    step = make_step()
    project = make_project(steps=[step])
    pid, identity = project.project.id, make_execute_identity()
    store = StepRecoveryStore(tmp_path / "steps")
    client = FakeClient(project)
    heartbeat = client.step_heartbeat
    heartbeats = []
    launches = []

    def fail_first_summary_heartbeat(*args):
        heartbeats.append(args)
        if len(heartbeats) == 3:
            assert store.load(pid, step.id)["status"] == "summary_pending"
            return ApiResult(503)
        return heartbeat(*args)

    class Process:
        def __init__(self, phase):
            self.phase = phase

        def start(self, admit):
            if not admit():
                raise ProcessStartRejected("heartbeat unavailable")
            launches.append(self.phase)

        def kill(self):
            pass

        def communicate(self, *, timeout):
            if self.phase == "execute":
                return ProcessResult(124, "", "", timed_out=True)
            return ProcessResult(0, '{"accepted":true,"data":{"description":"saved result"}}', "")

    class Containers(FakeContainerManager):
        def build_exec_process(self, _name, _env, argv, **_kwargs):
            return Process(argv[0])

    client.step_heartbeat = fail_first_summary_heartbeat
    monkeypatch.setattr(execute, "get_driver", lambda *_args: FakeDriver())
    args = (config, client, Containers(), project, "graph", step, worker, identity, "release-key", "commit-key")
    assert execute.run_execute_task(*args, TaskCancellation(), recovery_store=store) == "summary_pending"
    saved = store.load(pid, step.id)
    assert launches == ["execute"]
    assert client.released == []
    assert saved["session"] == "session-001" and saved["summary_attempts"] == 1
    assert saved["retry_after"] > time.time()
    monkeypatch.setattr(time, "time", lambda: saved["retry_after"])
    assert execute.run_execute_task(*args, TaskCancellation(), recovery_store=store) == "success"
    assert launches == ["execute", "conclude"]
    assert client.released == []


@pytest.mark.parametrize(("detail", "definitive"), [
    ("Decision heartbeat receipt is invalid", False),
    ("Decision identity is not current", True),
])
def test_running_heartbeat_backs_off_unresolved_conflict_without_killing_worker(detail, definitive) -> None:
    conflict = ApiResult(409, {"detail": detail})
    replies = iter((conflict, ApiResult(200)))
    lease = execute.HeartbeatLease(lambda: next(replies), "decision", "worker", interval=60)
    waits = iter((False, False, True))
    lease._stop = SimpleNamespace(wait=lambda _seconds: next(waits))
    killed = []
    lease.attach_process(SimpleNamespace(kill=lambda: killed.append(True)))

    lease._run()

    assert bool(killed) is definitive
    assert (lease.failure is not None) is definitive


def _execute_summary_recovery(tmp_path):
    config = make_config()
    worker = config.workers[0]
    worker.type = "pi"
    step = make_step()
    project = make_project(steps=[step])
    identity = make_execute_identity()
    store = StepRecoveryStore(tmp_path / "steps")
    record = {
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "summary_pending",
        "instance": [project.project.created_at, step.created_at],
        "worker": worker.name,
        "worker_identity": worker_identity(worker),
        "release_key": "release-key",
        "commit_key": "commit-key",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "terminal-key",
        "summary_attempts": 0,
        "execution_id": identity.execution_id,
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
        "session": "saved-session",
        "graph_yaml": "graph",
    }
    store.save(record)
    return config, project, identity, store, record


@pytest.mark.parametrize("complete", [True, False], ids=["clean-eof", "interrupted"])
def test_execute_saved_conclude_only_commits_complete_cli_response(monkeypatch, tmp_path, complete: bool) -> None:
    config, project, identity, store, record = _execute_summary_recovery(tmp_path)
    pid, step, worker = project.project.id, project.steps[0], config.workers[0]
    client = FakeClient(project)
    driver = FakeDriver()
    answer = '{"accepted":true,"data":{"description":"Saved report"}}'
    capture = CliStreamCapture(response=True)
    capture.append(answer)
    stdout, overflow = capture.finish(complete=complete)
    assert stdout == answer  # A parseable preview is not proof of EOF.
    process = Mock(return_value=ProcessResult(0, stdout, "", pipes_drained=complete, stdout_overflow=overflow))
    monkeypatch.setattr(execute, "get_driver", lambda *_args: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(FakeLease()))
    monkeypatch.setattr(execute, "_run_process", process)

    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "graph", step, worker,
        identity, record["release_key"], record["commit_key"], TaskCancellation(), recovery_store=store,
    )

    assert [call.kwargs["phase"] for call in process.call_args_list] == ["execute_conclude"]
    assert driver.execute_prompts == [] and len(driver.conclude_prompts) == 1
    saved = store.load(pid, step.id)
    assert saved["session"] == record["session"]
    assert saved["summary_attempts"] == (1 if complete else 2)
    if complete:
        assert outcome == "success" and saved["status"] == "done"
        assert client.concluded == [(pid, step.id, worker.name, "Saved report")] and client.released == []
    else:
        assert outcome == saved["status"] == "summary_pending" and "payload" not in saved
        assert client.concluded == [] and client.released == [(pid, step.id, worker.name)]


@pytest.mark.parametrize(
    "heartbeat",
    [ApiResult(0), ApiResult(503), ApiResult(409), ApiResult(409, uncertain=True), ApiResult(403, uncertain=True)],
    ids=["transport", "503", "unresolved-409", "uncertain-409", "uncertain-403"],
)
def test_execute_summary_admission_retry_persists_backoff_and_exhausts_attempts(
    monkeypatch, tmp_path, heartbeat,
) -> None:
    config, project, identity, store, record = _execute_summary_recovery(tmp_path)
    config.tasks.execute.recovery_attempts = 4
    pid, step = project.project.id, project.steps[0]
    worker = config.workers[0]
    client = FakeClient(project)
    calls = []
    monkeypatch.setattr(client, "step_heartbeat", lambda *args: calls.append(args) or heartbeat)
    containers = SimpleNamespace(
        ensure_running=lambda *_: pytest.fail("failed admission must not start a worker"),
    )
    now = 10.0
    monkeypatch.setattr(time, "time", lambda: now)

    for attempt in range(1, config.tasks.execute.recovery_attempts + 1):
        assert store.eligible(store.load(pid, step.id))
        outcome = execute.run_execute_task(
            config, client, containers, project, "graph", step, worker, identity,
            record["release_key"], record["commit_key"], TaskCancellation(), recovery_store=store,
        )
        store = StepRecoveryStore(store.root)
        saved = store.load(pid, step.id)
        assert calls == [(pid, step.id, worker.name, identity)] * attempt
        assert saved["summary_attempts"] == attempt
        if attempt < config.tasks.execute.recovery_attempts:
            assert saved["status"] == outcome == "summary_pending"
            assert saved["retry_after"] == now + 5 * 2 ** attempt
            assert not store.eligible(saved)
            assert client.released == []
            now = saved["retry_after"]
        else:
            assert outcome == "needs_attention"
            assert saved["status"] == "runtime_event_pending"
            assert saved["post_event_status"] == "needs_attention"
            assert saved["reason"] == "recovery_attempts_exhausted"
            assert saved["retry_after"] == 0

    assert client.released == [(pid, step.id, worker.name)]
    assert saved["release_outcome"] == {"status_code": 200, "uncertain": False}
    assert client.concluded == []


def test_execute_summary_dispatch_retry_increments_backoff_and_exhausts_attempts(
    monkeypatch, tmp_path,
) -> None:
    config, project, identity, store, record = _execute_summary_recovery(tmp_path)
    config.tasks.execute.recovery_attempts = 3
    pid, step = project.project.id, project.steps[0]
    worker = config.workers[0]
    client = FakeClient(project)
    monkeypatch.setattr(execute, "_run_execute_task_once", lambda *_args, **_kwargs: "failed")
    now = 10.0
    monkeypatch.setattr(time, "time", lambda: now)

    for attempt in range(1, config.tasks.execute.recovery_attempts + 1):
        outcome = execute.run_execute_task(
            config, client, FakeContainerManager(), project, "graph", step, worker, identity,
            record["release_key"], record["commit_key"], TaskCancellation(), recovery_store=store,
        )
        store = StepRecoveryStore(store.root)
        saved = store.load(pid, step.id)
        assert saved["summary_attempts"] == attempt
        if attempt < config.tasks.execute.recovery_attempts:
            assert saved["status"] == "summary_pending"
            assert outcome == "summary_pending"
            assert saved["retry_after"] == now + 5 * 2 ** attempt
            assert not store.eligible(saved)
            now = saved["retry_after"]
        else:
            assert outcome == "failed"
            assert saved["status"] == "needs_attention"
            assert saved["reason"] == "recovery_attempts_exhausted"
            assert saved["retry_after"] == 0
            assert saved["runtime_event"]["payload"]["reason"] == "recovery_attempts_exhausted"


@pytest.mark.parametrize(("heartbeat_status", "detail"), [
    (403, "Execute heartbeat requires authenticated host authority"),
    (409, "Execute identity is not current"),
])
def test_definitive_summary_admission_rejection_archives_stale_journal(
    tmp_path, heartbeat_status, detail,
) -> None:
    config, project, identity, store, record = _execute_summary_recovery(tmp_path)
    pid, step = project.project.id, project.steps[0]
    worker = config.workers[0]
    client = FakeClient(project)
    client.step_heartbeat = lambda *_args: ApiResult(heartbeat_status, {"detail": detail})
    containers = SimpleNamespace(ensure_running=lambda *_args: pytest.fail("must not start worker"))

    assert execute.run_execute_task(
        config, client, containers, project, "graph", step, worker, identity,
        record["release_key"], record["commit_key"], TaskCancellation(), recovery_store=store,
    ) == "failed"
    assert store.load(pid, step.id) is None
    [archive] = store.root.glob("archived-*.json")
    archived = json.loads(archive.read_text())
    assert archived["status"] == "summary_pending"
    assert archived["session"] == record["session"]
    assert client.released == [(pid, step.id, worker.name)]
    assert client.runtime_events == []


def test_definitive_sdk_initial_admission_rejection_archives_stale_journal(tmp_path) -> None:
    config, project, identity, store, record = _execute_summary_recovery(tmp_path)
    pid, step = project.project.id, project.steps[0]
    worker = config.workers[0]
    worker.type = "pi"
    worker.pi_execute_backend = "sdk"
    worker.env = {
        "PI_PROVIDER": "anthropic",
        "PI_MODEL": "test-model",
        "PI_API_KEY": "test-secret",
    }
    record.update(
        status="running",
        session=None,
        worker_identity=worker_identity(worker),
    )
    store.save(record)
    client = FakeClient(project)
    client.step_heartbeat = lambda *_args: ApiResult(
        409, {"detail": "Execute identity is not current"},
    )
    containers = SimpleNamespace(ensure_running=lambda *_args: pytest.fail("must not start worker"))

    assert execute.run_execute_task(
        config, client, containers, project, "graph", step, worker, identity,
        record["release_key"], record["commit_key"], TaskCancellation(), recovery_store=store,
    ) == "failed"
    assert store.load(pid, step.id) is None
    [archive] = store.root.glob("archived-*.json")
    assert json.loads(archive.read_text())["status"] == "running"
    assert client.released == [(pid, step.id, worker.name)]
    assert client.runtime_events == []


@pytest.mark.parametrize("delivery_status", [200, 403, 503])
def test_exhausted_summary_admission_freezes_event_without_cleanup(
    tmp_path, delivery_status,
) -> None:
    config, project, identity, store, record = _execute_summary_recovery(tmp_path)
    config.tasks.execute.recovery_attempts = 1
    pid, step = project.project.id, project.steps[0]
    worker = config.workers[0]
    client = FakeClient(project)
    client.step_heartbeat = lambda *_args: ApiResult(503)
    containers = SimpleNamespace(ensure_running=lambda *_args: pytest.fail("must not start worker"))

    assert execute.run_execute_task(
        config, client, containers, project, "graph", step, worker, identity,
        record["release_key"], record["commit_key"], TaskCancellation(), recovery_store=store,
    ) == "needs_attention"
    saved = store.load(pid, step.id)
    assert saved["status"] == "runtime_event_pending"
    assert saved["reason"] == "recovery_attempts_exhausted"
    assert saved["post_event_status"] == "needs_attention"
    assert saved["runtime_event"] == {
        "runtime_seq": 1, "type": "runtime_terminal",
        "payload": {"outcome": "failed", "exit_code": None, "reason": "recovery_attempts_exhausted"},
    }
    assert client.runtime_events == []

    delivered = []
    client.record_runtime_event = lambda *args: delivered.append(args) or ApiResult(delivery_status)
    assert run_runtime_event_task(client, pid, step.id, store) == {
        200: "delivered", 403: "needs_attention", 503: "pending",
    }[delivery_status]
    assert delivered == [(pid, identity, 1, "runtime_terminal", saved["runtime_event"]["payload"], record["runtime_terminal_key"])]
    final = store.load(pid, step.id)
    assert final["status"] == ("runtime_event_pending" if delivery_status == 503 else "needs_attention")
    assert final["reason"] == "recovery_attempts_exhausted"
    assert final["runtime_terminal_recorded"] is (delivery_status == 200)
    assert final.get("cleanup_confirmed", False) is False


@pytest.mark.parametrize("final_heartbeat_status", [200, 403, 409])
def test_execute_summary_recovery_runs_only_the_saved_session(
    monkeypatch, tmp_path, final_heartbeat_status,
) -> None:
    config, project, identity, store, record = _execute_summary_recovery(tmp_path)
    pid, step = project.project.id, project.steps[0]
    worker = config.workers[0]
    client = FakeClient(project)
    driver = FakeDriver()
    calls = []

    def heartbeat(*args):
        calls.append(args)
        if final_heartbeat_status != 200 and len(calls) == 2:
            return ApiResult(final_heartbeat_status, {"detail": {
                403: "Execute heartbeat requires authenticated host authority",
                409: "Execute identity is not current",
            }[final_heartbeat_status]})
        return FakeClient.step_heartbeat(client, *args)

    monkeypatch.setattr(client, "step_heartbeat", heartbeat)
    monkeypatch.setattr(execute, "get_driver", lambda *_: driver)
    launched = []

    def build_conclude(worker, prompt, session):
        assert session == record["session"]
        return FakeDriver.build_conclude(driver, worker, prompt, session)

    monkeypatch.setattr(driver, "build_conclude", build_conclude)

    class SummaryProcess:
        def start(self, admission) -> None:
            if not admission():
                raise ProcessStartRejected("admission rejected")
            launched.append("conclude")

        def communicate(self, *, timeout):
            return ProcessResult(0, '{"accepted":true,"data":{"description":"saved result"}}', "")

        def kill(self) -> None:
            pass

    class Containers(FakeContainerManager):
        def build_exec_process(self, _name, _env, argv, **_kwargs):
            assert argv == ["conclude"]
            return SummaryProcess()

    outcome = execute.run_execute_task(
        config, client, Containers(), project, "graph", step, worker, identity,
        record["release_key"], record["commit_key"], TaskCancellation(), recovery_store=store,
    )
    saved = store.load(pid, step.id)
    assert calls == [(pid, step.id, worker.name, identity)] * 2
    assert driver.execute_prompts == []
    if final_heartbeat_status != 200:
        assert outcome == "failed"
        assert saved is None
        [archive] = store.root.glob("archived-*.json")
        archived = json.loads(archive.read_text())
        assert archived["summary_attempts"] == 1
        assert archived.get("cleanup_observation") is None
        assert launched == []
        assert client.concluded == []
        assert client.released == [(pid, step.id, worker.name)]
    else:
        assert outcome == "success"
        assert saved["summary_attempts"] == 1
        assert saved["status"] == "done"
        assert launched == ["conclude"]
        assert client.concluded == [(pid, step.id, worker.name, "saved result")]
        assert client.released == []


@pytest.mark.parametrize("first_status", [0, 503])
@pytest.mark.parametrize("metadata", [{}, {
    "test_result": "inconclusive", "test": {
        "key": "fixture-ready", "question": "Does the fixture contain READY rows?", "condition_fact_ids": ["f001"],
    },
}])
def test_commit_pending_restart_reuses_key_and_payload_without_action_replay(
    monkeypatch, tmp_path, first_status: int, metadata: dict,
) -> None:
    config = make_config()
    config.tasks.execute.recovery_attempts = 1
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    identity = make_execute_identity()
    store = StepRecoveryStore(tmp_path / "recovery")
    commit_keys: list[str] = []
    responses = iter(
        [
            ApiResult(first_status, text="response uncertain"),
            ApiResult(200, {"fact": {"id": "f002"}}),
        ]
    )

    def conclude_step(
        _project_id, _step_id, _worker, _description, _identity, idempotency_key,
        finding=None, **test_fields,
    ):
        commit_keys.append(idempotency_key)
        assert _description == "durable result"
        assert test_fields == metadata
        return next(responses)

    client.conclude_step = conclude_step  # type: ignore[method-assign]
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_a, **_k: FakeLease())
    process_calls = 0

    data = {"description": "durable result", **metadata}

    def process_once(*_args, **_kwargs):
        nonlocal process_calls
        process_calls += 1
        return ProcessResult(0, json.dumps({"accepted": True, "data": data}), "")

    monkeypatch.setattr(execute, "_run_process", process_once)
    first = execute.run_execute_task(
        config, client, containers, project, "graph", step, config.workers[0],
        identity, "release-key", "durable-commit-key", TaskCancellation(),
        recovery_store=store,
    )
    record = store.load(project.project.id, step.id)

    assert first == "commit_pending"
    assert record is not None and record["status"] == "commit_pending"
    assert record["commit_key"] == "durable-commit-key"
    assert record["payload"] == data
    assert record["runtime_seq"] == 1
    assert record["post_event_status"] == "commit_pending"
    assert len(client.runtime_events) == 1
    assert client.runtime_events[0][3] == "runtime_terminal"
    assert client.released == []

    record["retry_after"] = 0
    store.save(record)

    def action_replay(*_args, **_kwargs):
        pytest.fail("heartbeat and process action must not run during commit replay")

    monkeypatch.setattr(execute, "_run_process", action_replay)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", action_replay)
    second = execute.run_execute_task(
        config, client, containers, project, "new graph", step, config.workers[0],
        identity, "release-key", "durable-commit-key", TaskCancellation(),
        recovery_store=store,
    )

    assert second == "success"
    assert process_calls == 1
    assert commit_keys == ["durable-commit-key", "durable-commit-key"]
    assert client.released == []
    assert len(client.runtime_events) == 1
    final_record = store.load(project.project.id, step.id)
    assert final_record["status"] == "done"
    assert final_record["runtime_seq"] == 1


def test_decide_complete_is_one_plan_completion(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_args, **_kwargs: ProcessResult(
            0,
            '{"accepted":true,"data":{"complete":{"goal_id":"g001","from":["f001"],"description":"done"}}}',
            "",
        ),
    )

    outcome = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "success"
    assert client.applied_plans[0][2].completion.goal_id == "g001"
    assert client.completed == []


def test_decide_startup_only_mode_skips_task_healthcheck(monkeypatch, tmp_path) -> None:
    config = make_config()
    config.runtime.worker_healthcheck = "startup_only"
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    driver = FakeDriver()

    def _boom(*_a, **_k):
        raise AssertionError("task healthcheck should be skipped")

    driver.check_health = _boom  # type: ignore[method-assign]
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_args, **_kwargs: ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}',
            "",
        ),
    )

    outcome = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "success"
    assert client.applied_plans[0][2].steps[0].description == "next"


def test_decide_commit_pending_restart_with_expired_lease_replays_only_exact_plan(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    expired_identity = replace(identity, lease_expires_at="2000-01-01T00:00:00Z")
    delta = decide.normalize_plan_delta(
        "steps",
        {"steps": [{"from": ["f001"], "description": "durable", "priority": 0}]},
        expired_identity,
    )
    expected_delta = delta.model_dump(mode="json", by_alias=True)
    record.update(
        status="commit_pending",
        lease_expires_at=expired_identity.lease_expires_at,
        plan_delta=expected_delta,
    )
    store.save(record)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide, "get_driver",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("CLI must not rerun")),
    )
    monkeypatch.setattr(
        decide,
        "derive_decision_context_pin",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("commit receipt recovery must not rebuild context")
        ),
    )

    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id,
        config.workers[0], expired_identity, record["release_key"], record["commit_key"],
        TaskCancellation(), store,
    )

    assert outcome == "success"
    assert len(client.applied_plans) == 1
    assert client.applied_plans[0][1] == expired_identity
    assert client.applied_plans[0][2].model_dump(mode="json", by_alias=True) == expected_delta
    assert client.applied_plans[0][3] == record["commit_key"]


def test_decide_unreadable_success_then_invalid_receipt_preserves_exact_plan_and_key(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta(
        "steps", {"steps": [{"from": ["f001"], "description": "durable", "priority": 0}]}, identity,
    )
    expected = delta.model_dump(mode="json", by_alias=True)
    record.update(status="commit_pending", plan_delta=expected)
    store.save(record)
    wire_outcomes = ["unreadable_success", "invalid_receipt"]
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409, data={"detail": {"code": "INVALID_APPLY_RECEIPT"}}
    )

    assert decide.run_decision_receipt_recovery(client, store, store.load(project.project.id)) == "needs_attention"
    assert wire_outcomes == ["unreadable_success", "invalid_receipt"]
    saved = store.load(project.project.id)
    assert saved["status"] == "needs_attention"
    assert saved["plan_delta"] == expected
    assert saved["commit_key"] == record["commit_key"]
    assert client.released_decisions == []


def test_release_conflict_retires_only_matching_terminal_authority(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(
        status="release_pending", release_outcome="parse_failed", reason="parse_failed",
    )
    store.save(record)
    client.release_decision = lambda *_args, **_kwargs: ApiResult(409, text="stale")  # type: ignore[method-assign]
    client.get_decision_state = lambda *_args, **_kwargs: ApiResult(  # type: ignore[attr-defined]
        200,
        DecisionState(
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
        ),
    )

    outcome = decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    )

    assert outcome == "failed"
    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    assert saved["reason"] == "authority_terminal:expired"


@pytest.mark.parametrize(
    ("state_status", "state_current"),
    [("running", False), ("expired", True), (None, False)],
)
def test_release_conflict_preserves_unresolved_or_nonterminal_evidence(
    tmp_path, state_status, state_current,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(
        status="release_pending", release_outcome="parse_failed", reason="parse_failed",
    )
    store.save(record)
    client.release_decision = lambda *_args, **_kwargs: ApiResult(409, text="conflict")  # type: ignore[method-assign]
    state = None if state_status is None else DecisionState(
        project_id=project.project.id,
        execution_id=identity.execution_id,
        owner_actor="service:dispatcher",
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        status=state_status,
        reason=None,
        lease_expires_at=identity.lease_expires_at,
        current=state_current,
        project_status="active",
    )
    client.get_decision_state = lambda *_args, **_kwargs: (  # type: ignore[attr-defined]
        ApiResult(503, text="unavailable") if state is None else ApiResult(200, state)
    )

    decide.run_decision_receipt_recovery(client, store, store.load(project.project.id))

    saved = store.load(project.project.id)
    assert saved["status"] == "release_pending"
    assert saved["retry_after"] > 0
    assert saved["reason"].startswith("authority_")


@pytest.mark.parametrize(
    ("code", "expected", "backs_off"),
    [
        ("INVALID_PLAN_DELTA", "failed", True),
        ("STALE_DECISION_FENCE", "continue", False),
    ],
)
def test_receipt_replay_release_outcome_controls_decide_backoff(
    tmp_path, code, expected, backs_off,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta(
        "noop", None, identity,
    )
    record.update(
        status="commit_pending",
        plan_delta=delta.model_dump(mode="json", by_alias=True),
    )
    store.save(record)
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409, {"detail": {"code": code}},
    )

    outcome = decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    )
    future: Future[str] = Future()
    future.set_result(outcome)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.futures = {
        future: RunningTask(
            project.project.id,
            "decision_receipt",
            config.workers[0].name,
            None,
            execution_identity=identity,
            release_key=record["release_key"],
        )
    }
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.task_history = deque(maxlen=10)
    loop._log_state = {}
    loop._reap_futures()

    key = (project.project.id, "decide", config.workers[0].name)
    assert outcome == expected
    assert len(client.released_decisions) == 1
    assert (key in loop.worker_failed_until) is backs_off
    assert [item["outcome"] for item in loop.task_history] == (["failed"] if backs_off else [])


@pytest.mark.parametrize(
    "code",
    [
        "APPLY_RECEIPT_TOO_LARGE",
        "DECISION_SNAPSHOT_TOO_LARGE",
        "EVIDENCE_PROJECTION_TOO_LARGE",
        "EVIDENCE_RELATION_LIMIT",
        "EVENT_SEQUENCE_LIMIT",
        "INVALID_EVIDENCE_HISTORY",
        "INVALID_PROJECT_HISTORY",
        "INVALID_PROSPECTIVE_PROJECTION",
        "PLAN_DELTA_TOO_LARGE",
        "PROJECT_EPOCH_LIMIT",
        "PROJECT_REVISION_LIMIT",
    ],
)
def test_server_blocked_apply_retains_exact_plan_and_key_without_release(
    tmp_path, code,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta("noop", None, identity)
    exact_delta = delta.model_dump(mode="json", by_alias=True)
    exact_key = record["commit_key"]
    record.update(status="commit_pending", plan_delta=exact_delta)
    store.save(record)
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        413 if "LARGE" in code else 409,
        {"detail": {"code": code, "message": "bounded server failure"}},
    )

    outcome = decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    )

    assert outcome == "needs_attention"
    saved = store.load(project.project.id)
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == f"apply_blocked:{code}"
    assert saved["plan_delta"] == exact_delta
    assert saved["commit_key"] == exact_key
    assert client.released_decisions == []


def test_unresolved_snapshot_authority_retains_exact_plan_and_key_without_release(
    tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta("noop", None, identity)
    exact_delta = delta.model_dump(mode="json", by_alias=True)
    exact_key = record["commit_key"]
    record.update(status="commit_pending", plan_delta=exact_delta)
    store.save(record)
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409,
        {"detail": {"code": "UNRESOLVED_DECISION_AUTHORITY"}},
    )

    outcome = decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    )

    assert outcome == "needs_attention"
    saved = store.load(project.project.id)
    assert saved["reason"] == "apply_unresolved:UNRESOLVED_DECISION_AUTHORITY"
    assert saved["plan_delta"] == exact_delta
    assert saved["commit_key"] == exact_key
    assert client.released_decisions == []


def test_invalid_plan_release_retries_account_failure_once(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta("noop", None, identity)
    record.update(
        status="commit_pending",
        plan_delta=delta.model_dump(mode="json", by_alias=True),
    )
    store.save(record)
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409, {"detail": {"code": "INVALID_PLAN_DELTA"}},
    )
    releases = iter([
        ApiResult(503, text="unavailable"),
        ApiResult(0, text="response lost"),
        ApiResult(200, {}),
    ])
    client.release_decision = lambda *_args, **_kwargs: next(releases)  # type: ignore[method-assign]

    outcomes = []
    for _ in range(3):
        saved = store.load(project.project.id)
        saved["retry_after"] = 0
        store.save(saved)
        outcomes.append(decide.run_decision_receipt_recovery(client, store, saved))

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.task_history = deque(maxlen=10)
    loop._log_state = {}
    for outcome in outcomes:
        future: Future[str] = Future()
        future.set_result(outcome)
        loop.futures = {future: RunningTask(
            project.project.id, "decision_receipt", config.workers[0].name, None,
            execution_identity=identity, release_key=record["release_key"],
        )}
        loop._reap_futures()

    assert outcomes == ["failed", "release_pending", "continue"]
    key = (project.project.id, "decide", config.workers[0].name)
    assert loop.worker_failure_counts[key] == 1
    assert [item["outcome"] for item in loop.task_history] == ["failed"]
    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    assert saved["release_outcome"] == "invalid_plan"
    assert saved["failure_accounted"] is True
    assert saved["reason"] == "release_confirmed"


def test_stale_plan_continues_only_after_release_confirmation(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta("noop", None, identity)
    record.update(
        status="commit_pending",
        plan_delta=delta.model_dump(mode="json", by_alias=True),
    )
    store.save(record)
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409, {"detail": {"code": "STALE_DECISION_FENCE"}},
    )
    releases = iter([ApiResult(503), ApiResult(200, {})])
    client.release_decision = lambda *_args, **_kwargs: next(releases)  # type: ignore[method-assign]

    first = decide.run_decision_receipt_recovery(client, store, store.load(project.project.id))
    saved = store.load(project.project.id)
    saved["retry_after"] = 0
    store.save(saved)
    second = decide.run_decision_receipt_recovery(client, store, saved)

    assert [first, second] == ["release_pending", "continue"]
    assert store.load(project.project.id)["failure_accounted"] is False


def test_release_conflict_enters_authority_only_rechecks_until_terminal(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(
        status="release_pending", release_outcome="parse_failed", reason="parse_failed",
    )
    store.save(record)
    release_calls = 0

    def conflict(*_args, **_kwargs):
        nonlocal release_calls
        release_calls += 1
        return ApiResult(409, text="conflict")

    states = iter([
        ApiResult(503),
        ApiResult(200, DecisionState(
            project_id=project.project.id, execution_id=identity.execution_id,
            owner_actor="service:dispatcher", project_epoch=identity.project_epoch,
            generation=identity.generation, status="running", reason=None,
            lease_expires_at=identity.lease_expires_at, current=True, project_status="active",
        )),
        ApiResult(503),
        ApiResult(503),
        ApiResult(200, DecisionState(
            project_id=project.project.id, execution_id=identity.execution_id,
            owner_actor="service:dispatcher", project_epoch=identity.project_epoch,
            generation=identity.generation, status="expired", reason="lease_expired",
            lease_expires_at=identity.lease_expires_at, current=False, project_status="active",
        )),
    ])
    client.release_decision = conflict  # type: ignore[method-assign]
    client.get_decision_state = lambda *_args, **_kwargs: next(states)  # type: ignore[method-assign]

    for _ in range(3):
        saved = store.load(project.project.id)
        saved["retry_after"] = 0
        store.save(saved)
        decide.run_decision_receipt_recovery(client, store, saved)
    quarantined = store.load(project.project.id)
    assert quarantined["status"] == "authority_pending"
    assert quarantined["authority_mode"] == "state_recheck"
    assert quarantined["authority_context"] == "release_pending"
    assert release_calls == 3

    quarantined["retry_after"] = 0
    store.save(quarantined)
    assert decide.run_decision_receipt_recovery(client, store, quarantined) == "authority_pending"
    still_quarantined = store.load(project.project.id)
    assert still_quarantined["status"] == "authority_pending"
    assert still_quarantined["retry_after"] > 0
    assert release_calls == 3

    still_quarantined["retry_after"] = 0
    store.save(still_quarantined)
    assert decide.run_decision_receipt_recovery(client, store, still_quarantined) == "continue"
    assert store.load(project.project.id)["status"] == "done"
    assert release_calls == 3


def _windows_job_cleanup_fields():
    observation = {
        "process_count": 1, "confirmed_count": 1, "confirmed_empty": True,
        "pipes_drained": True, "supervisor_id": "windows-job-object-v1",
    }
    return {"cleanup_observation": observation, "cleanup_payload": cleanup_payload(observation)}


@pytest.mark.parametrize("state_kind", ["unresolved", "nonterminal"])
def test_stopped_decision_cleanup_waits_for_exact_terminal_authority(
    tmp_path, state_kind,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(
        status="authority_pending",
        authority_mode="state_recheck",
        authority_context="running",
        cleanup_event_key="cleanup-key",
        cleanup_confirmed=False,
        cleanup_retry_after=0,
        **_windows_job_cleanup_fields(),
    )
    store.save(record)
    authority_calls = []
    if state_kind == "unresolved":
        result = ApiResult(503)
    else:
        result = ApiResult(200, DecisionState(
            project_id=project.project.id,
            execution_id=identity.execution_id,
            owner_actor="service:dispatcher",
            project_epoch=identity.project_epoch,
            generation=identity.generation,
            status="running",
            reason=None,
            lease_expires_at=identity.lease_expires_at,
            current=True,
            project_status="stopped",
        ))

    def get_state(project_id, exact_identity):
        authority_calls.append((project_id, exact_identity))
        return result

    client.get_decision_state = get_state  # type: ignore[method-assign]
    client.record_runtime_event = lambda *_a, **_k: (_ for _ in ()).throw(  # type: ignore[method-assign]
        AssertionError("cleanup must not publish before terminal authority")
    )

    outcome = decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    )

    assert outcome == "authority_pending"
    assert authority_calls == [(project.project.id, identity)]
    pending = store.load(project.project.id)
    assert pending["status"] == "authority_pending"
    assert pending["retry_after"] > 0
    assert pending["cleanup_confirmed"] is False


def test_stopped_decision_terminal_authority_publishes_cleanup_without_worker(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(
        status="authority_pending",
        authority_mode="state_recheck",
        authority_context="running",
        cleanup_event_key="cleanup-key",
        cleanup_confirmed=False,
        cleanup_retry_after=0,
        **_windows_job_cleanup_fields(),
    )
    store.save(record)
    terminal = DecisionState(
        project_id=project.project.id,
        execution_id=identity.execution_id,
        owner_actor="service:dispatcher",
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        status="cancelled",
        reason="project_stopped",
        lease_expires_at=identity.lease_expires_at,
        current=False,
        project_status="stopped",
    )
    authority_calls = []
    events = []

    def get_state(project_id, exact_identity):
        authority_calls.append((project_id, exact_identity))
        return ApiResult(200, terminal)

    client.get_decision_state = get_state  # type: ignore[method-assign]
    client.record_runtime_event = lambda *args, **_kwargs: (  # type: ignore[method-assign]
        events.append(args) or ApiResult(200, {})
    )

    outcome = decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    )

    assert outcome == "continue"
    assert authority_calls == [
        (project.project.id, identity),
        (project.project.id, identity),
    ]
    assert len(events) == 1
    assert events[0][1] == identity
    assert store.load(project.project.id)["cleanup_confirmed"] is True


def test_legacy_authority_pending_only_reads_state_until_terminal(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.pop("context_policy")
    record.pop("context_sha256")
    record.update(
        version=1,
        status="authority_pending",
        authority_mode="state_recheck",
        authority_context="running",
        authority_attempts=3,
        release_outcome="snapshot_rejected",
    )
    store.save(record)
    states = iter([
        DecisionState(
            project_id=project.project.id, execution_id=identity.execution_id,
            owner_actor="service:dispatcher", project_epoch=identity.project_epoch,
            generation=identity.generation, status="running", reason=None,
            lease_expires_at=identity.lease_expires_at, current=True,
            project_status="active",
        ),
        DecisionState(
            project_id=project.project.id, execution_id=identity.execution_id,
            owner_actor="service:dispatcher", project_epoch=identity.project_epoch,
            generation=identity.generation, status="expired", reason="lease_expired",
            lease_expires_at=identity.lease_expires_at, current=False,
            project_status="active",
        ),
    ])
    client.get_decision_state = lambda *_a, **_k: ApiResult(200, next(states))  # type: ignore[method-assign]
    client.heartbeat_decision = lambda *_a, **_k: (_ for _ in ()).throw(  # type: ignore[method-assign]
        AssertionError("authority_pending must not heartbeat")
    )
    client.release_decision = lambda *_a, **_k: (_ for _ in ()).throw(  # type: ignore[method-assign]
        AssertionError("authority_pending must not release")
    )

    assert decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    ) == "authority_pending"
    pending = store.load(project.project.id)
    assert pending["status"] == "authority_pending"
    assert pending["reason"] == "authority_nonterminal:running:true"

    assert decide.run_decision_receipt_recovery(client, store, pending) == "continue"
    retired = store.load(project.project.id)
    assert retired["status"] == "done"
    assert retired["reason"] == "authority_terminal:expired"


def test_decide_success_checkpoint_ambiguity_preserves_plan_and_never_releases(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta(
        "steps", {"steps": [{"from": ["f001"], "description": "durable", "priority": 0}]}, identity,
    )
    expected = delta.model_dump(mode="json", by_alias=True)
    record.update(status="commit_pending", plan_delta=expected)
    store.save(record)
    original_save = store.save
    failed = False

    def ambiguous_save(value):
        nonlocal failed
        if value.get("status") == "done" and not failed:
            failed = True
            raise OSError("fsync outcome unknown")
        original_save(value)

    monkeypatch.setattr(store, "save", ambiguous_save)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())

    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "needs_attention"
    saved = store.load(project.project.id)
    assert saved["status"] == "needs_attention"
    assert saved["plan_delta"] == expected
    assert saved["commit_key"] == record["commit_key"]
    assert client.released_decisions == []


def test_decide_precommit_container_exception_durably_releases(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    containers = FakeContainerManager()
    containers.ensure_running = lambda *_args: (_ for _ in ()).throw(RuntimeError("start failed"))  # type: ignore[method-assign]
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())

    outcome = decide.run_decide_task(
        config, client, containers, project.project.id, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "failed"
    assert store.load(project.project.id)["status"] == "done"
    assert client.released_decisions[0][3] == record["release_key"]


def test_decide_parse_failure_releases_once_without_creating_facts(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    original_facts = [fact.model_dump(mode="json") for fact in project.facts]
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide, "run_worker_process", lambda *_a, **_k: ProcessResult(0, "{broken", ""),
    )

    first = decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id,
        config.workers[0], identity, record["release_key"], record["commit_key"],
        TaskCancellation(), store,
    )
    second = decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id,
        config.workers[0], identity, record["release_key"], record["commit_key"],
        TaskCancellation(), store,
    )

    assert first == "failed"
    assert second == "continue"
    assert client.released_decisions == [
        (project.project.id, config.workers[0].name, identity, record["release_key"])
    ]
    assert client.applied_plans == []
    assert [fact.model_dump(mode="json") for fact in project.facts] == original_facts
    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    assert saved["release_key"] == record["release_key"]
    assert saved["failure_accounted"] is True


@pytest.mark.parametrize(
    ("payload", "expected_kind"),
    [
        ('{"accepted":true,"data":{}}', "work_remains"),
        ('{"accepted":true,"data":{"terminal_limitation":{"code":"blocked","description":"No valid action"}}}', "terminal_limitation"),
    ],
)
def test_decide_normalizes_typed_no_op_results(
    monkeypatch, tmp_path, payload: str, expected_kind: str,
) -> None:
    config = make_config()
    project = make_project(steps=[make_step()]) if expected_kind == "work_remains" else make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide, "run_worker_process", lambda *_a, **_k: ProcessResult(0, payload, ""),
    )

    assert decide.run_decide_task(
        config, client, FakeContainerManager(), project.project.id,
        config.workers[0], identity, record["release_key"], record["commit_key"],
        TaskCancellation(), store,
    ) == "success"
    assert client.applied_plans[0][2].no_op.kind == expected_kind
