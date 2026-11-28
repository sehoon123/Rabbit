from __future__ import annotations

import json
import time

import pytest

from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.tasks.execute import run_execute_task
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task

from cairn.server.models import Fact
from conftest import make_config, make_project, make_step


def _identity(execution_id: str, generation: int) -> ExecuteIdentity:
    return ExecuteIdentity(
        execution_id=execution_id,
        project_epoch=0,
        generation=generation,
        lease_expires_at="2099-01-01T00:00:00Z",
    )


def test_claim_pending_round_trips_without_execution_identity(tmp_path) -> None:
    root = tmp_path / "recovery"
    first = StepRecoveryStore(root)
    first.save(
        {
            "project_id": "proj_001",
            "step_id": "s001",
            "status": "claim_pending",
            "instance": ["2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z"],
            "worker": "worker-a",
            "worker_identity": "identity-hash",
            "submission_key": "stable-claim-key",
            "release_key": "stable-release-key",
            "commit_key": "stable-commit-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "stable-runtime-terminal-key",
            "claim_attempts": 1,
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": time.time(),
            "last_claim_attempt": time.time(),
            "retry_after": 0,
        }
    )

    loaded = StepRecoveryStore(root).load("proj_001", "s001")

    assert loaded is not None
    assert loaded["status"] == "claim_pending"
    assert loaded["submission_key"] == "stable-claim-key"
    assert loaded["commit_key"] == "stable-commit-key"
    assert "execution_id" not in loaded
    assert StepRecoveryStore.eligible(loaded)


def test_ready_recovery_record_refuses_different_current_execution_identity(tmp_path) -> None:
    original = _identity("00000000-0000-4000-8000-000000000001", 1)
    successor = _identity("00000000-0000-4000-8000-000000000002", 2)
    store = StepRecoveryStore(tmp_path / "recovery")
    store.save(
        {
            "project_id": "proj_001",
            "step_id": "s001",
            "status": "commit_pending",
            "execution_id": original.execution_id,
            "project_epoch": original.project_epoch,
            "generation": original.generation,
            "commit_key": "stable-commit-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "stable-runtime-terminal-key",
            "payload": {"description": "result"},
            "summary_attempts": 0,
            "commit_attempts": 1,
            "retry_after": time.time() - 1,
        }
    )

    record = store.load("proj_001", "s001")

    assert store.ready(record, original)
    assert not store.ready(record, successor)


def _sdk_marker(store: StepRecoveryStore) -> dict:
    config = make_config()
    step = make_step().model_copy(update={"to": "f-sdk"})
    project = make_project(steps=[step])
    identity = _identity("00000000-0000-4000-8000-000000000001", 1)
    record = {
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "running",
        "instance": [project.project.created_at, step.created_at],
        "execution_id": identity.execution_id,
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
        "worker": config.workers[0].name,
        "worker_identity": worker_identity(config.workers[0]),
        "release_key": "release-key",
        "commit_key": "commit-key",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "runtime-terminal-key",
        "session": None,
        "graph_yaml": "graph",
        "summary_attempts": 0,
        "commit_attempts": 0,
        "created_at": time.time(),
        "retry_after": 0,
        "sdk_domain_finished": True,
        "sdk_outcome_fact_id": "f-sdk",
    }
    store.save(record)
    return record


def test_sdk_finish_marker_has_dedicated_eligibility_and_never_execute_ready(tmp_path) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _sdk_marker(store)
    loaded = store.load(record["project_id"], record["step_id"])

    assert store.sdk_finish_marker(loaded)
    assert store.sdk_finish_marker_due(loaded)
    assert not store.eligible(loaded)
    assert not store.ready(loaded, _identity(record["execution_id"], 1))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("sdk_domain_finished", 1),
        ("sdk_domain_finished", False),
        ("sdk_outcome_fact_id", ""),
        ("sdk_outcome_fact_id", "f" * 257),
        ("runtime_terminal_recorded", True),
        ("project_epoch", False),
        ("generation", True),
        ("execution_id", "not-a-uuid"),
        ("lease_expires_at", "not-a-timestamp"),
        ("status", "summary_pending"),
    ],
)
def test_corrupt_or_impossible_sdk_finish_marker_fails_closed(
    tmp_path, field: str, value: object,
) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _sdk_marker(store)
    record[field] = value
    store.save(record)

    loaded = store.load(record["project_id"], record["step_id"])

    assert loaded is not None
    assert loaded["status"] == "needs_attention"
    assert loaded["reason"] == "checkpoint_unreadable"
    assert not store.sdk_finish_marker(loaded)
    assert not store.eligible(loaded)


def test_sdk_finish_marker_refuses_execute_entry_without_any_action(tmp_path) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _sdk_marker(store)
    config = make_config()
    step = make_step().model_copy(update={"to": "f-sdk"})
    project = make_project(steps=[step])
    project.facts.append(Fact(
        id="f-sdk", description="finished",
        producer_execution_id=record["execution_id"], producer_step_id=step.id,
    ))

    class RefuseActions:
        def __getattr__(self, name):
            raise AssertionError(f"marker must not authorize {name}")

    outcome = run_execute_task(
        config, RefuseActions(), object(), project, "graph", step,
        config.workers[0], _identity(record["execution_id"], 1),
        "release-key", "commit-key", TaskCancellation(), recovery_store=store,
    )

    assert outcome == "needs_attention"
    assert store.sdk_finish_marker(store.load(project.project.id, step.id))


def test_legacy_v1_journal_is_preserved_and_never_authorizes_replay(tmp_path) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    legacy = {
        "version": 1,
        "project_id": "proj_001",
        "step_id": "s001",
        "status": "commit_pending",
        "execution_id": "00000000-0000-4000-8000-000000000001",
        "project_epoch": 0,
        "generation": 1,
        "commit_key": "legacy-commit-key",
        "payload": {"description": "uncertain legacy result"},
        "retry_after": 0,
    }
    source = (json.dumps(legacy, indent=2) + "\n").encode()
    path = store._path("proj_001", "s001")
    path.write_bytes(source)
    calls: list[tuple] = []

    class RefuseActions:
        def record_runtime_event(self, *args):
            calls.append(args)
            raise AssertionError("legacy journal must not authorize an event")

        def __getattr__(self, name):
            raise AssertionError(f"legacy journal must not authorize {name}")

    client = RefuseActions()
    record = store.load("proj_001", "s001")
    event_outcome = run_runtime_event_task(client, "proj_001", "s001", store)
    config = make_config()
    project = make_project(steps=[make_step()])
    execute_outcome = run_execute_task(
        config,
        client,
        RefuseActions(),
        project,
        "graph",
        project.steps[0],
        config.workers[0],
        _identity(legacy["execution_id"], legacy["generation"]),
        "replacement-release-key",
        legacy["commit_key"],
        TaskCancellation(),
        recovery_store=store,
    )

    assert record == {
        "status": "needs_attention",
        "reason": "checkpoint_unreadable",
        "project_id": "proj_001",
        "step_id": "s001",
    }
    assert not store.eligible(record)
    assert event_outcome == "needs_attention"
    assert execute_outcome == "needs_attention"
    assert calls == []
    assert path.read_bytes() == source
    assert "runtime_terminal_key" not in json.loads(path.read_text())
