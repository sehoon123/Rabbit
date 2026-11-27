from __future__ import annotations

import json
import time

from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task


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

    class RefuseActionClient:
        def record_runtime_event(self, *args):
            calls.append(args)
            raise AssertionError("legacy journal must not authorize an event")

    record = store.load("proj_001", "s001")
    outcome = run_runtime_event_task(
        RefuseActionClient(), "proj_001", "s001", store,
    )

    assert record == {
        "status": "needs_attention",
        "reason": "checkpoint_unreadable",
        "project_id": "proj_001",
        "step_id": "s001",
    }
    assert not store.eligible(record)
    assert outcome == "needs_attention"
    assert calls == []
    assert path.read_bytes() == source
    assert "runtime_terminal_key" not in json.loads(path.read_text())
