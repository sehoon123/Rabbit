from __future__ import annotations

import time

from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore


def _identity(execution_id: str, generation: int) -> ExecuteIdentity:
    return ExecuteIdentity(
        execution_id=execution_id,
        project_epoch=0,
        generation=generation,
        lease_expires_at="2099-01-01T00:00:00Z",
    )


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
            "payload": {"description": "result"},
            "summary_attempts": 0,
            "commit_attempts": 1,
            "retry_after": time.time() - 1,
        }
    )

    record = store.load("proj_001", "s001")

    assert store.ready(record, original)
    assert not store.ready(record, successor)
