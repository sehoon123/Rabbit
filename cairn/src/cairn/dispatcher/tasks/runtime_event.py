from __future__ import annotations

import logging
import time

from cairn.dispatcher.protocol.client import CairnClient, ExecuteIdentity
from cairn.dispatcher.runtime.runtime_terminal import report_runtime_terminal
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore

LOG = logging.getLogger(__name__)


def run_runtime_event_task(
    client: CairnClient,
    project_id: str,
    step_id: str,
    recovery_store: StepRecoveryStore,
) -> str:
    """Deliver one durable terminal event without recovering worker execution."""
    record = recovery_store.load(project_id, step_id)
    if record is None or record.get("status") != "runtime_event_pending":
        return "needs_attention" if record else "ineligible"

    def checkpoint(**updates) -> None:
        updated = {**record, **updates}
        recovery_store.save(updated)
        record.update(updates)

    try:
        identity = ExecuteIdentity.from_headers(
            {
                "X-Rabbit-Execution-Id": record["execution_id"],
                "X-Rabbit-Project-Epoch": str(record["project_epoch"]),
                "X-Rabbit-Generation": str(record["generation"]),
                "X-Rabbit-Lease-Expires-At": record["lease_expires_at"],
            }
        )
    except (KeyError, TypeError, ValueError):
        checkpoint(status="needs_attention", reason="runtime_event_identity_unreadable")
        return "needs_attention"

    try:
        result = report_runtime_terminal(
            client,
            project_id,
            identity,
            record,
            record["runtime_event"]["payload"],
            record["post_event_status"],
            record["runtime_event_outcome"],
            checkpoint,
        )
    except Exception:
        LOG.exception(
            "runtime_terminal recovery failed project=%s step=%s", project_id, step_id,
        )
        if record.get("status") != "runtime_event_pending":
            raise
        checkpoint(status="runtime_event_pending", retry_after=time.time() + 5)
        return "pending"

    if result.ok:
        return "delivered"
    return "pending" if record.get("status") == "runtime_event_pending" else "needs_attention"
