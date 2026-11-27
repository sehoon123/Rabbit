from __future__ import annotations

import logging
import time
from typing import Callable

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity

LOG = logging.getLogger(__name__)
_MAX_REASON_LENGTH = 4096


def terminal_payload(outcome: str, reason: str | None = None) -> dict[str, object | None]:
    if outcome in {"success", "commit_pending"}:
        return {"outcome": "settled", "exit_code": None, "reason": None}
    text = (reason or outcome).strip()[:_MAX_REASON_LENGTH] or outcome
    return {
        "outcome": "cancelled" if outcome == "cancelled" else "failed",
        "exit_code": None,
        "reason": text,
    }


def report_runtime_terminal(
    client: CairnClient,
    project_id: str,
    identity: ExecuteIdentity,
    record: dict,
    payload: dict[str, object | None],
    post_event_status: str,
    task_outcome: str,
    checkpoint: Callable[..., None],
) -> ApiResult:
    if record["runtime_terminal_recorded"]:
        raise ValueError("runtime terminal already recorded")
    if record.get("status") != "runtime_event_pending":
        event = {
            "runtime_seq": record["runtime_seq"] + 1,
            "type": "runtime_terminal",
            "payload": payload,
        }
        checkpoint(
            status="runtime_event_pending",
            runtime_event=event,
            post_event_status=post_event_status,
            runtime_event_outcome=task_outcome,
            retry_after=0,
        )
    else:
        event = record["runtime_event"]

    result = client.record_runtime_event(
        project_id,
        identity,
        event["runtime_seq"],
        event["type"],
        event["payload"],
        record["runtime_terminal_key"],
    )
    if result.ok:
        checkpoint(
            status=record["post_event_status"],
            runtime_seq=event["runtime_seq"],
            runtime_terminal_recorded=True,
            retry_after=0,
            last_runtime_event_status=result.status_code,
        )
    elif result.status_code == 0 or result.uncertain or result.status_code >= 500:
        checkpoint(
            status="runtime_event_pending",
            retry_after=time.time() + 5,
            last_runtime_event_status=result.status_code,
        )
    else:
        checkpoint(
            status="needs_attention",
            reason="runtime_event_rejected",
            retry_after=0,
            last_runtime_event_status=result.status_code,
        )
    return result


def report_runtime_terminal_best_effort(
    client: CairnClient,
    project_id: str,
    identity: ExecuteIdentity,
    runtime_terminal_key: str,
    payload: dict[str, object | None],
) -> None:
    try:
        result = client.record_runtime_event(
            project_id,
            identity,
            1,
            "runtime_terminal",
            payload,
            runtime_terminal_key,
        )
    except Exception:
        LOG.exception(
            "runtime_terminal best-effort send failed without durable recovery "
            "project=%s execution=%s",
            project_id,
            identity.execution_id,
        )
        return
    if not result.ok:
        LOG.warning(
            "runtime_terminal delivery is not durable without a recovery store "
            "project=%s execution=%s status=%s uncertain=%s",
            project_id,
            identity.execution_id,
            result.status_code,
            result.uncertain,
        )
