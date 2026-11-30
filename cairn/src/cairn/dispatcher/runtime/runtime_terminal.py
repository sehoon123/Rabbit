from __future__ import annotations

import logging
import time
from typing import Callable

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity

LOG = logging.getLogger(__name__)
_MAX_REASON_LENGTH = 4096
WINDOWS_JOB_CLEANUP_SUPERVISOR = "windows-job-object-v1"


def terminal_payload(outcome: str, reason: str | None = None) -> dict[str, object | None]:
    if outcome in {"success", "commit_pending"}:
        return {"outcome": "settled", "exit_code": None, "reason": None}
    text = (reason or outcome).strip()[:_MAX_REASON_LENGTH] or outcome
    return {
        "outcome": "cancelled" if outcome == "cancelled" else "failed",
        "exit_code": None,
        "reason": text,
    }


def begin_cleanup_observation(
    runtime_observation: dict[str, dict[str, object | None]],
    checkpoint: Callable[..., None] | None = None,
) -> dict[str, object | None] | None:
    existing = runtime_observation.get("cleanup_observation")
    previous = dict(existing) if isinstance(existing, dict) else None
    observation = runtime_observation.setdefault(
        "cleanup_observation",
        {
            "process_count": 0,
            "confirmed_count": 0,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": None,
        },
    )
    observation["process_count"] = int(observation.get("process_count") or 0) + 1
    if checkpoint is not None:
        checkpoint(
            cleanup_observation=dict(observation),
            cleanup_payload=None,
            cleanup_confirmed=False,
        )
    return previous


def rollback_rejected_cleanup_attempt(
    runtime_observation: dict[str, dict[str, object | None]],
    previous: dict[str, object | None] | None,
    checkpoint: Callable[..., None] | None = None,
) -> None:
    """Undo only an attempt whose launcher proved no process was spawned."""
    if previous is None:
        runtime_observation.pop("cleanup_observation", None)
        restored = None
    else:
        restored = dict(previous)
        runtime_observation["cleanup_observation"] = restored
    if checkpoint is not None:
        checkpoint(
            cleanup_observation=(dict(restored) if restored is not None else None),
            cleanup_payload=cleanup_payload(restored),
            cleanup_confirmed=False,
        )


def record_cleanup_observation(
    runtime_observation: dict[str, dict[str, object | None]],
    process,
    *,
    attempt_recorded: bool = False,
    checkpoint: Callable[..., None] | None = None,
) -> None:
    if not attempt_recorded:
        begin_cleanup_observation(runtime_observation, checkpoint)
    observation = runtime_observation["cleanup_observation"]
    observation["confirmed_count"] = int(observation.get("confirmed_count") or 0) + 1
    supervisor_id = getattr(process, "cleanup_supervisor_id", None)
    prior_supervisor = observation.get("supervisor_id")
    if prior_supervisor is None and supervisor_id == WINDOWS_JOB_CLEANUP_SUPERVISOR:
        observation["supervisor_id"] = supervisor_id
    same_supervisor = (
        supervisor_id == WINDOWS_JOB_CLEANUP_SUPERVISOR
        and observation.get("supervisor_id") == supervisor_id
    )
    observation["confirmed_empty"] = bool(observation.get("confirmed_empty")) and (
        same_supervisor
        and process.processes_remaining == 0
        and process.reaped is True
    )
    observation["pipes_drained"] = bool(observation.get("pipes_drained")) and bool(
        process.pipes_drained
    )
    if checkpoint is not None:
        checkpoint(cleanup_observation=dict(observation))


def cleanup_payload(
    observation: dict[str, object | None] | None,
) -> dict[str, object] | None:
    if not observation:
        return None
    process_count = observation.get("process_count")
    if (
        type(process_count) is not int
        or process_count < 1
        or observation.get("confirmed_count") != process_count
        or observation.get("confirmed_empty") is not True
        or observation.get("supervisor_id") != WINDOWS_JOB_CLEANUP_SUPERVISOR
    ):
        return None
    return {
        "supervisor_id": WINDOWS_JOB_CLEANUP_SUPERVISOR,
        "processes_remaining": 0,
        "reaped": True,
        "pipes_drained": bool(observation.get("pipes_drained")),
        "note": "all launched processes are absent from their owned Windows Jobs",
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
            runtime_delivery_blocked=False,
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
            runtime_delivery_blocked=False,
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
            runtime_delivery_blocked=True,
            retry_after=0,
            last_runtime_event_status=result.status_code,
        )
    return result


def report_cleanup_confirmed(
    client: CairnClient,
    project_id: str,
    identity: ExecuteIdentity,
    record: dict,
    payload: dict[str, object],
    post_event_status: str,
    checkpoint: Callable[..., None],
) -> ApiResult:
    if not record.get("runtime_terminal_recorded") or record.get("cleanup_confirmed"):
        raise ValueError("cleanup confirmation requires one recorded terminal event")
    key = record.get("cleanup_event_key")
    if not isinstance(key, str) or not key:
        raise ValueError("cleanup event key is missing")
    if record.get("status") != "cleanup_event_pending":
        event = {
            "runtime_seq": record["runtime_seq"] + 1,
            "type": "cleanup_confirmed",
            "payload": payload,
        }
        checkpoint(
            status="cleanup_event_pending",
            cleanup_event=event,
            cleanup_post_event_status=post_event_status,
            cleanup_delivery_blocked=False,
            retry_after=0,
        )
    else:
        event = record["cleanup_event"]

    result = client.record_runtime_event(
        project_id,
        identity,
        event["runtime_seq"],
        event["type"],
        event["payload"],
        key,
    )
    if result.ok:
        checkpoint(
            status=record["cleanup_post_event_status"],
            runtime_seq=event["runtime_seq"],
            cleanup_confirmed=True,
            cleanup_delivery_blocked=False,
            retry_after=0,
            last_cleanup_event_status=result.status_code,
        )
    elif result.status_code == 0 or result.uncertain or result.status_code >= 500:
        checkpoint(
            status="cleanup_event_pending",
            retry_after=time.time() + 5,
            last_cleanup_event_status=result.status_code,
        )
    else:
        checkpoint(
            status="needs_attention",
            reason="cleanup_event_rejected",
            cleanup_delivery_blocked=True,
            retry_after=0,
            last_cleanup_event_status=result.status_code,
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
