from __future__ import annotations

import copy
from dataclasses import dataclass
import hashlib
import json
import logging
import time
from typing import Any, Callable
import uuid

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity
from cairn.server.models import DISPATCHER_LOCAL_REAP_SUPERVISOR

LOG = logging.getLogger(__name__)
_MAX_REASON_LENGTH = 4096
WINDOWS_JOB_CLEANUP_SUPERVISOR = "windows-job-object-v1"
LINUX_CLEANUP_SUPERVISOR = "linux-subreaper-v1"
TRUSTED_CLEANUP_SUPERVISORS = {
    WINDOWS_JOB_CLEANUP_SUPERVISOR:
        "all launched processes are absent from their owned Windows Jobs",
    LINUX_CLEANUP_SUPERVISOR:
        "all launched descendant processes were reaped by their per-attempt Linux subreapers",
    DISPATCHER_LOCAL_REAP_SUPERVISOR: (
        "The single-instance dispatcher observed the direct child exit on the local host; "
        "this platform has no OS-level process-group supervision, so grandchildren are not separately verified."
    ),
}


class LegacyCleanupObservationError(ValueError):
    """A live launch cannot be bound to aggregate-only legacy cleanup proof."""


@dataclass(frozen=True, slots=True)
class CleanupAttempt:
    attempt_id: str
    owner_digest: str
    previous_observation: dict[str, Any] | None


@dataclass(frozen=True, slots=True)
class LegacyCleanupAttempt:
    previous_observation: dict[str, Any]
    pending_process_count: int


def validate_cleanup_attempt_token(value: object) -> CleanupAttempt:
    if not isinstance(value, CleanupAttempt):
        raise ValueError("cleanup attempt token type is invalid")
    if (
        type(value.attempt_id) is not str
        or len(value.attempt_id) != 32
        or any(ch not in "0123456789abcdef" for ch in value.attempt_id)
        or type(value.owner_digest) is not str
        or len(value.owner_digest) != 64
        or any(ch not in "0123456789abcdef" for ch in value.owner_digest)
        or value.previous_observation is not None
        and type(value.previous_observation) is not dict
    ):
        raise ValueError("cleanup attempt token fields are invalid")
    return value


class CleanupOwnerDigest(str):
    """Digest carrying its nonsensitive canonical journal binding until checkpointed."""

    parts: tuple[object, ...]

    def __new__(cls, digest: str, parts: tuple[object, ...]):
        value = str.__new__(cls, digest)
        value.parts = parts
        return value


def cleanup_owner_digest(*parts: object) -> CleanupOwnerDigest:
    """Bind helper evidence to one explicitly supplied execution/phase tuple."""
    encoded = json.dumps(parts, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return CleanupOwnerDigest(hashlib.sha256(encoded).hexdigest(), tuple(parts))


def recompute_cleanup_owner_digest(parts: object) -> str | None:
    if type(parts) is not list:
        return None
    try:
        encoded = json.dumps(parts, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, UnicodeError):
        return None
    return hashlib.sha256(encoded).hexdigest()


def terminal_payload(outcome: str, reason: str | None = None) -> dict[str, object | None]:
    if outcome in {"success", "commit_pending"}:
        return {"outcome": "settled", "exit_code": None, "reason": None}
    text = (reason or outcome).strip()[:_MAX_REASON_LENGTH] or outcome
    return {
        "outcome": "cancelled" if outcome == "cancelled" else "failed",
        "exit_code": None,
        "reason": text,
    }


def _derive_v2(observation: dict[str, Any]) -> None:
    attempts = observation.get("attempts")
    if type(attempts) is not list:
        raise ValueError("invalid cleanup attempts")
    counted = [attempt for attempt in attempts if attempt.get("state") != "prelaunch_rejected"]
    complete = [attempt for attempt in counted if attempt.get("state") == "complete"]
    supervisors = {attempt.get("supervisor_id") for attempt in complete}
    observation.update(
        process_count=len(counted),
        confirmed_count=len(complete),
        confirmed_empty=bool(counted) and len(complete) == len(counted) and all(
            attempt.get("processes_remaining") == 0 and attempt.get("reaped") is True
            for attempt in complete
        ),
        pipes_drained=all(attempt.get("pipes_drained") is True for attempt in counted),
        supervisor_id=(next(iter(supervisors)) if len(supervisors) == 1 else None),
    )


def begin_cleanup_observation(
    runtime_observation: dict[str, Any],
    checkpoint: Callable[..., None] | None = None,
    *,
    owner_digest: str | None = None,
    allow_legacy_aggregate: bool = False,
) -> CleanupAttempt | LegacyCleanupAttempt | None:
    existing = runtime_observation.get("cleanup_observation")
    previous = copy.deepcopy(existing) if isinstance(existing, dict) else None
    # A count-only legacy observation cannot authorize a supervised launch: it
    # has no execution-bound attempt identity. Recovery callers quarantine it
    # before reaching this function; retain this guard for direct callers.
    if isinstance(existing, dict) and existing.get("version") != 2:
        if not allow_legacy_aggregate:
            if checkpoint is not None:
                checkpoint(cleanup_observation=copy.deepcopy(existing), cleanup_payload=None,
                           cleanup_confirmed=False)
            raise LegacyCleanupObservationError("legacy cleanup observation is unresolved")
        process_count = existing.get("process_count")
        if type(process_count) is not int or process_count < 0:
            raise LegacyCleanupObservationError("legacy cleanup observation is invalid")
        existing["process_count"] = process_count + 1
        if checkpoint is not None:
            checkpoint(
                cleanup_observation=copy.deepcopy(existing),
                cleanup_payload=None,
                cleanup_confirmed=False,
            )
        return LegacyCleanupAttempt(previous or {}, process_count + 1)
    digest = owner_digest or ("0" * 64)
    if len(digest) != 64 or any(character not in "0123456789abcdef" for character in digest):
        raise ValueError("invalid cleanup owner digest")
    owner_parts = list(owner_digest.parts) if isinstance(owner_digest, CleanupOwnerDigest) else None
    attempt = CleanupAttempt(uuid.uuid4().hex, str(digest), previous)
    observation = existing if isinstance(existing, dict) else {
        "version": 2,
        "attempts": [],
    }
    observation.setdefault("attempts", []).append({
        "attempt_id": attempt.attempt_id,
        "owner_digest": attempt.owner_digest,
        "owner_parts": owner_parts,
        "state": "pending",
        "supervisor_id": None,
        "processes_remaining": None,
        "reaped": False,
        "pipes_drained": False,
        "evidence_sha256": None,
    })
    _derive_v2(observation)
    runtime_observation["cleanup_observation"] = observation
    if checkpoint is not None:
        checkpoint(cleanup_observation=copy.deepcopy(observation), cleanup_payload=None,
                   cleanup_confirmed=False)
    return attempt


def rollback_rejected_cleanup_attempt(
    runtime_observation: dict[str, Any],
    attempt_or_previous: CleanupAttempt | LegacyCleanupAttempt | None,
    checkpoint: Callable[..., None] | None = None,
) -> None:
    """Undo only an attempt whose trusted launch gate proved no target was released."""
    observation = runtime_observation.get("cleanup_observation")
    if isinstance(attempt_or_previous, CleanupAttempt) and isinstance(observation, dict) \
            and observation.get("version") == 2:
        attempts = observation.get("attempts")
        if type(attempts) is not list:
            raise ValueError("invalid cleanup attempts")
        matches = [
            item for item in attempts
            if (
                item.get("attempt_id"), item.get("owner_digest")
            ) == (attempt_or_previous.attempt_id, attempt_or_previous.owner_digest)
        ]
        if len(matches) != 1 or matches[0].get("state") != "pending":
            raise ValueError("cleanup attempt is not an exact pending attempt")
        attempts.remove(matches[0])
        if attempts:
            _derive_v2(observation)
            restored: dict[str, Any] | None = observation
        else:
            runtime_observation.pop("cleanup_observation", None)
            restored = None
    elif isinstance(attempt_or_previous, LegacyCleanupAttempt):
        restored = copy.deepcopy(attempt_or_previous.previous_observation)
        runtime_observation["cleanup_observation"] = restored
    else:
        # No launch token means no attempt was added.
        restored = copy.deepcopy(observation) if isinstance(observation, dict) else None
    if checkpoint is not None:
        checkpoint(
            cleanup_observation=copy.deepcopy(restored),
            cleanup_payload=cleanup_payload(restored),
            cleanup_confirmed=False,
        )


def record_cleanup_observation(
    runtime_observation: dict[str, Any],
    process,
    *,
    attempt: CleanupAttempt | LegacyCleanupAttempt | None = None,
    attempt_recorded: bool = False,
    checkpoint: Callable[..., None] | None = None,
) -> None:
    if not attempt_recorded and attempt is None:
        created = begin_cleanup_observation(runtime_observation, checkpoint)
        attempt = created if isinstance(created, CleanupAttempt) else None
    observation = runtime_observation["cleanup_observation"]
    if observation.get("version") == 2:
        attempts = observation.get("attempts")
        if type(attempts) is not list:
            raise ValueError("invalid cleanup attempts")
        if attempt_recorded and attempt is None:
            raise ValueError("recorded cleanup attempt requires its exact token")
        if attempt is not None:
            matches = [
                item for item in attempts
                if (
                    item.get("attempt_id"), item.get("owner_digest")
                ) == (attempt.attempt_id, attempt.owner_digest)
            ]
        else:
            matches = [item for item in attempts if item.get("state") == "pending"]
            matches = matches[-1:] if matches else []
        if len(matches) != 1 or matches[0].get("state") != "pending":
            raise ValueError("cleanup result does not match one pending attempt")
        entry = matches[0]
        supervisor_id = getattr(process, "cleanup_supervisor_id", None)
        trusted = (
            supervisor_id in TRUSTED_CLEANUP_SUPERVISORS
            and process.processes_remaining == 0 and process.reaped is True
        )
        evidence_sha256 = getattr(process, "cleanup_evidence_sha256", None)
        if trusted and supervisor_id == LINUX_CLEANUP_SUPERVISOR and not (
            type(evidence_sha256) is str
            and len(evidence_sha256) == 64
            and all(character in "0123456789abcdef" for character in evidence_sha256)
        ):
            trusted = False
        entry.update(
            state="complete" if trusted else "observed",
            supervisor_id=supervisor_id if trusted else None,
            processes_remaining=0 if trusted else None,
            reaped=bool(trusted),
            pipes_drained=bool(process.pipes_drained),
            evidence_sha256=evidence_sha256 if trusted else None,
        )
        _derive_v2(observation)
    else:
        if not isinstance(attempt, LegacyCleanupAttempt):
            raise ValueError("legacy cleanup result lacks aggregate launch accounting")
        observation["confirmed_count"] = int(observation.get("confirmed_count") or 0) + 1
        supervisor_id = getattr(process, "cleanup_supervisor_id", None)
        prior_supervisor = observation.get("supervisor_id")
        if prior_supervisor is None and supervisor_id == WINDOWS_JOB_CLEANUP_SUPERVISOR:
            observation["supervisor_id"] = supervisor_id
        trusted = (
            supervisor_id == WINDOWS_JOB_CLEANUP_SUPERVISOR
            and observation.get("supervisor_id") == supervisor_id
            and process.processes_remaining == 0
            and process.reaped is True
        )
        observation["confirmed_empty"] = bool(observation.get("confirmed_empty")) and trusted
        observation["pipes_drained"] = bool(observation.get("pipes_drained")) and bool(
            process.pipes_drained
        )
    if checkpoint is not None:
        checkpoint(cleanup_observation=copy.deepcopy(observation))


def validate_cleanup_observation(observation: object) -> None:
    if type(observation) is not dict:
        raise ValueError("invalid cleanup observation")
    version = observation.get("version", 1)
    if type(version) is not int or version not in (1, 2):
        raise ValueError("invalid cleanup observation version")
    if version == 1:
        required = {
            "process_count", "confirmed_count", "confirmed_empty",
            "pipes_drained", "supervisor_id",
        }
        if not required <= set(observation):
            raise ValueError("invalid legacy cleanup observation")
        return
    if set(observation) != {
        "version", "attempts", "process_count", "confirmed_count",
        "confirmed_empty", "pipes_drained", "supervisor_id",
    } or type(observation.get("attempts")) is not list:
        raise ValueError("invalid cleanup observation")
    if not observation["attempts"]:
        raise ValueError("cleanup observation has no attempts")
    if (type(observation["process_count"]) is not int or type(observation["confirmed_count"]) is not int
            or type(observation["confirmed_empty"]) is not bool or type(observation["pipes_drained"]) is not bool):
        raise ValueError("invalid cleanup observation aggregates")
    attempt_ids: set[str] = set()
    for entry in observation["attempts"]:
        if type(entry) is not dict or set(entry) != {
            "attempt_id", "owner_digest", "owner_parts", "state", "supervisor_id",
            "processes_remaining", "reaped", "pipes_drained", "evidence_sha256",
        }:
            raise ValueError("invalid cleanup attempt")
        attempt_id = entry["attempt_id"]
        if type(attempt_id) is not str or len(attempt_id) != 32 \
                or any(character not in "0123456789abcdef" for character in attempt_id):
            raise ValueError("invalid cleanup attempt id")
        if attempt_id in attempt_ids:
            raise ValueError("duplicate cleanup attempt id")
        attempt_ids.add(attempt_id)
        owner_digest = entry["owner_digest"]
        if type(owner_digest) is not str or len(owner_digest) != 64 \
                or any(character not in "0123456789abcdef" for character in owner_digest):
            raise ValueError("invalid cleanup owner digest")
        owner_parts = entry["owner_parts"]
        if owner_parts is not None:
            if recompute_cleanup_owner_digest(owner_parts) != owner_digest:
                raise ValueError("cleanup owner binding mismatch")
        if type(entry["reaped"]) is not bool or type(entry["pipes_drained"]) is not bool:
            raise ValueError("invalid cleanup attempt booleans")
        digest = entry["evidence_sha256"]
        if digest is not None and (
            type(digest) is not str or len(digest) != 64
            or any(character not in "0123456789abcdef" for character in digest)
        ):
            raise ValueError("invalid cleanup evidence digest")
        state = entry["state"]
        supervisor = entry["supervisor_id"]
        remaining = entry["processes_remaining"]
        if type(state) is not str:
            raise ValueError("invalid cleanup attempt state")
        if state in {"pending", "observed"}:
            if supervisor is not None or remaining is not None or entry["reaped"] is not False \
                    or digest is not None:
                raise ValueError("contradictory incomplete cleanup attempt")
        elif state == "complete":
            if type(supervisor) is not str or supervisor not in TRUSTED_CLEANUP_SUPERVISORS \
                    or remaining != 0 or type(remaining) is not int \
                    or entry["reaped"] is not True:
                raise ValueError("contradictory complete cleanup attempt")
            if supervisor == LINUX_CLEANUP_SUPERVISOR and digest is None:
                raise ValueError("Linux cleanup evidence digest is required")
            if supervisor == WINDOWS_JOB_CLEANUP_SUPERVISOR and digest is not None:
                raise ValueError("unexpected Windows cleanup evidence digest")
            if supervisor == DISPATCHER_LOCAL_REAP_SUPERVISOR and digest is not None:
                raise ValueError("unexpected dispatcher local reap evidence digest")
        else:
            raise ValueError("invalid cleanup attempt state")
    derived = copy.deepcopy(observation)
    _derive_v2(derived)
    for field in (
        "process_count", "confirmed_count", "confirmed_empty",
        "pipes_drained", "supervisor_id",
    ):
        if derived[field] != observation[field]:
            raise ValueError("cleanup observation aggregate mismatch")


def cleanup_payload(observation: dict[str, Any] | None) -> dict[str, object] | None:
    if type(observation) is not dict:
        return None
    if observation.get("version") == 2:
        try:
            validate_cleanup_observation(observation)
        except (AttributeError, TypeError, ValueError, RecursionError):
            return None
        supervisor = observation.get("supervisor_id")
        if (
            observation.get("process_count", 0) < 1
            or observation.get("confirmed_count") != observation.get("process_count")
            or observation.get("confirmed_empty") is not True
            or supervisor not in TRUSTED_CLEANUP_SUPERVISORS
        ):
            return None
        return {
            "supervisor_id": supervisor,
            "processes_remaining": 0,
            "reaped": True,
            "pipes_drained": bool(observation.get("pipes_drained")),
            "note": TRUSTED_CLEANUP_SUPERVISORS[supervisor],
        }
    process_count = observation.get("process_count")
    if (
        type(process_count) is not int or process_count < 1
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
        "note": TRUSTED_CLEANUP_SUPERVISORS[WINDOWS_JOB_CLEANUP_SUPERVISOR],
    }


def reconcile_linux_cleanup_observation(observation: dict[str, Any], store) -> bool:
    """Import only exact attempt/owner-bound final helper records."""
    try:
        validate_cleanup_observation(observation)
    except (TypeError, ValueError):
        return False
    if observation.get("version") != 2:
        return False
    changed = False
    attempts = observation["attempts"]
    for entry in list(attempts):
        if type(entry) is not dict or entry.get("state") not in {"pending", "observed"}:
            continue
        try:
            spec = store.spec(entry["attempt_id"], entry["owner_digest"], 1.0)
            from cairn.dispatcher.runtime.linux_supervisor import LinuxCompletionRecord
            record = LinuxCompletionRecord.load_strict(
                spec.record_path,
                expected_attempt_id=entry["attempt_id"],
                expected_owner_digest=entry["owner_digest"],
                expected_evidence_sha256=entry.get("evidence_sha256"),
            )
        except (KeyError, TypeError, ValueError, RecursionError):
            continue
        if record.state == "prelaunch_rejected":
            # Only the live caller holding the exact CleanupAttempt token may roll
            # back a rejected launch. Restart reconciliation never deletes attempts.
            continue
        elif record.proves_empty():
            entry.update(
                state="complete", supervisor_id=record.supervisor_id,
                processes_remaining=0, reaped=True,
                evidence_sha256=record.evidence_sha256,
            )
            changed = True
    if changed:
        _derive_v2(observation)
        validate_cleanup_observation(observation)
    return changed


def runtime_terminal_checkpoint(
    runtime_seq: int,
    payload: dict[str, object | None],
    post_event_status: str,
    task_outcome: str,
) -> dict[str, Any]:
    return {
        "status": "runtime_event_pending",
        "runtime_event": {"runtime_seq": runtime_seq + 1, "type": "runtime_terminal", "payload": payload},
        "post_event_status": post_event_status,
        "runtime_event_outcome": task_outcome,
        "runtime_delivery_blocked": False,
        "retry_after": 0,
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
        checkpoint(**runtime_terminal_checkpoint(record["runtime_seq"], payload, post_event_status, task_outcome))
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
        # A failed delivery must not erase the quarantine that the event records.
        reason = record.get("reason")
        quarantine = record["post_event_status"] == "needs_attention" and reason == event["payload"].get("reason")
        checkpoint(
            status="needs_attention",
            reason=reason if quarantine and reason else "runtime_event_rejected",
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
    *,
    linux_store=None,
    cleanup_grant=None,
    cleanup_grant_reserved: bool = False,
) -> ApiResult:
    from cairn.dispatcher.runtime.cleanup_recovery import (
        has_execute_terminal_predecessor,
        is_linux_cleanup_payload,
        verified_cleanup_payload,
    )

    if (
        cleanup_grant is not None
        and not cleanup_grant_reserved
        and not cleanup_grant.reserve()
    ):
        return ApiResult(0, text="cleanup scan grant already consumed", uncertain=True)
    if cleanup_grant is not None and (
        not is_linux_cleanup_payload(payload)
        or type(record.get("cleanup_event")) is not dict
        or not is_linux_cleanup_payload(record["cleanup_event"].get("payload"))
    ):
        return ApiResult(0, text="cleanup evidence unavailable", uncertain=True)
    if not record.get("runtime_terminal_recorded") or record.get("cleanup_confirmed"):
        raise ValueError("cleanup confirmation requires one recorded terminal event")
    key = record.get("cleanup_event_key")
    if not isinstance(key, str) or not key:
        raise ValueError("cleanup event key is missing")
    guarded_requested = is_linux_cleanup_payload(payload)
    if guarded_requested and cleanup_grant is None:
        return ApiResult(0, text="cleanup scan grant required", uncertain=True)
    if record.get("status") != "cleanup_event_pending":
        if guarded_requested:
            # Linux sequence 2 is frozen by the scanner and can never be
            # materialized inline by a sender.
            return ApiResult(0, text="cleanup scan grant required", uncertain=True)
        if verified_cleanup_payload(record, "execute", linux_store, payload) is None:
            return ApiResult(0, text="cleanup evidence unavailable", uncertain=True)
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

    guarded_linux_send = is_linux_cleanup_payload(event["payload"])

    def persist(**updates) -> bool:
        if guarded_linux_send:
            updated = {**record, **updates}
            if not cleanup_grant.save_if_current(updated):
                return False
            record.update(updates)
            return True
        checkpoint(**updates)
        return True

    if (verified_cleanup_payload(record, "execute", linux_store, event["payload"]) is None
            or (guarded_linux_send and (
                cleanup_grant is None
                or project_id != record.get("project_id")
                or (identity.execution_id, identity.project_epoch, identity.generation) != (
                    record.get("execution_id"), record.get("project_epoch"), record.get("generation"),
                )
            ))):
        return ApiResult(0, text="cleanup evidence unavailable", uncertain=True)
    if guarded_linux_send and not has_execute_terminal_predecessor(record):
        return ApiResult(0, text="cleanup evidence unavailable", uncertain=True)

    try:
        if guarded_linux_send and not cleanup_grant.revalidate(record):
            return ApiResult(0, text="cleanup evidence unavailable", uncertain=True)
        try:
            result = client.record_runtime_event(
                project_id,
                identity,
                event["runtime_seq"],
                event["type"],
                event["payload"],
                key,
                **({"single_attempt": True} if guarded_linux_send else {}),
            )
        except Exception:
            if not guarded_linux_send:
                raise
            persist(
                status="cleanup_event_pending",
                retry_after=time.time() + 5,
            )
            return ApiResult(0, text="cleanup delivery uncertain", uncertain=True)
        if result.ok:
            persist(
                status=record["cleanup_post_event_status"],
                runtime_seq=event["runtime_seq"],
                cleanup_confirmed=True,
                cleanup_delivery_blocked=False,
                retry_after=0,
                last_cleanup_event_status=result.status_code,
            )
        elif (
            result.status_code == 0 or result.uncertain or result.status_code >= 500
            or result.status_code == 409
            and type(result.data) is dict
            and result.data.get("detail") in {
                "CLEANUP_EXECUTION_ACTIVE", "Runtime lifecycle event conflict",
            }
        ):
            persist(
                status="cleanup_event_pending",
                retry_after=time.time() + 5,
                last_cleanup_event_status=result.status_code,
            )
        else:
            persist(
                status="needs_attention",
                reason="cleanup_event_rejected",
                cleanup_delivery_blocked=True,
                retry_after=0,
                last_cleanup_event_status=result.status_code,
            )
        return result
    finally:
        if guarded_linux_send:
            cleanup_grant.release_send_boundary()


def report_cleanup_confirmed_best_effort(
    client: CairnClient,
    project_id: str,
    identity: ExecuteIdentity,
    cleanup_event_key: str,
    payload: dict[str, object],
) -> None:
    """Report cleanup once; transport failure never creates a local gate."""
    try:
        result = client.record_runtime_event(
            project_id,
            identity,
            2,
            "cleanup_confirmed",
            payload,
            cleanup_event_key,
            single_attempt=True,
        )
    except Exception:
        LOG.exception(
            "cleanup confirmation send failed without durable recovery "
            "project=%s execution=%s",
            project_id,
            identity.execution_id,
        )
        return
    if not result.ok:
        LOG.warning(
            "cleanup confirmation was not accepted project=%s execution=%s "
            "status=%s uncertain=%s",
            project_id,
            identity.execution_id,
            result.status_code,
            result.uncertain,
        )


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
