from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import sqlite3
import uuid
from typing import Any

from fastapi import HTTPException
from pydantic import ValidationError
import rfc8785

from cairn.server.commands import (
    IdempotencyConflict,
    StoredReceipt,
    canonical_json_bytes,
    canonical_request_hash,
    load_receipt,
    record_receipt,
)
from cairn.server.db import get_conn
from cairn.server.models import DecideClaimRequest, HeartbeatRequest, ProjectDetail, ProjectMeta
from cairn.server.services import (
    build_project_detail,
    check_project_active,
    expire_decide_leases,
    get_decide_timeout,
    project_meta_from_row,
)

_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_MAX_SNAPSHOT_BYTES = 8 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class DecisionCommandResult:
    project: ProjectMeta
    metadata: dict[str, Any]
    replayed: bool


@dataclass(frozen=True, slots=True)
class StoredDecisionSnapshot:
    content: bytes
    metadata: dict[str, Any]


def _now_and_expiry(timeout_seconds: int) -> tuple[str, str]:
    now = datetime.now(timezone.utc)
    return (
        now.strftime(_TIMESTAMP_FORMAT),
        (now + timedelta(seconds=timeout_seconds)).strftime(_TIMESTAMP_FORMAT),
    )


def _idempotency_conflict(exc: IdempotencyConflict) -> HTTPException:
    return HTTPException(
        409,
        {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
    )


def _record_decision_event(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    event_type: str,
    execution_id: str,
    actor_id: str,
    created_at: str,
    payload: dict[str, Any],
) -> int:
    updated = conn.execute(
        "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
        (project_id,),
    )
    if updated.rowcount != 1:
        raise HTTPException(404, "Project not found")
    event_seq = int(
        conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()["event_seq"]
    )
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            project_id,
            event_seq,
            event_type,
            execution_id,
            actor_id,
            created_at,
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        ),
    )
    return event_seq


def build_decision_snapshot(
    conn: sqlite3.Connection, project_row: sqlite3.Row
) -> tuple[bytes, str, ProjectDetail]:
    detail = build_project_detail(conn, project_row["id"], project_row=project_row)
    try:
        content = canonical_json_bytes(detail.model_dump(mode="json", by_alias=True))
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Project snapshot cannot be canonicalized") from exc
    if len(content) > _MAX_SNAPSHOT_BYTES:
        raise HTTPException(413, "Project snapshot exceeds 8 MiB")
    return content, hashlib.sha256(content).hexdigest(), detail


def _metadata_from_execution(row: sqlite3.Row, *, lease_expires_at: str | None = None) -> dict[str, Any]:
    return {
        "execution_id": row["execution_id"],
        "project_epoch": int(row["project_epoch"]),
        "generation": int(row["generation"]),
        "lease_expires_at": lease_expires_at or row["lease_expires_at"],
        "knowledge_revision": int(row["input_knowledge_revision"]),
        "planning_revision": int(row["input_planning_revision"]),
        "event_seq": int(row["input_event_seq"]),
        "snapshot_sha256": row["input_snapshot_sha256"],
    }


def require_owned_decision(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
        "AND kind = 'decide' AND owner_actor = ? AND project_epoch = ? AND generation = ?",
        (execution_id, project_id, owner_actor, project_epoch, generation),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Decision identity is not owned by this host")
    return row


def require_active_decision(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
    worker: str,
    now: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT e.* FROM executions e JOIN projects p ON p.id = e.project_id "
        "WHERE e.execution_id = ? AND e.project_id = ? AND e.kind = 'decide' "
        "AND e.owner_actor = ? AND e.worker = ? "
        "AND e.project_epoch = ? AND p.project_epoch = ? "
        "AND e.generation = ? AND p.decide_generation = ? "
        "AND p.decide_worker = e.worker "
        "AND e.status IN ('claimed', 'running') AND e.revoked_at IS NULL "
        "AND e.lease_expires_at IS NOT NULL AND e.lease_expires_at > ? "
        "AND p.protocol_mode = 'strict_v1' AND p.status = 'active'",
        (
            execution_id,
            project_id,
            owner_actor,
            worker,
            project_epoch,
            project_epoch,
            generation,
            generation,
            now,
        ),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Decision identity is not current")
    return row


def expire_decision_executions(
    conn: sqlite3.Connection,
    project_id: str | None = None,
    *,
    now: str | None = None,
) -> int:
    now = now or datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    query = (
        "SELECT execution_id, project_id, worker, generation FROM executions "
        "WHERE kind = 'decide' AND status IN ('claimed', 'running') "
        "AND revoked_at IS NULL AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?"
    )
    params: tuple[Any, ...] = (now,)
    if project_id is not None:
        query += " AND project_id = ?"
        params = (now, project_id)
    expired_count = 0
    for execution in conn.execute(query + " ORDER BY rowid", params).fetchall():
        expired = conn.execute(
            "UPDATE executions SET status = 'expired', finished_at = ?, revoked_at = ?, "
            "reason = 'lease_expired' WHERE execution_id = ? AND project_id = ? "
            "AND kind = 'decide' AND status IN ('claimed', 'running') "
            "AND revoked_at IS NULL AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?",
            (now, now, execution["execution_id"], execution["project_id"], now),
        )
        if expired.rowcount != 1:
            continue
        conn.execute(
            "UPDATE projects SET decide_worker = NULL, decide_trigger = NULL, "
            "decide_started_at = NULL, decide_last_heartbeat_at = NULL "
            "WHERE id = ? AND decide_generation = ? AND decide_worker = ?",
            (execution["project_id"], execution["generation"], execution["worker"]),
        )
        _record_decision_event(
            conn,
            project_id=execution["project_id"],
            event_type="decision.expired",
            execution_id=execution["execution_id"],
            actor_id="system:lease-expiry",
            created_at=now,
            payload={"reason": "lease_expired"},
        )
        expired_count += 1
    return expired_count


def _invalid_receipt(command: str) -> HTTPException:
    return HTTPException(409, f"Decision {command} receipt is invalid")


def _parse_timestamp(value: Any, command: str) -> datetime:
    if not isinstance(value, str):
        raise _invalid_receipt(command)
    try:
        parsed = datetime.strptime(value, _TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise _invalid_receipt(command) from exc
    if parsed.strftime(_TIMESTAMP_FORMAT) != value:
        raise _invalid_receipt(command)
    return parsed


def _claim_event(
    conn: sqlite3.Connection, row: sqlite3.Row, command: str
) -> tuple[sqlite3.Row, dict[str, Any]]:
    events = conn.execute(
        "SELECT * FROM events WHERE project_id = ? AND execution_id = ? "
        "AND type = 'decision.claimed' ORDER BY event_seq",
        (row["project_id"], row["execution_id"]),
    ).fetchall()
    if len(events) != 1:
        raise _invalid_receipt(command)
    event = events[0]
    try:
        payload = json.loads(event["payload_json"])
    except (TypeError, json.JSONDecodeError) as exc:
        raise _invalid_receipt(command) from exc
    if not isinstance(payload, dict):
        raise _invalid_receipt(command)
    try:
        expected = {
            "worker": row["worker"],
            "input_knowledge_revision": int(row["input_knowledge_revision"]),
            "input_planning_revision": int(row["input_planning_revision"]),
            "input_event_seq": int(row["input_event_seq"]),
            "snapshot_sha256": row["input_snapshot_sha256"],
        }
    except (TypeError, ValueError) as exc:
        raise _invalid_receipt(command) from exc
    if any(payload.get(key) != value for key, value in expected.items()):
        raise _invalid_receipt(command)
    if event["event_seq"] != row["input_event_seq"] or event["actor_id"] != row["owner_actor"]:
        raise _invalid_receipt(command)
    for key in ("trigger", "request_hash", "submission_key_sha256", "lease_expires_at"):
        if not isinstance(payload.get(key), str):
            raise _invalid_receipt(command)
    return event, payload


def _validate_decision_replay(
    conn: sqlite3.Connection,
    *,
    receipt: StoredReceipt,
    command: str,
    project_id: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
    worker: str,
    execution_id: str | None = None,
    claim_trigger: str | None = None,
) -> tuple[ProjectMeta, dict[str, Any]]:
    expected_execution_id = execution_id or receipt.execution_id
    if (
        receipt.scope_key != f"project:{project_id}"
        or receipt.project_id != project_id
        or receipt.actor_id != actor_id
        or receipt.submission_key != submission_key
        or receipt.request_hash != request_hash
        or receipt.method != "POST"
        or receipt.path != path
        or receipt.status_code != 200
        or receipt.execution_id != expected_execution_id
        or expected_execution_id is None
        or not isinstance(receipt.response_meta, dict)
    ):
        raise _invalid_receipt(command)
    row = conn.execute(
        "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
        "AND kind = 'decide' AND owner_actor = ?",
        (expected_execution_id, project_id, actor_id),
    ).fetchone()
    if row is None or row["worker"] != worker:
        raise _invalid_receipt(command)

    event, claim_payload = _claim_event(conn, row, command)
    metadata = receipt.response_meta
    try:
        immutable = _metadata_from_execution(row)
    except (TypeError, ValueError) as exc:
        raise _invalid_receipt(command) from exc
    for key in (
        "execution_id",
        "project_epoch",
        "generation",
        "knowledge_revision",
        "planning_revision",
        "event_seq",
        "snapshot_sha256",
    ):
        if metadata.get(key) != immutable[key]:
            raise _invalid_receipt(command)
    created_at = _parse_timestamp(receipt.created_at, command)
    lease_expires_at = _parse_timestamp(metadata.get("lease_expires_at"), command)
    if lease_expires_at <= created_at:
        raise _invalid_receipt(command)

    try:
        project = ProjectMeta.model_validate(receipt.response_body)
    except ValidationError as exc:
        raise _invalid_receipt(command) from exc
    if (
        project.id != project_id
        or project.project_epoch != int(row["project_epoch"])
        or project.status != "active"
    ):
        raise _invalid_receipt(command)

    if command == "release":
        stored_lease = _parse_timestamp(row["lease_expires_at"], command)
        if (
            project.decide is not None
            or row["status"] != "cancelled"
            or row["reason"] != "dispatcher_release"
            or lease_expires_at != stored_lease
        ):
            raise _invalid_receipt(command)
        released = conn.execute(
            "SELECT * FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'decision.released' ORDER BY event_seq",
            (project_id, expected_execution_id),
        ).fetchall()
        if (
            len(released) != 1
            or released[0]["actor_id"] != actor_id
            or released[0]["created_at"] != receipt.created_at
        ):
            raise _invalid_receipt(command)
        try:
            release_payload = json.loads(released[0]["payload_json"])
        except (TypeError, json.JSONDecodeError) as exc:
            raise _invalid_receipt(command) from exc
        if release_payload != {"reason": "dispatcher_release"}:
            raise _invalid_receipt(command)
    else:
        expected_decide = {
            "worker": row["worker"],
            "trigger": claim_payload["trigger"],
            "started_at": event["created_at"],
            "last_heartbeat_at": event["created_at"] if command == "claim" else receipt.created_at,
        }
        if project.decide is None or project.decide.model_dump(mode="json") != expected_decide:
            raise _invalid_receipt(command)

    if command == "claim":
        expected_claim = {
            "request_hash": request_hash,
            "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
            "lease_expires_at": metadata["lease_expires_at"],
            "trigger": claim_trigger,
        }
        if any(claim_payload.get(key) != value for key, value in expected_claim.items()):
            raise _invalid_receipt(command)
        if event["created_at"] != receipt.created_at:
            raise _invalid_receipt(command)

    validated_metadata = dict(immutable)
    validated_metadata["lease_expires_at"] = metadata["lease_expires_at"]
    return project, validated_metadata


def claim_decision(
    *,
    project_id: str,
    body: DecideClaimRequest,
    actor_id: str,
    submission_key: str,
) -> DecisionCommandResult:
    path = f"/projects/{project_id}/decisions/claim"
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=body.model_dump(mode="json"),
            identity=None,
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise _idempotency_conflict(exc) from exc
        except (json.JSONDecodeError, TypeError) as exc:
            raise _invalid_receipt("claim") from exc
        if receipt is not None:
            project, metadata = _validate_decision_replay(
                conn,
                receipt=receipt,
                command="claim",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
                worker=body.worker,
                claim_trigger=body.trigger,
            )
            return DecisionCommandResult(project=project, metadata=metadata, replayed=True)

        expire_decision_executions(conn, project_id)
        expire_decide_leases(conn, project_id)
        project = check_project_active(conn, project_id)
        if project["decide_worker"] is not None:
            raise HTTPException(409, "Project already has an active compatibility Decide claim")
        active = conn.execute(
            "SELECT 1 FROM executions WHERE project_id = ? AND kind = 'decide' "
            "AND status IN ('claimed', 'running')",
            (project_id,),
        ).fetchone()
        if active is not None:
            raise HTTPException(409, "Project already has an active automated Decision")

        snapshot, snapshot_sha256, _detail = build_decision_snapshot(conn, project)
        execution_id = str(uuid.uuid4())
        generation = int(project["decide_generation"]) + 1
        input_event_seq = int(project["event_seq"]) + 1
        now, lease_expires_at = _now_and_expiry(get_decide_timeout(conn))
        conn.execute(
            "UPDATE projects SET decide_generation = ?, decide_worker = ?, decide_trigger = ?, "
            "decide_started_at = ?, decide_last_heartbeat_at = ? WHERE id = ?",
            (generation, body.worker, body.trigger, now, now, project_id),
        )
        conn.execute(
            "INSERT INTO executions "
            "(execution_id, project_id, kind, step_id, worker, owner_actor, project_epoch, "
            "generation, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, lease_expires_at, "
            "started_at, cleanup_confirmed) "
            "VALUES (?, ?, 'decide', NULL, ?, ?, ?, ?, 'claimed', ?, ?, ?, ?, ?, ?, NULL, 0)",
            (
                execution_id,
                project_id,
                body.worker,
                actor_id,
                project["project_epoch"],
                generation,
                project["knowledge_revision"],
                project["planning_revision"],
                input_event_seq,
                snapshot.decode("utf-8"),
                snapshot_sha256,
                lease_expires_at,
            ),
        )
        recorded_event_seq = _record_decision_event(
            conn,
            project_id=project_id,
            event_type="decision.claimed",
            execution_id=execution_id,
            actor_id=actor_id,
            created_at=now,
            payload={
                "request_hash": request_hash,
                "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                "lease_expires_at": lease_expires_at,
                "worker": body.worker,
                "trigger": body.trigger,
                "input_knowledge_revision": int(project["knowledge_revision"]),
                "input_planning_revision": int(project["planning_revision"]),
                "input_event_seq": input_event_seq,
                "snapshot_sha256": snapshot_sha256,
            },
        )
        if recorded_event_seq != input_event_seq:
            raise RuntimeError("Decision claim event sequence changed inside transaction")
        execution = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        metadata = _metadata_from_execution(execution)
        updated_project = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        result = project_meta_from_row(updated_project)
        record_receipt(
            conn,
            scope_key=f"project:{project_id}",
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=execution_id,
            status_code=200,
            response_body=result.model_dump(mode="json"),
            response_meta=metadata,
            created_at=now,
        )
        return DecisionCommandResult(project=result, metadata=metadata, replayed=False)


def terminalize_decisions_for_project_completion(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    actor_id: str,
    now: str,
) -> None:
    executions = conn.execute(
        "SELECT * FROM executions WHERE project_id = ? AND kind = 'decide' "
        "AND status IN ('claimed', 'running') ORDER BY rowid",
        (project_id,),
    ).fetchall()
    if not executions:
        conn.execute(
            "UPDATE projects SET decide_worker = NULL, decide_trigger = NULL, "
            "decide_started_at = NULL, decide_last_heartbeat_at = NULL WHERE id = ?",
            (project_id,),
        )
        return
    for execution in executions:
        terminal = conn.execute(
            "UPDATE executions SET status = 'cancelled', finished_at = ?, revoked_at = ?, "
            "reason = 'project_completed' WHERE execution_id = ? AND project_id = ? "
            "AND kind = 'decide' AND status IN ('claimed', 'running')",
            (now, now, execution["execution_id"], project_id),
        )
        if terminal.rowcount != 1:
            continue
        conn.execute(
            "UPDATE projects SET decide_worker = NULL, decide_trigger = NULL, "
            "decide_started_at = NULL, decide_last_heartbeat_at = NULL "
            "WHERE id = ? AND decide_generation = ? AND decide_worker = ?",
            (project_id, execution["generation"], execution["worker"]),
        )
        _record_decision_event(
            conn,
            project_id=project_id,
            event_type="decision.cancelled",
            execution_id=execution["execution_id"],
            actor_id=actor_id,
            created_at=now,
            payload={"reason": "project_completed"},
        )


def get_decision_snapshot(
    *,
    project_id: str,
    execution_id: str,
    header_execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
) -> StoredDecisionSnapshot:
    if header_execution_id != execution_id:
        raise HTTPException(409, "Decision execution header does not match path")
    with get_conn() as conn:
        row = require_owned_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        if row["input_snapshot_json"] is None or row["input_snapshot_sha256"] is None:
            raise HTTPException(409, "Decision snapshot is unavailable")
        return StoredDecisionSnapshot(
            content=row["input_snapshot_json"].encode("utf-8"),
            metadata=_metadata_from_execution(row),
        )


def _decision_command_hash(
    *,
    method: str,
    path: str,
    body: HeartbeatRequest,
    execution_id: str,
    project_epoch: int,
    generation: int,
) -> str:
    try:
        return canonical_request_hash(
            method=method,
            path=path,
            body=body.model_dump(mode="json"),
            identity={
                "execution_id": execution_id,
                "project_epoch": project_epoch,
                "generation": generation,
            },
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc


def heartbeat_decision(
    *,
    project_id: str,
    execution_id: str,
    body: HeartbeatRequest,
    project_epoch: int,
    generation: int,
    actor_id: str,
    submission_key: str,
) -> DecisionCommandResult:
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"
    request_hash = _decision_command_hash(
        method="POST",
        path=path,
        body=body,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
    )
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        require_owned_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise _idempotency_conflict(exc) from exc
        except (json.JSONDecodeError, TypeError) as exc:
            raise _invalid_receipt("heartbeat") from exc
        if receipt is not None:
            project, metadata = _validate_decision_replay(
                conn,
                receipt=receipt,
                command="heartbeat",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
                execution_id=execution_id,
                worker=body.worker,
            )
            return DecisionCommandResult(project=project, metadata=metadata, replayed=True)

        now, lease_expires_at = _now_and_expiry(get_decide_timeout(conn))
        require_active_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            worker=body.worker,
            now=now,
        )
        execution = conn.execute(
            "UPDATE executions SET status = 'running', started_at = COALESCE(started_at, ?), "
            "lease_expires_at = ? WHERE execution_id = ? AND project_id = ? "
            "AND kind = 'decide' AND status IN ('claimed', 'running') "
            "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
            "AND revoked_at IS NULL AND lease_expires_at > ?",
            (
                now,
                lease_expires_at,
                execution_id,
                project_id,
                actor_id,
                project_epoch,
                generation,
                now,
            ),
        )
        display = conn.execute(
            "UPDATE projects SET decide_last_heartbeat_at = ? WHERE id = ? "
            "AND project_epoch = ? AND decide_generation = ? AND decide_worker = ?",
            (now, project_id, project_epoch, generation, body.worker),
        )
        if execution.rowcount != 1 or display.rowcount != 1:
            raise HTTPException(409, "Decision identity is not current")
        row = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        metadata = _metadata_from_execution(row, lease_expires_at=lease_expires_at)
        project = project_meta_from_row(
            conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        )
        record_receipt(
            conn,
            scope_key=f"project:{project_id}",
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=execution_id,
            status_code=200,
            response_body=project.model_dump(mode="json"),
            response_meta=metadata,
            created_at=now,
        )
        return DecisionCommandResult(project=project, metadata=metadata, replayed=False)


def release_decision(
    *,
    project_id: str,
    execution_id: str,
    body: HeartbeatRequest,
    project_epoch: int,
    generation: int,
    actor_id: str,
    submission_key: str,
) -> DecisionCommandResult:
    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    request_hash = _decision_command_hash(
        method="POST",
        path=path,
        body=body,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
    )
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        require_owned_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise _idempotency_conflict(exc) from exc
        except (json.JSONDecodeError, TypeError) as exc:
            raise _invalid_receipt("release") from exc
        if receipt is not None:
            project, metadata = _validate_decision_replay(
                conn,
                receipt=receipt,
                command="release",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
                execution_id=execution_id,
                worker=body.worker,
            )
            return DecisionCommandResult(project=project, metadata=metadata, replayed=True)

        now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
        current = require_active_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            worker=body.worker,
            now=now,
        )
        terminal = conn.execute(
            "UPDATE executions SET status = 'cancelled', finished_at = ?, revoked_at = ?, "
            "reason = 'dispatcher_release' WHERE execution_id = ? AND project_id = ? "
            "AND kind = 'decide' AND owner_actor = ? AND project_epoch = ? AND generation = ? "
            "AND status IN ('claimed', 'running') AND revoked_at IS NULL",
            (
                now,
                now,
                execution_id,
                project_id,
                actor_id,
                project_epoch,
                generation,
            ),
        )
        display = conn.execute(
            "UPDATE projects SET decide_worker = NULL, decide_trigger = NULL, "
            "decide_started_at = NULL, decide_last_heartbeat_at = NULL "
            "WHERE id = ? AND project_epoch = ? AND decide_generation = ? AND decide_worker = ?",
            (project_id, project_epoch, generation, body.worker),
        )
        if terminal.rowcount != 1 or display.rowcount != 1:
            raise HTTPException(409, "Decision identity is not current")
        _record_decision_event(
            conn,
            project_id=project_id,
            event_type="decision.released",
            execution_id=execution_id,
            actor_id=actor_id,
            created_at=now,
            payload={"reason": "dispatcher_release"},
        )
        metadata = _metadata_from_execution(current)
        project = project_meta_from_row(
            conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        )
        record_receipt(
            conn,
            scope_key=f"project:{project_id}",
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=execution_id,
            status_code=200,
            response_body=project.model_dump(mode="json"),
            response_meta=metadata,
            created_at=now,
        )
        return DecisionCommandResult(project=project, metadata=metadata, replayed=False)
