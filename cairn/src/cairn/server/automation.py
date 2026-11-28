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
from cairn.server.models import (
    DecideClaimRequest,
    DecisionState,
    HeartbeatRequest,
    PlanCommit,
    PlanDeltaRequest,
    PlanStepUpdate,
    PlanSubGoalCreate,
    PlanSubGoalDelete,
    PlanTerminalLimitation,
    ProjectDetail,
    ProjectMeta,
)
from cairn.server.services import (
    build_project_detail,
    check_project_active,
    expire_decide_leases,
    get_decide_timeout,
    next_goal_id,
    next_step_id,
    project_meta_from_row,
    utcnow,
)

_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_MAX_SNAPSHOT_BYTES = 8 * 1024 * 1024
_MAX_PLAN_BODY_BYTES = 1024 * 1024
_MAX_DECISION_EVENT_PAYLOAD_BYTES = 16 * 1024
_CREATED_MAP_SAMPLE_LIMIT = 16


@dataclass(frozen=True, slots=True)
class DecisionCommandResult:
    project: ProjectMeta
    metadata: dict[str, Any]
    replayed: bool


@dataclass(frozen=True, slots=True)
class StoredDecisionSnapshot:
    content: bytes
    metadata: dict[str, Any]


@dataclass(frozen=True, slots=True)
class PlanCommitResult:
    commit: PlanCommit
    metadata: dict[str, Any]
    replayed: bool


def get_decision_state(
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
) -> DecisionState:
    """Return exact stored authority state after materializing elapsed expiry."""
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        now = utcnow()
        expire_decision_executions(
            conn, project_id, execution_id=execution_id, now=now,
        )
        row = conn.execute(
            "SELECT e.*, p.status AS project_status, p.project_epoch AS current_project_epoch, "
            "p.decide_generation, p.decide_worker FROM executions e "
            "JOIN projects p ON p.id = e.project_id "
            "WHERE e.execution_id = ? AND e.project_id = ? AND e.kind = 'decide' "
            "AND e.owner_actor = ? AND e.project_epoch = ? AND e.generation = ?",
            (execution_id, project_id, actor_id, project_epoch, generation),
        ).fetchone()
        if row is None:
            raise HTTPException(
                409,
                {"code": "UNRESOLVED_DECISION_AUTHORITY", "message": "Decision identity is not owned by this host"},
            )
        current = bool(
            row["project_status"] == "active"
            and row["current_project_epoch"] == project_epoch
            and row["decide_generation"] == generation
            and row["decide_worker"] == row["worker"]
            and row["status"] in {"claimed", "running"}
            and row["revoked_at"] is None
            and row["lease_expires_at"] is not None
            and row["lease_expires_at"] > now
        )
        return DecisionState(
            project_id=project_id,
            execution_id=execution_id,
            owner_actor=actor_id,
            project_epoch=project_epoch,
            generation=generation,
            status=row["status"],
            reason=row["reason"],
            lease_expires_at=row["lease_expires_at"],
            current=current,
            project_status=row["project_status"],
        )


def _apply_error(status_code: int, code: str, message: str) -> HTTPException:
    return HTTPException(status_code, {"code": code, "message": message[:512]})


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
    payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    try:
        canonical_payload = canonical_json_bytes(payload)
    except rfc8785.CanonicalizationError as exc:
        raise RuntimeError("Decision event payload is not canonicalizable") from exc
    if max(len(payload_json.encode("utf-8")), len(canonical_payload)) > _MAX_DECISION_EVENT_PAYLOAD_BYTES:
        raise RuntimeError("Decision event payload exceeds 16 KiB")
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
            payload_json,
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
    execution_id: str | None = None,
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
        params += (project_id,)
    if execution_id is not None:
        query += " AND execution_id = ?"
        params += (execution_id,)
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


def _decision_basis_from_execution(row: sqlite3.Row) -> dict[str, Any]:
    try:
        return {
            "snapshot_sha256": row["input_snapshot_sha256"],
            "knowledge_revision": int(row["input_knowledge_revision"]),
            "planning_revision": int(row["input_planning_revision"]),
            "event_seq": int(row["input_event_seq"]),
        }
    except (TypeError, ValueError) as exc:
        raise HTTPException(409, "Decision input is invalid") from exc


def _created_map_metadata(created: dict[str, str]) -> dict[str, Any]:
    return {
        "total_count": len(created),
        "sample": [
            {
                "client_key_sha256": hashlib.sha256(key.encode("utf-8")).hexdigest(),
                "id": created[key],
            }
            for key in sorted(created)[:_CREATED_MAP_SAMPLE_LIMIT]
        ],
    }


def _plan_event_payload(
    *,
    execution_id: str,
    outcome: str,
    result_kind: str,
    basis: dict[str, Any],
    created_steps: dict[str, str],
    created_goals: dict[str, str],
    request_hash: str,
    submission_key_sha256: str,
    response_sha256: str,
) -> dict[str, Any]:
    return {
        "execution_id": execution_id,
        "outcome": outcome,
        "result_kind": result_kind,
        "input_basis": basis,
        "request_hash": request_hash,
        "submission_key_sha256": submission_key_sha256,
        "response_sha256": response_sha256,
        "created_steps": _created_map_metadata(created_steps),
        "created_goals": _created_map_metadata(created_goals),
    }


def _parse_stored_snapshot(row: sqlite3.Row) -> ProjectDetail:
    snapshot_json = row["input_snapshot_json"]
    snapshot_sha256 = row["input_snapshot_sha256"]
    if not isinstance(snapshot_json, str) or not isinstance(snapshot_sha256, str):
        raise HTTPException(409, "Decision snapshot is unavailable")
    content = snapshot_json.encode("utf-8")
    if hashlib.sha256(content).hexdigest() != snapshot_sha256:
        raise HTTPException(409, "Decision snapshot digest is invalid")
    try:
        snapshot = ProjectDetail.model_validate_json(content, strict=True)
        if canonical_json_bytes(snapshot.model_dump(mode="json", by_alias=True)) != content:
            raise HTTPException(409, "Decision snapshot bytes are not canonical")
    except (ValidationError, rfc8785.CanonicalizationError) as exc:
        raise HTTPException(409, "Decision snapshot is invalid") from exc
    return snapshot


def validate_plan_delta(
    snapshot: ProjectDetail,
    delta: PlanDeltaRequest,
    *,
    quarantined_step_ids: set[str] | None = None,
) -> str:
    """Validate graph authority against the snapshot and current Step quarantine state."""
    quarantined_step_ids = quarantined_step_ids or set()
    facts = {fact.id for fact in snapshot.facts}
    goals = {goal.id: goal for goal in snapshot.goals}
    steps = {step.id: step for step in snapshot.steps}

    for proposed in delta.steps:
        missing = [fact_id for fact_id in proposed.from_ if fact_id not in facts]
        if missing:
            raise HTTPException(409, f"Step source Fact {missing[0]} is not in the Decision snapshot")
        if proposed.goal_id is not None:
            goal = goals.get(proposed.goal_id)
            if goal is None or goal.status != "active":
                raise HTTPException(409, f"Step target Goal {proposed.goal_id} is not active in the Decision snapshot")

    for update in delta.step_updates:
        step = steps.get(update.id)
        if (
            step is None
            or step.to is not None
            or step.concluded_at is not None
            or step.abandoned
            or step.worker is not None
        ):
            raise HTTPException(409, f"Step {update.id} is not snapshot-open and unclaimed")
        if update.priority is not None and update.priority == step.priority:
            raise HTTPException(409, f"Step {update.id} priority is unchanged")

    deleted_goal_ids: set[str] = set()
    for change in delta.sub_goals:
        if isinstance(change, PlanSubGoalCreate):
            parent = goals.get(change.parent_goal_id)
            if parent is None or parent.status != "active":
                raise HTTPException(409, f"Parent Goal {change.parent_goal_id} is not active in the Decision snapshot")
        else:
            goal = goals.get(change.id)
            if goal is None or goal.status != "active" or goal.parent_goal_id is None:
                raise HTTPException(409, f"Goal {change.id} is not an active snapshot sub-goal")
            if any(candidate.parent_goal_id == change.id for candidate in snapshot.goals):
                raise HTTPException(409, f"Goal {change.id} has a snapshot child")
            if any(step.goal_id == change.id for step in snapshot.steps):
                raise HTTPException(409, f"Goal {change.id} has a snapshot Step reference")
            deleted_goal_ids.add(change.id)

    for proposed in delta.steps:
        if proposed.goal_id in deleted_goal_ids:
            raise HTTPException(409, "A new Step cannot target a Goal deleted by the same delta")
    for change in delta.sub_goals:
        if isinstance(change, PlanSubGoalCreate) and change.parent_goal_id in deleted_goal_ids:
            raise HTTPException(409, "A new sub-goal cannot target a Goal deleted by the same delta")

    if delta.completion is not None:
        goal = goals.get(delta.completion.goal_id)
        if goal is None or goal.status != "active":
            raise HTTPException(409, "Completion Goal is not active in the Decision snapshot")
        missing = [fact_id for fact_id in delta.completion.from_ if fact_id not in facts]
        if missing:
            raise HTTPException(409, f"Completion Fact {missing[0]} is not in the Decision snapshot")
        return "completion"

    useful_steps = {
        step.id
        for step in snapshot.steps
        if (
            step.to is None
            and step.concluded_at is None
            and not step.abandoned
            and step.id not in quarantined_step_ids
        )
    }
    for update in delta.step_updates:
        if update.action == "abandon":
            useful_steps.discard(update.id)
    useful_count = len(useful_steps) + len(delta.steps)

    if delta.no_op is not None:
        if delta.no_op.kind == "work_remains":
            if useful_count == 0:
                raise HTTPException(409, "work_remains requires an existing useful open Step")
            return "work_remains"
        return "terminal_limitation"

    if useful_count == 0:
        raise HTTPException(409, "Plan mutations must preserve or create a useful frontier")
    return "mutations"


def _load_apply_execution(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
) -> sqlite3.Row:
    try:
        row = require_owned_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        _decision_basis_from_execution(row)
    except HTTPException as exc:
        raise _apply_error(409, "STALE_DECISION_IDENTITY", "Decision identity is stale") from exc
    return row


def _invalid_apply_receipt() -> HTTPException:
    return _apply_error(409, "INVALID_APPLY_RECEIPT", "Decision apply receipt is invalid")


def _strict_equal(actual: Any, expected: Any) -> bool:
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return set(actual) == set(expected) and all(
            _strict_equal(actual[key], value) for key, value in expected.items()
        )
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(
            _strict_equal(left, right) for left, right in zip(actual, expected, strict=True)
        )
    return actual == expected


def _validate_plan_commit_wire_shape(value: Any) -> None:
    if type(value) is not dict or type(value.get("project")) is not dict:
        raise _invalid_apply_receipt()
    for key in (
        "knowledge_revision",
        "planning_revision",
        "event_seq",
        "acknowledged_knowledge_revision",
        "acknowledged_decision_event_seq",
    ):
        if type(value.get(key)) is not int:
            raise _invalid_apply_receipt()
    project = value["project"]
    if type(project.get("project_epoch")) is not int or type(project.get("bootstrap_enabled")) is not bool:
        raise _invalid_apply_receipt()
    for key in ("id", "title", "status", "created_at"):
        if type(project.get(key)) is not str:
            raise _invalid_apply_receipt()
    decide = project.get("decide")
    if decide is not None:
        if type(decide) is not dict or any(
            type(decide.get(key)) is not str
            for key in ("worker", "trigger", "started_at", "last_heartbeat_at")
        ):
            raise _invalid_apply_receipt()
    for key in ("execution_id", "outcome"):
        if type(value.get(key)) is not str:
            raise _invalid_apply_receipt()
    for key in ("created_steps", "created_goals"):
        mapping = value.get(key)
        if type(mapping) is not dict or any(
            type(client_key) is not str or type(identifier) is not str
            for client_key, identifier in mapping.items()
        ):
            raise _invalid_apply_receipt()


def _validate_apply_replay(
    conn: sqlite3.Connection,
    *,
    receipt: StoredReceipt,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
) -> tuple[PlanCommit, dict[str, Any]]:
    if (
        receipt.scope_key != f"project:{project_id}"
        or receipt.project_id != project_id
        or receipt.actor_id != actor_id
        or receipt.submission_key != submission_key
        or receipt.request_hash != request_hash
        or receipt.method != "POST"
        or receipt.path != path
        or receipt.execution_id != execution_id
        or type(receipt.status_code) is not int
        or receipt.status_code != 200
        or type(receipt.response_meta) is not dict
    ):
        raise _invalid_apply_receipt()
    row = _load_apply_execution(
        conn,
        project_id=project_id,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
        actor_id=actor_id,
    )
    metadata = receipt.response_meta
    _parse_stored_snapshot(row)
    try:
        _validate_plan_commit_wire_shape(receipt.response_body)
        commit = PlanCommit.model_validate(receipt.response_body, strict=True)
        commit_body = commit.model_dump(mode="json", by_alias=True)
        if not _strict_equal(receipt.response_body, commit_body):
            raise _invalid_apply_receipt()
        basis = _decision_basis_from_execution(row)
        immutable = _metadata_from_execution(row)
        response_sha256 = hashlib.sha256(canonical_json_bytes(commit_body)).hexdigest()
    except HTTPException:
        raise
    except (ValidationError, TypeError, ValueError, rfc8785.CanonicalizationError) as exc:
        raise _invalid_apply_receipt() from exc

    outcome = row["outcome"]
    if type(outcome) is not str or outcome not in {"planned", "incomplete"}:
        raise _invalid_apply_receipt()
    event_type = "decision.incomplete" if outcome == "incomplete" else "decision.applied"
    if (
        row["status"] != "succeeded"
        or row["reason"] != event_type
        or row["finished_at"] != receipt.created_at
        or commit.execution_id != execution_id
        or commit.outcome != outcome
        or commit.project.id != project_id
        or commit.project.decide is not None
    ):
        raise _invalid_apply_receipt()

    result_kind = metadata.get("result_kind")
    if type(result_kind) is not str or result_kind not in {
        "mutations", "completion", "work_remains", "terminal_limitation"
    }:
        raise _invalid_apply_receipt()
    applied_event_seq = metadata.get("applied_event_seq")
    continue_event_seq = metadata.get("continue_event_seq")
    completed_goal_id = metadata.get("completed_goal_id")
    if (
        type(applied_event_seq) is not int
        or (continue_event_seq is not None and type(continue_event_seq) is not int)
        or (completed_goal_id is not None and type(completed_goal_id) is not str)
    ):
        raise _invalid_apply_receipt()
    if (outcome == "incomplete") != (result_kind == "terminal_limitation"):
        raise _invalid_apply_receipt()
    expected_planning_revision = basis["planning_revision"] + int(
        result_kind in {"mutations", "completion"}
    )
    if (
        commit.planning_revision != expected_planning_revision
        or commit.knowledge_revision < basis["knowledge_revision"]
        or (result_kind != "mutations" and (commit.created_steps or commit.created_goals))
        or commit.acknowledged_knowledge_revision != basis["knowledge_revision"]
        or commit.acknowledged_decision_event_seq != basis["event_seq"]
    ):
        raise _invalid_apply_receipt()
    if result_kind == "completion":
        if commit.project.status == "completed":
            if commit.project.project_epoch != project_epoch + 1:
                raise _invalid_apply_receipt()
        elif commit.project.status != "active" or commit.project.project_epoch != project_epoch:
            raise _invalid_apply_receipt()
    elif commit.project.status != "active" or commit.project.project_epoch != project_epoch:
        raise _invalid_apply_receipt()

    validated_metadata = {
        **immutable,
        "command": "apply",
        "outcome": outcome,
        "event_type": event_type,
        "result_kind": result_kind,
        "input_basis": basis,
        "applied_event_seq": applied_event_seq,
        "continue_event_seq": continue_event_seq,
        "completed_goal_id": completed_goal_id,
        "created_steps": commit.created_steps,
        "created_goals": commit.created_goals,
        "result_knowledge_revision": commit.knowledge_revision,
        "result_planning_revision": commit.planning_revision,
        "result_event_seq": commit.event_seq,
        "acknowledged_knowledge_revision": commit.acknowledged_knowledge_revision,
        "acknowledged_decision_event_seq": commit.acknowledged_decision_event_seq,
        "result_project": commit.project.model_dump(mode="json"),
        "response_sha256": response_sha256,
    }
    if not _strict_equal(metadata, validated_metadata):
        raise _invalid_apply_receipt()

    applied_events = conn.execute(
        "SELECT * FROM events WHERE project_id = ? AND execution_id = ? "
        "AND type IN ('decision.applied', 'decision.incomplete') ORDER BY event_seq",
        (project_id, execution_id),
    ).fetchall()
    if len(applied_events) != 1:
        raise _invalid_apply_receipt()
    applied = applied_events[0]
    if (
        applied["type"] != event_type
        or applied["event_seq"] != applied_event_seq
        or applied["actor_id"] != actor_id
        or applied["created_at"] != receipt.created_at
    ):
        raise _invalid_apply_receipt()
    try:
        event_payload = json.loads(applied["payload_json"])
    except (TypeError, json.JSONDecodeError) as exc:
        raise _invalid_apply_receipt() from exc
    expected_payload = _plan_event_payload(
        execution_id=execution_id,
        outcome=outcome,
        result_kind=result_kind,
        basis=basis,
        created_steps=commit.created_steps,
        created_goals=commit.created_goals,
        request_hash=request_hash,
        submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
        response_sha256=response_sha256,
    )
    if not _strict_equal(event_payload, expected_payload):
        raise _invalid_apply_receipt()

    continuation = conn.execute(
        "SELECT * FROM events WHERE project_id = ? AND execution_id = ? "
        "AND type = 'decision.continue_required' ORDER BY event_seq",
        (project_id, execution_id),
    ).fetchall()
    expected_result_event_seq = continue_event_seq if continue_event_seq is not None else applied_event_seq
    if commit.event_seq != expected_result_event_seq:
        raise _invalid_apply_receipt()
    if continue_event_seq is None:
        if continuation:
            raise _invalid_apply_receipt()
    elif (
        len(continuation) != 1
        or continuation[0]["event_seq"] != continue_event_seq
        or continuation[0]["actor_id"] != actor_id
        or continuation[0]["created_at"] != receipt.created_at
    ):
        raise _invalid_apply_receipt()
    else:
        try:
            continuation_payload = json.loads(continuation[0]["payload_json"])
        except (TypeError, json.JSONDecodeError) as exc:
            raise _invalid_apply_receipt() from exc
        if not _strict_equal(
            continuation_payload,
            {
                "reason": "active_goals_without_frontier",
                "completed_goal_id": completed_goal_id,
            },
        ):
            raise _invalid_apply_receipt()
    return commit, validated_metadata


def apply_plan_delta(
    *,
    project_id: str,
    execution_id: str,
    body: PlanDeltaRequest,
    project_epoch: int,
    generation: int,
    actor_id: str,
    submission_key: str,
) -> PlanCommitResult:
    path = f"/projects/{project_id}/decisions/{execution_id}/apply"
    body_value = body.model_dump(mode="json", by_alias=True)
    try:
        canonical_body = canonical_json_bytes(body_value)
        if len(canonical_body) > _MAX_PLAN_BODY_BYTES:
            raise _apply_error(413, "INVALID_PLAN_DELTA", "PlanDelta request exceeds 1 MiB")
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=body_value,
            identity={
                "execution_id": execution_id,
                "project_epoch": project_epoch,
                "generation": generation,
                "snapshot_sha256": body.basis.snapshot_sha256,
                "knowledge_revision": body.basis.knowledge_revision,
                "event_seq": body.basis.event_seq,
            },
            expected_planning_revision=body.basis.planning_revision,
            expected_project_epoch=project_epoch,
        )
    except rfc8785.CanonicalizationError as exc:
        raise _apply_error(422, "INVALID_PLAN_DELTA", "Request cannot be canonicalized") from exc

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
            raise _invalid_apply_receipt() from exc
        if receipt is not None:
            commit, metadata = _validate_apply_replay(
                conn,
                receipt=receipt,
                project_id=project_id,
                execution_id=execution_id,
                project_epoch=project_epoch,
                generation=generation,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
            )
            return PlanCommitResult(commit=commit, metadata=metadata, replayed=True)

        execution = _load_apply_execution(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            actor_id=actor_id,
        )
        basis = _decision_basis_from_execution(execution)
        if body.basis.model_dump(mode="json") != basis:
            raise _apply_error(409, "STALE_DECISION_FENCE", "PlanDelta basis does not match the stored Decision input")
        try:
            snapshot = _parse_stored_snapshot(execution)
        except HTTPException as exc:
            raise _apply_error(409, "UNRESOLVED_DECISION_AUTHORITY", "Decision snapshot authority is invalid") from exc
        if snapshot.project.id != project_id or snapshot.project.project_epoch != project_epoch:
            raise _apply_error(409, "STALE_DECISION_FENCE", "Decision snapshot identity is stale")
        quarantined_step_ids = {
            row["id"]
            for row in conn.execute(
                "SELECT id FROM steps WHERE project_id = ? AND reconciliation_required = 1",
                (project_id,),
            ).fetchall()
        }
        try:
            result_kind = validate_plan_delta(
                snapshot,
                body,
                quarantined_step_ids=quarantined_step_ids,
            )
        except HTTPException as exc:
            raise _apply_error(409, "INVALID_PLAN_DELTA", str(exc.detail)) from exc

        now = utcnow()
        try:
            require_active_decision(
                conn,
                project_id=project_id,
                execution_id=execution_id,
                project_epoch=project_epoch,
                generation=generation,
                owner_actor=actor_id,
                worker=execution["worker"],
                now=now,
            )
        except HTTPException as exc:
            raise _apply_error(409, "STALE_DECISION_FENCE", "Decision authority is no longer current") from exc
        advances_planning = result_kind in {"mutations", "completion"}
        project_cas = conn.execute(
            "UPDATE projects SET planning_revision = planning_revision + ?, "
            "acknowledged_knowledge_revision = ?, acknowledged_decision_event_seq = ? "
            "WHERE id = ? AND protocol_mode = 'strict_v1' AND status = 'active' "
            "AND project_epoch = ? AND planning_revision = ? AND decide_generation = ? "
            "AND decide_worker = ?",
            (
                int(advances_planning),
                basis["knowledge_revision"],
                basis["event_seq"],
                project_id,
                project_epoch,
                basis["planning_revision"],
                generation,
                execution["worker"],
            ),
        )
        if project_cas.rowcount != 1:
            raise _apply_error(409, "STALE_DECISION_FENCE", "Decision planning basis is stale")

        created_steps: dict[str, str] = {}
        created_goals: dict[str, str] = {}
        completed_goal_id: str | None = None
        if result_kind == "mutations":
            for proposed in body.steps:
                step_id = next_step_id(conn, project_id)
                created_steps[proposed.client_key] = step_id
                conn.execute(
                    "INSERT INTO steps "
                    "(id, project_id, to_fact_id, description, goal_id, priority, creator, worker, "
                    "last_heartbeat_at, created_at, concluded_at, abandoned) "
                    "VALUES (?, ?, NULL, ?, ?, ?, ?, NULL, NULL, ?, NULL, 0)",
                    (
                        step_id,
                        project_id,
                        proposed.description,
                        proposed.goal_id,
                        proposed.priority,
                        execution["worker"],
                        now,
                    ),
                )
                conn.executemany(
                    "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, ?)",
                    [(step_id, project_id, fact_id) for fact_id in proposed.from_],
                )
            for update in body.step_updates:
                if update.priority is not None:
                    changed = conn.execute(
                        "UPDATE steps SET priority = ? WHERE id = ? AND project_id = ? "
                        "AND to_fact_id IS NULL AND concluded_at IS NULL AND abandoned = 0 "
                        "AND worker IS NULL",
                        (update.priority, update.id, project_id),
                    )
                else:
                    changed = conn.execute(
                        "UPDATE steps SET abandoned = 1 WHERE id = ? AND project_id = ? "
                        "AND to_fact_id IS NULL AND concluded_at IS NULL AND abandoned = 0 "
                        "AND worker IS NULL",
                        (update.id, project_id),
                    )
                if changed.rowcount != 1:
                    raise _apply_error(409, "INVALID_PLAN_DELTA", f"Step {update.id} changed after the Decision snapshot")
            for change in body.sub_goals:
                if isinstance(change, PlanSubGoalCreate):
                    goal_id = next_goal_id(conn, project_id)
                    created_goals[change.client_key] = goal_id
                    conn.execute(
                        "INSERT INTO goals "
                        "(id, project_id, description, parent_goal_id, status, priority, created_at, completed_at) "
                        "VALUES (?, ?, ?, ?, 'active', ?, ?, NULL)",
                        (
                            goal_id,
                            project_id,
                            change.description,
                            change.parent_goal_id,
                            change.priority,
                            now,
                        ),
                    )
                else:
                    deleted = conn.execute(
                        "DELETE FROM goals WHERE id = ? AND project_id = ? AND status = 'active' "
                        "AND parent_goal_id IS NOT NULL "
                        "AND NOT EXISTS (SELECT 1 FROM goals child WHERE child.project_id = ? "
                        "AND child.parent_goal_id = ?) "
                        "AND NOT EXISTS (SELECT 1 FROM steps WHERE steps.project_id = ? "
                        "AND steps.goal_id = ?)",
                        (change.id, project_id, project_id, change.id, project_id, change.id),
                    )
                    if deleted.rowcount != 1:
                        raise _apply_error(409, "INVALID_PLAN_DELTA", f"Goal {change.id} changed after the Decision snapshot")
        elif result_kind == "completion":
            assert body.completion is not None
            completed_goal_id = body.completion.goal_id
            completed = conn.execute(
                "UPDATE goals SET status = 'completed', completed_at = ?, "
                "completion_description = ?, completed_by = ? "
                "WHERE id = ? AND project_id = ? AND status = 'active'",
                (
                    now,
                    body.completion.description,
                    execution["worker"],
                    completed_goal_id,
                    project_id,
                ),
            )
            if completed.rowcount != 1:
                raise _apply_error(409, "INVALID_PLAN_DELTA", "Completion Goal changed after the Decision snapshot")
            conn.executemany(
                "INSERT INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, ?)",
                [(completed_goal_id, project_id, fact_id) for fact_id in body.completion.from_],
            )
            active_goal = conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND status = 'active' LIMIT 1",
                (project_id,),
            ).fetchone()
            if active_goal is None:
                completed_project = conn.execute(
                    "UPDATE projects SET status = 'completed', project_epoch = project_epoch + 1 "
                    "WHERE id = ? AND status = 'active' AND project_epoch = ?",
                    (project_id, project_epoch),
                )
                if completed_project.rowcount != 1:
                    raise _apply_error(409, "STALE_DECISION_FENCE", "Project status changed during completion")
                conn.execute(
                    "UPDATE steps SET worker = NULL WHERE project_id = ? AND concluded_at IS NULL",
                    (project_id,),
                )

        outcome = "incomplete" if result_kind == "terminal_limitation" else "planned"
        event_type = "decision.incomplete" if outcome == "incomplete" else "decision.applied"
        terminal = conn.execute(
            "UPDATE executions SET status = 'succeeded', outcome = ?, reason = ?, finished_at = ? "
            "WHERE execution_id = ? AND project_id = ? AND kind = 'decide' "
            "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
            "AND status IN ('claimed', 'running') AND revoked_at IS NULL",
            (
                outcome,
                event_type,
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
            "WHERE id = ? AND decide_generation = ? AND decide_worker = ?",
            (project_id, generation, execution["worker"]),
        )
        if terminal.rowcount != 1 or display.rowcount != 1:
            raise _apply_error(409, "STALE_DECISION_FENCE", "Decision identity changed during apply")

        continuation_required = False
        if result_kind == "completion":
            has_active_goal = conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND status = 'active' LIMIT 1",
                (project_id,),
            ).fetchone()
            has_frontier = conn.execute(
                "SELECT 1 FROM steps WHERE project_id = ? AND to_fact_id IS NULL "
                "AND concluded_at IS NULL AND abandoned = 0 "
                "AND reconciliation_required = 0 LIMIT 1",
                (project_id,),
            ).fetchone()
            continuation_required = has_active_goal is not None and has_frontier is None

        project_row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        applied_event_seq = int(project_row["event_seq"]) + 1
        continue_event_seq = applied_event_seq + 1 if continuation_required else None
        result_event_seq = continue_event_seq if continue_event_seq is not None else applied_event_seq
        project = project_meta_from_row(project_row)
        commit = PlanCommit(
            execution_id=execution_id,
            outcome=outcome,
            project=project,
            created_steps=created_steps,
            created_goals=created_goals,
            knowledge_revision=int(project_row["knowledge_revision"]),
            planning_revision=int(project_row["planning_revision"]),
            event_seq=result_event_seq,
            acknowledged_knowledge_revision=int(project_row["acknowledged_knowledge_revision"]),
            acknowledged_decision_event_seq=int(project_row["acknowledged_decision_event_seq"]),
        )
        response_sha256 = hashlib.sha256(
            canonical_json_bytes(commit.model_dump(mode="json", by_alias=True))
        ).hexdigest()
        recorded_applied_event_seq = _record_decision_event(
            conn,
            project_id=project_id,
            event_type=event_type,
            execution_id=execution_id,
            actor_id=actor_id,
            created_at=now,
            payload=_plan_event_payload(
                execution_id=execution_id,
                outcome=outcome,
                result_kind=result_kind,
                basis=basis,
                created_steps=created_steps,
                created_goals=created_goals,
                request_hash=request_hash,
                submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                response_sha256=response_sha256,
            ),
        )
        if recorded_applied_event_seq != applied_event_seq:
            raise RuntimeError("Decision apply event sequence changed inside transaction")
        if continuation_required:
            recorded_continue_event_seq = _record_decision_event(
                conn,
                project_id=project_id,
                event_type="decision.continue_required",
                execution_id=execution_id,
                actor_id=actor_id,
                created_at=now,
                payload={
                    "reason": "active_goals_without_frontier",
                    "completed_goal_id": completed_goal_id,
                },
            )
            if recorded_continue_event_seq != continue_event_seq:
                raise RuntimeError("Decision continuation event sequence changed inside transaction")
        actual_event_seq = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()["event_seq"]
        if actual_event_seq != result_event_seq:
            raise RuntimeError("Decision result event sequence changed inside transaction")

        metadata = {
            **_metadata_from_execution(execution),
            "command": "apply",
            "outcome": outcome,
            "event_type": event_type,
            "result_kind": result_kind,
            "input_basis": basis,
            "applied_event_seq": applied_event_seq,
            "continue_event_seq": continue_event_seq,
            "completed_goal_id": completed_goal_id,
            "created_steps": created_steps,
            "created_goals": created_goals,
            "result_knowledge_revision": commit.knowledge_revision,
            "result_planning_revision": commit.planning_revision,
            "result_event_seq": commit.event_seq,
            "acknowledged_knowledge_revision": commit.acknowledged_knowledge_revision,
            "acknowledged_decision_event_seq": commit.acknowledged_decision_event_seq,
            "result_project": project.model_dump(mode="json"),
            "response_sha256": response_sha256,
        }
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
            response_body=commit.model_dump(mode="json", by_alias=True),
            response_meta=metadata,
            created_at=now,
        )
        return PlanCommitResult(commit=commit, metadata=metadata, replayed=False)
