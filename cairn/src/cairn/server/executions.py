from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import sqlite3
import uuid

from fastapi import HTTPException

from cairn.server.finding_projection import sync_finding
from cairn.server.models import CreateFindingRequest
from cairn.server.services import (
    check_project_active,
    get_step_or_404,
    get_step_timeout,
    next_fact_id,
    next_finding_id,
)

_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


@dataclass(frozen=True, slots=True)
class ExecuteIdentity:
    execution_id: str
    project_epoch: int
    generation: int
    lease_expires_at: str


def _now_and_expiry(timeout_seconds: int) -> tuple[str, str]:
    now = datetime.now(timezone.utc)
    return (
        now.strftime(_TIMESTAMP_FORMAT),
        (now + timedelta(seconds=timeout_seconds)).strftime(_TIMESTAMP_FORMAT),
    )


def check_execute_claim_target(
    conn: sqlite3.Connection, project_id: str, step_id: str
) -> tuple[sqlite3.Row, sqlite3.Row]:
    project = check_project_active(conn, project_id)
    step = get_step_or_404(conn, project_id, step_id)
    if step["to_fact_id"] is not None or step["concluded_at"] is not None:
        raise HTTPException(409, "Step already concluded")
    if step["abandoned"]:
        raise HTTPException(409, "Step is abandoned")
    if step["reconciliation_required"]:
        raise HTTPException(409, "Step requires reconciliation before a new execution")
    return project, step


def claim_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    worker: str,
    owner_actor: str,
) -> tuple[sqlite3.Row, ExecuteIdentity, dict[str, int], str]:
    project, step = check_execute_claim_target(conn, project_id, step_id)
    if step["active_execution_id"] is not None or step["worker"] is not None:
        raise HTTPException(409, "Step already has an active execution")

    execution_id = str(uuid.uuid4())
    generation = int(step["generation"]) + 1
    now, lease_expires_at = _now_and_expiry(get_step_timeout(conn))
    updated = conn.execute(
        "UPDATE steps SET generation = ?, active_execution_id = ?, worker = ?, "
        "last_heartbeat_at = ? WHERE id = ? AND project_id = ? AND generation = ? "
        "AND active_execution_id IS NULL AND worker IS NULL AND to_fact_id IS NULL "
        "AND concluded_at IS NULL AND abandoned = 0 AND reconciliation_required = 0",
        (
            generation,
            execution_id,
            worker,
            now,
            step_id,
            project_id,
            step["generation"],
        ),
    )
    if updated.rowcount != 1:
        raise HTTPException(409, "Step claim changed concurrently")
    conn.execute(
        "INSERT INTO executions "
        "(execution_id, project_id, kind, step_id, worker, owner_actor, project_epoch, "
        "generation, status, lease_expires_at, started_at, cleanup_confirmed) "
        "VALUES (?, ?, 'execute', ?, ?, ?, ?, ?, 'claimed', ?, NULL, 0)",
        (
            execution_id,
            project_id,
            step_id,
            worker,
            owner_actor,
            project["project_epoch"],
            generation,
            lease_expires_at,
        ),
    )
    conn.execute(
        "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
        (project_id,),
    )
    revisions = conn.execute(
        "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, 'execution.claimed', ?, ?, ?, ?)",
        (
            project_id,
            revisions["event_seq"],
            execution_id,
            owner_actor,
            now,
            json.dumps({"step_id": step_id, "worker": worker}, separators=(",", ":")),
        ),
    )
    current = conn.execute(
        "SELECT * FROM steps WHERE id = ? AND project_id = ?",
        (step_id, project_id),
    ).fetchone()
    metadata = {
        "knowledge_revision": int(revisions["knowledge_revision"]),
        "planning_revision": int(revisions["planning_revision"]),
        "event_seq": int(revisions["event_seq"]),
    }
    return (
        current,
        ExecuteIdentity(
            execution_id=execution_id,
            project_epoch=int(project["project_epoch"]),
            generation=generation,
            lease_expires_at=lease_expires_at,
        ),
        metadata,
        now,
    )


def require_active_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
    now: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT e.*, p.knowledge_revision, p.planning_revision, p.event_seq "
        "FROM executions e "
        "JOIN projects p ON p.id = e.project_id "
        "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
        "WHERE e.execution_id = ? AND e.project_id = ? AND e.step_id = ? "
        "AND e.kind = 'execute' AND e.owner_actor = ? "
        "AND e.project_epoch = ? AND p.project_epoch = ? "
        "AND e.generation = ? AND s.generation = ? "
        "AND s.active_execution_id = e.execution_id AND s.worker = e.worker "
        "AND e.status IN ('claimed', 'running') AND e.revoked_at IS NULL "
        "AND e.lease_expires_at > ? "
        "AND p.protocol_mode = 'strict_v1' AND p.status = 'active' "
        "AND s.to_fact_id IS NULL AND s.concluded_at IS NULL AND s.abandoned = 0 "
        "AND s.reconciliation_required = 0",
        (
            execution_id,
            project_id,
            step_id,
            owner_actor,
            project_epoch,
            project_epoch,
            generation,
            generation,
            now,
        ),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Execute identity is not current")
    return row


def heartbeat_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
) -> tuple[sqlite3.Row, dict[str, int | str], str]:
    now, lease_expires_at = _now_and_expiry(get_step_timeout(conn))
    current = require_active_execute(
        conn,
        project_id=project_id,
        step_id=step_id,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
        owner_actor=owner_actor,
        now=now,
    )
    execution = conn.execute(
        "UPDATE executions SET status = 'running', started_at = COALESCE(started_at, ?), "
        "lease_expires_at = ? WHERE execution_id = ? AND project_id = ? AND step_id = ? "
        "AND kind = 'execute' AND owner_actor = ? AND project_epoch = ? AND generation = ? "
        "AND status IN ('claimed', 'running') AND revoked_at IS NULL AND lease_expires_at > ?",
        (
            now,
            lease_expires_at,
            execution_id,
            project_id,
            step_id,
            owner_actor,
            project_epoch,
            generation,
            now,
        ),
    )
    step = conn.execute(
        "UPDATE steps SET last_heartbeat_at = ? WHERE id = ? AND project_id = ? "
        "AND generation = ? AND active_execution_id = ? AND to_fact_id IS NULL "
        "AND concluded_at IS NULL AND abandoned = 0",
        (now, step_id, project_id, generation, execution_id),
    )
    if execution.rowcount != 1 or step.rowcount != 1:
        raise HTTPException(409, "Execute identity is not current")
    updated = conn.execute(
        "SELECT * FROM steps WHERE id = ? AND project_id = ?",
        (step_id, project_id),
    ).fetchone()
    metadata: dict[str, int | str] = {
        "execution_id": execution_id,
        "project_epoch": project_epoch,
        "generation": generation,
        "lease_expires_at": lease_expires_at,
        "knowledge_revision": int(current["knowledge_revision"]),
        "planning_revision": int(current["planning_revision"]),
        "event_seq": int(current["event_seq"]),
    }
    return updated, metadata, now


def release_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
    reason: str = "dispatcher_release",
) -> tuple[sqlite3.Row, dict[str, int | str], str]:
    now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    current = require_active_execute(
        conn,
        project_id=project_id,
        step_id=step_id,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
        owner_actor=owner_actor,
        now=now,
    )
    execution = conn.execute(
        "UPDATE executions SET status = 'cancelled', finished_at = ?, revoked_at = ?, "
        "reason = ? WHERE execution_id = ? AND project_id = ? AND step_id = ? "
        "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
        "AND status IN ('claimed', 'running') AND revoked_at IS NULL",
        (
            now,
            now,
            reason,
            execution_id,
            project_id,
            step_id,
            owner_actor,
            project_epoch,
            generation,
        ),
    )
    step = conn.execute(
        "UPDATE steps SET generation = generation + 1, active_execution_id = NULL, "
        "worker = NULL, last_heartbeat_at = NULL, reconciliation_required = 1 "
        "WHERE id = ? AND project_id = ? AND generation = ? AND active_execution_id = ?",
        (step_id, project_id, generation, execution_id),
    )
    if execution.rowcount != 1 or step.rowcount != 1:
        raise HTTPException(409, "Execute identity is not current")
    conn.execute(
        "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
        (project_id,),
    )
    revisions = conn.execute(
        "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, 'execution.cancelled', ?, ?, ?, ?)",
        (
            project_id,
            revisions["event_seq"],
            execution_id,
            owner_actor,
            now,
            json.dumps({"step_id": step_id, "reason": reason}, separators=(",", ":")),
        ),
    )
    updated = conn.execute(
        "SELECT * FROM steps WHERE id = ? AND project_id = ?",
        (step_id, project_id),
    ).fetchone()
    metadata: dict[str, int | str] = {
        "execution_id": execution_id,
        "project_epoch": project_epoch,
        "generation": generation,
        "lease_expires_at": current["lease_expires_at"],
        "knowledge_revision": int(revisions["knowledge_revision"]),
        "planning_revision": int(revisions["planning_revision"]),
        "event_seq": int(revisions["event_seq"]),
    }
    return updated, metadata, now


def conclude_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
    worker: str,
    description: str,
    finding: CreateFindingRequest | None,
) -> tuple[sqlite3.Row, sqlite3.Row, sqlite3.Row | None, dict[str, int | str], str]:
    now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    current = require_active_execute(
        conn,
        project_id=project_id,
        step_id=step_id,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
        owner_actor=owner_actor,
        now=now,
    )
    if current["worker"] != worker:
        raise HTTPException(409, "Execute identity is not current")

    fact_id = next_fact_id(conn, project_id)
    conn.execute(
        "INSERT INTO facts "
        "(id, project_id, description, producer_step_id, producer_execution_id, kind, created_at) "
        "VALUES (?, ?, ?, ?, ?, 'observation', ?)",
        (fact_id, project_id, description, step_id, execution_id, now),
    )
    step_update = conn.execute(
        "UPDATE steps SET to_fact_id = ?, active_execution_id = NULL, worker = ?, "
        "last_heartbeat_at = ?, concluded_at = ? "
        "WHERE id = ? AND project_id = ? AND generation = ? "
        "AND active_execution_id = ? AND to_fact_id IS NULL AND concluded_at IS NULL "
        "AND abandoned = 0 AND reconciliation_required = 0",
        (fact_id, worker, now, now, step_id, project_id, generation, execution_id),
    )
    execution_update = conn.execute(
        "UPDATE executions SET status = 'succeeded', finished_at = ?, cleanup_confirmed = 0 "
        "WHERE execution_id = ? AND project_id = ? AND step_id = ? AND kind = 'execute' "
        "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
        "AND status IN ('claimed', 'running') AND revoked_at IS NULL AND lease_expires_at > ?",
        (
            now,
            execution_id,
            project_id,
            step_id,
            owner_actor,
            project_epoch,
            generation,
            now,
        ),
    )
    if step_update.rowcount != 1 or execution_update.rowcount != 1:
        raise HTTPException(409, "Execute identity is not current")

    finding_id: str | None = None
    if finding is not None:
        finding_id = next_finding_id(conn, project_id)
        conn.execute(
            "INSERT INTO findings "
            "(id, project_id, title, description, severity, kind, data_json, fact_id, "
            "created_at, verification_status) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'candidate')",
            (
                finding_id,
                project_id,
                finding.title,
                finding.description,
                finding.severity,
                finding.kind,
                json.dumps(finding.data, ensure_ascii=False),
                fact_id,
                now,
            ),
        )
        sync_finding(conn, project_id, finding_id)

    project_update = conn.execute(
        "UPDATE projects SET knowledge_revision = knowledge_revision + 1, "
        "planning_revision = planning_revision + 1, event_seq = event_seq + 1 "
        "WHERE id = ? AND protocol_mode = 'strict_v1' AND status = 'active' "
        "AND project_epoch = ?",
        (project_id, project_epoch),
    )
    if project_update.rowcount != 1:
        raise HTTPException(409, "Execute identity is not current")
    revisions = conn.execute(
        "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    payload = {"step_id": step_id, "fact_id": fact_id}
    if finding_id is not None:
        payload["finding_id"] = finding_id
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, 'step.finished', ?, ?, ?, ?)",
        (
            project_id,
            revisions["event_seq"],
            execution_id,
            owner_actor,
            now,
            json.dumps(payload, separators=(",", ":")),
        ),
    )
    fact_row = conn.execute(
        "SELECT * FROM facts WHERE project_id = ? AND id = ?", (project_id, fact_id)
    ).fetchone()
    step_row = conn.execute(
        "SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id)
    ).fetchone()
    finding_row = (
        conn.execute(
            "SELECT * FROM findings WHERE project_id = ? AND id = ?",
            (project_id, finding_id),
        ).fetchone()
        if finding_id is not None
        else None
    )
    metadata: dict[str, int | str] = {
        "execution_id": execution_id,
        "project_epoch": project_epoch,
        "generation": generation,
        "lease_expires_at": current["lease_expires_at"],
        "knowledge_revision": int(revisions["knowledge_revision"]),
        "planning_revision": int(revisions["planning_revision"]),
        "event_seq": int(revisions["event_seq"]),
    }
    return fact_row, step_row, finding_row, metadata, now


def require_current_claim_receipt(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str | None,
    owner_actor: str,
) -> ExecuteIdentity:
    if execution_id is None:
        raise HTTPException(409, "Claim receipt has no execution identity")
    now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    row = conn.execute(
        "SELECT e.execution_id, e.project_epoch, e.generation, e.lease_expires_at "
        "FROM executions e "
        "JOIN projects p ON p.id = e.project_id "
        "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
        "WHERE e.execution_id = ? AND e.project_id = ? AND e.step_id = ? "
        "AND e.kind = 'execute' AND e.owner_actor = ? "
        "AND e.status IN ('claimed', 'running') AND e.revoked_at IS NULL "
        "AND e.lease_expires_at > ? "
        "AND e.project_epoch = p.project_epoch AND e.generation = s.generation "
        "AND s.active_execution_id = e.execution_id",
        (execution_id, project_id, step_id, owner_actor, now),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Claim is no longer active")
    return ExecuteIdentity(
        execution_id=row["execution_id"],
        project_epoch=int(row["project_epoch"]),
        generation=int(row["generation"]),
        lease_expires_at=row["lease_expires_at"],
    )
