from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Iterable

from fastapi import HTTPException, Request

if TYPE_CHECKING:
    from cairn.server.evidence import _EvidenceCommitmentPrefix

from cairn.server.models import (
    Fact,
    Finding,
    Goal,
    Hint,
    Intent,
    ProjectDecide,
    ProjectDetail,
    ProjectMeta,
    ProjectReason,
    Step,
)


RELEVANT_DECISION_EVENT_TYPES = (
    "goal.created",
    "goal.updated",
    "step.finished",
    "step.retry_declined",
    "decision.released",
    "decision.expired",
    "decision.continue_required",
)
MAX_PLANNING_EVENT_PAYLOAD_BYTES = 16 * 1024
PLANNING_EVENT_ID_SAMPLE_LIMIT = 32


def bounded_id_metadata(ids: Iterable[str]) -> dict[str, int | list[str]]:
    """Return an exact count and the first 32 IDs in deterministic sorted order."""
    sorted_ids = sorted(ids)
    return {
        "total_count": len(sorted_ids),
        "sample": sorted_ids[:PLANNING_EVENT_ID_SAMPLE_LIMIT],
    }


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def require_authenticated_actor(request: Request) -> str:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) not in {"internal", "session"} or not actor_id:
        raise HTTPException(401, "Authenticated actor required")
    return actor_id


def record_planning_change(
    conn: sqlite3.Connection,
    project_id: str,
    event_type: str,
    actor_id: str,
    payload: dict[str, Any],
    *,
    increment_knowledge: bool = False,
    created_at: str | None = None,
) -> dict[str, int]:
    """Advance one accepted planning command and record its bounded authority event."""
    payload_json = json.dumps(
        payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    )
    if len(payload_json.encode("utf-8")) > MAX_PLANNING_EVENT_PAYLOAD_BYTES:
        raise HTTPException(413, "Planning event payload exceeds 16 KiB")
    knowledge_update = "knowledge_revision = knowledge_revision + 1, " if increment_knowledge else ""
    updated = conn.execute(
        f"UPDATE projects SET {knowledge_update}planning_revision = planning_revision + 1, "
        "event_seq = event_seq + 1 WHERE id = ? "
        "AND typeof(knowledge_revision) = 'integer' "
        "AND typeof(planning_revision) = 'integer' "
        "AND typeof(event_seq) = 'integer' "
        "AND knowledge_revision >= 0 AND knowledge_revision "
        + ("< ? " if increment_knowledge else "<= ? ")
        + "AND planning_revision >= 0 AND planning_revision < ? "
        "AND event_seq >= 0 AND event_seq < ?",
        (project_id, 2**53 - 1, 2**53 - 1, 2**53 - 1),
    )
    if updated.rowcount != 1:
        exists = conn.execute("SELECT 1 FROM projects WHERE id = ?", (project_id,)).fetchone()
        if exists is None:
            raise HTTPException(404, "Project not found")
        raise HTTPException(
            409,
            {"code": "PROJECT_REVISION_LIMIT", "message": "Project counters cannot be advanced safely"},
        )
    row = conn.execute(
        "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    revisions = {
        "knowledge_revision": int(row["knowledge_revision"]),
        "planning_revision": int(row["planning_revision"]),
        "event_seq": int(row["event_seq"]),
    }
    if created_at is None:
        created_at = utcnow()
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, ?, NULL, ?, ?, ?)",
        (
            project_id,
            revisions["event_seq"],
            event_type,
            actor_id,
            created_at,
            payload_json,
        ),
    )
    inserted = conn.execute(
        "SELECT type, execution_id, actor_id, created_at, payload_json FROM events "
        "WHERE project_id = ? AND event_seq = ?", (project_id, revisions["event_seq"]),
    ).fetchone()
    if inserted is None or tuple(inserted) != (event_type, None, actor_id, created_at, payload_json):
        raise RuntimeError("Planning event insert was not uniquely persisted")
    return revisions


def decision_event_pending(
    conn: sqlite3.Connection, project_id: str, acknowledged_event_seq: int
) -> bool:
    placeholders = ",".join("?" for _ in RELEVANT_DECISION_EVENT_TYPES)
    row = conn.execute(
        f"SELECT EXISTS(SELECT 1 FROM events WHERE project_id = ? "
        f"AND event_seq > ? AND type IN ({placeholders}))",
        (project_id, acknowledged_event_seq, *RELEVANT_DECISION_EVENT_TYPES),
    ).fetchone()
    return bool(row[0])


def next_project_id(conn: sqlite3.Connection) -> str:
    conn.execute("UPDATE counters SET value = value + 1 WHERE name = 'project'")
    row = conn.execute("SELECT value FROM counters WHERE name = 'project'").fetchone()
    return f"proj_{row['value']:03d}"


def _next_scoped_id(
    conn: sqlite3.Connection, kind: str, prefix: str, project_id: str
) -> str:
    conn.execute(
        "INSERT OR IGNORE INTO scoped_counters (project_id, kind, value) VALUES (?, ?, 0)",
        (project_id, kind),
    )
    updated = conn.execute(
        "UPDATE scoped_counters SET value = value + 1 WHERE project_id = ? AND kind = ? "
        "AND typeof(value) = 'integer' AND value >= 0 AND value < ?",
        (project_id, kind, 2**53 - 1),
    )
    if updated.rowcount != 1:
        raise ValueError("scoped counter storage is invalid or exhausted")
    row = conn.execute(
        "SELECT typeof(value) AS storage_type, value FROM scoped_counters "
        "WHERE project_id = ? AND kind = ? LIMIT 2",
        (project_id, kind),
    ).fetchall()
    if (
        len(row) != 1
        or row[0]["storage_type"] != "integer"
        or type(row[0]["value"]) is not int
        or not 1 <= row[0]["value"] <= 2**53 - 1
    ):
        raise ValueError("scoped counter storage is invalid")
    return f"{prefix}{row[0]['value']:03d}"


def next_fact_id(conn: sqlite3.Connection, project_id: str) -> str:
    return _next_scoped_id(conn, "fact", "f", project_id)


def next_goal_id(conn: sqlite3.Connection, project_id: str) -> str:
    return _next_scoped_id(conn, "goal", "g", project_id)


def next_step_id(conn: sqlite3.Connection, project_id: str) -> str:
    return _next_scoped_id(conn, "step", "s", project_id)


def next_finding_id(conn: sqlite3.Connection, project_id: str) -> str:
    return _next_scoped_id(conn, "finding", "v", project_id)


def next_intent_id(conn: sqlite3.Connection, project_id: str) -> str:
    """Backward-compat alias for next_step_id."""
    return next_step_id(conn, project_id)


def next_hint_id(conn: sqlite3.Connection, project_id: str) -> str:
    return _next_scoped_id(conn, "hint", "h", project_id)


# ── Project helpers ────────────────────────────────────────────────────

def get_project_or_404(conn: sqlite3.Connection, project_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "Project not found")
    return row


def check_project_mutable(conn: sqlite3.Connection, project_id: str) -> sqlite3.Row:
    row = get_project_or_404(conn, project_id)
    if row["protocol_mode"] == "legacy":
        raise HTTPException(409, "Legacy projects require an explicit strict_v1 upgrade")
    return row


def check_project_active(conn: sqlite3.Connection, project_id: str) -> sqlite3.Row:
    row = check_project_mutable(conn, project_id)
    if row["status"] != "active":
        raise HTTPException(403, f"Project is {row['status']}")
    return row


def check_project_hint_writable(conn: sqlite3.Connection, project_id: str) -> sqlite3.Row:
    row = check_project_mutable(conn, project_id)
    if row["status"] not in ("active", "stopped", "completed"):
        raise HTTPException(403, f"Project is {row['status']}")
    return row


def check_project_completed(conn: sqlite3.Connection, project_id: str) -> sqlite3.Row:
    row = check_project_mutable(conn, project_id)
    if row["status"] != "completed":
        raise HTTPException(403, f"Project is {row['status']}")
    return row


def validate_facts_exist(
    conn: sqlite3.Connection, project_id: str, fact_ids: list[str]
) -> None:
    for fid in fact_ids:
        row = conn.execute(
            "SELECT 1 FROM facts WHERE id = ? AND project_id = ?", (fid, project_id)
        ).fetchone()
        if row is None:
            raise HTTPException(404, f"Fact {fid} not found")


def fact_to_model(conn: sqlite3.Connection, row: sqlite3.Row) -> Fact:
    project_id = row["project_id"]
    fact_id = row["id"]
    sources = conn.execute(
        "SELECT source_fact_id FROM fact_sources WHERE project_id = ? AND fact_id = ? "
        "ORDER BY source_fact_id",
        (project_id, fact_id),
    ).fetchall()
    artifacts = conn.execute(
        "SELECT artifact_id FROM fact_artifacts WHERE project_id = ? AND fact_id = ? "
        "ORDER BY artifact_id",
        (project_id, fact_id),
    ).fetchall()
    return Fact(
        id=fact_id,
        description=row["description"],
        producer_step_id=row["producer_step_id"],
        producer_execution_id=row["producer_execution_id"],
        kind=row["kind"] or "observation",
        created_at=row["created_at"],
        source_fact_ids=[source["source_fact_id"] for source in sources],
        artifact_ids=[artifact["artifact_id"] for artifact in artifacts],
        test_result=row["test_result"],
        test_key=row["test_key"],
        test_question=row["test_question"],
        test_method=row["test_method"],
        test_condition_fact_ids=(
            json.loads(row["test_condition_fact_ids"]) if row["test_condition_fact_ids"] is not None else None
        ),
    )


# ── Goal helpers ───────────────────────────────────────────────────────

def validate_goal_exists(conn: sqlite3.Connection, project_id: str, goal_id: str) -> None:
    row = conn.execute(
        "SELECT 1 FROM goals WHERE id = ? AND project_id = ?", (goal_id, project_id)
    ).fetchone()
    if row is None:
        raise HTTPException(404, f"Goal {goal_id} not found")


def validate_goal_active(conn: sqlite3.Connection, project_id: str, goal_id: str) -> None:
    row = conn.execute(
        "SELECT status FROM goals WHERE id = ? AND project_id = ?", (goal_id, project_id)
    ).fetchone()
    if row is None:
        raise HTTPException(404, f"Goal {goal_id} not found")
    if row["status"] != "active":
        raise HTTPException(409, f"Goal {goal_id} is completed")


def get_goal_or_404(
    conn: sqlite3.Connection, project_id: str, goal_id: str
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM goals WHERE id = ? AND project_id = ?",
        (goal_id, project_id),
    ).fetchone()
    if row is None:
        raise HTTPException(404, "Goal not found")
    return row


def goal_to_model(conn: sqlite3.Connection, row: sqlite3.Row, project_id: str) -> Goal:
    sources = conn.execute(
        "SELECT fact_id FROM goal_sources WHERE goal_id = ? AND project_id = ? "
        "ORDER BY rowid, fact_id",
        (row["id"], project_id),
    ).fetchall()
    return Goal(
        id=row["id"],
        description=row["description"],
        parent_goal_id=row["parent_goal_id"],
        status=row["status"],
        priority=row["priority"],
        created_at=row["created_at"],
        completed_at=row["completed_at"],
        completion_description=row["completion_description"],
        completed_by=row["completed_by"],
        **{"from": [source["fact_id"] for source in sources]},
    )


def build_goals(conn: sqlite3.Connection, project_id: str) -> list[Goal]:
    rows = conn.execute(
        "SELECT * FROM goals WHERE project_id = ? ORDER BY priority, created_at, id",
        (project_id,),
    ).fetchall()
    return [goal_to_model(conn, r, project_id) for r in rows]


def check_all_goals_completed(conn: sqlite3.Connection, project_id: str) -> bool:
    """Return True when every current completion condition is satisfied."""
    rows = conn.execute(
        "SELECT 1 FROM goals WHERE project_id = ? AND status != 'completed'",
        (project_id,),
    ).fetchall()
    return len(rows) == 0


check_all_top_goals_completed = check_all_goals_completed


# ── Step helpers ───────────────────────────────────────────────────────

def step_to_model(conn: sqlite3.Connection, row: sqlite3.Row, project_id: str) -> Step:
    sources = conn.execute(
        "SELECT fact_id FROM step_sources WHERE step_id = ? AND project_id = ? "
        "ORDER BY rowid, fact_id",
        (row["id"], project_id),
    ).fetchall()
    return Step(
        id=row["id"],
        **{"from": [s["fact_id"] for s in sources]},
        to=row["to_fact_id"],
        description=row["description"],
        goal_id=row["goal_id"],
        priority=row["priority"],
        creator=row["creator"],
        worker=row["worker"],
        last_heartbeat_at=row["last_heartbeat_at"],
        created_at=row["created_at"],
        concluded_at=row["concluded_at"],
        abandoned=bool(row["abandoned"]),
        outcome=row["outcome"],
        failure_reason=row["failure_reason"],
        failure_count=row["failure_count"],
        test_key=row["test_key"],
        test_question=row["test_question"],
        test_method=row["test_method"],
        test_condition_fact_ids=(
            json.loads(row["test_condition_fact_ids"]) if row["test_condition_fact_ids"] is not None else None
        ),
    )


def build_steps(conn: sqlite3.Connection, project_id: str) -> list[Step]:
    rows = conn.execute(
        "SELECT * FROM steps WHERE project_id = ? ORDER BY priority DESC, created_at, id",
        (project_id,),
    ).fetchall()
    return [step_to_model(conn, r, project_id) for r in rows]


def get_step_or_404(
    conn: sqlite3.Connection, project_id: str, step_id: str
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM steps WHERE id = ? AND project_id = ?",
        (step_id, project_id),
    ).fetchone()
    if row is None:
        raise HTTPException(404, "Step not found")
    return row


def get_claimable_open_step_or_404(
    conn: sqlite3.Connection, project_id: str, step_id: str, worker: str
) -> sqlite3.Row:
    expire_workers(conn, project_id)
    row = get_step_or_404(conn, project_id, step_id)
    if row["to_fact_id"] is not None:
        raise HTTPException(409, "Step already concluded")
    if row["abandoned"]:
        raise HTTPException(409, "Step is abandoned")
    if row["worker"] is not None and row["worker"] != worker:
        raise HTTPException(409, f"Step is currently claimed by {row['worker']}")
    return row


def get_releasable_open_step_or_404(
    conn: sqlite3.Connection, project_id: str, step_id: str, worker: str
) -> sqlite3.Row:
    expire_workers(conn, project_id)
    row = get_step_or_404(conn, project_id, step_id)
    if row["to_fact_id"] is not None:
        raise HTTPException(409, "Step already concluded")
    if row["worker"] is None:
        return row
    if row["worker"] != worker:
        raise HTTPException(409, f"Step is currently claimed by {row['worker']}")
    return row


# ── Backward-compat: intent helpers ────────────────────────────────────

def intent_to_model(conn: sqlite3.Connection, row: sqlite3.Row, project_id: str) -> Intent:
    return step_to_model(conn, row, project_id)


def build_intents(conn: sqlite3.Connection, project_id: str) -> list[Intent]:
    return build_steps(conn, project_id)


def get_intent_or_404(
    conn: sqlite3.Connection, project_id: str, intent_id: str
) -> sqlite3.Row:
    return get_step_or_404(conn, project_id, intent_id)


def get_claimable_open_intent_or_404(
    conn: sqlite3.Connection, project_id: str, intent_id: str, worker: str
) -> sqlite3.Row:
    return get_claimable_open_step_or_404(conn, project_id, intent_id, worker)


def get_releasable_open_intent_or_404(
    conn: sqlite3.Connection, project_id: str, intent_id: str, worker: str
) -> sqlite3.Row:
    return get_releasable_open_step_or_404(conn, project_id, intent_id, worker)


# ── Finding helpers ────────────────────────────────────────────────────

def finding_to_model(row: sqlite3.Row) -> Finding:
    return Finding(
        id=row["id"],
        title=row["title"],
        description=row["description"],
        severity=row["severity"],
        kind=row["kind"],
        data=parse_json_object(row["data_json"]),
        fact_id=row["fact_id"],
        created_at=row["created_at"],
    )


def parse_json_object(value: str | None) -> dict:
    """Decode persisted Finding data without letting legacy/corrupt rows break a project read."""
    if not value:
        return {}
    try:
        decoded = json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def build_findings(
    conn: sqlite3.Connection, project_id: str, *, finding_insertion_ties: bool = False,
) -> list[Finding]:
    tie_break = "rowid" if finding_insertion_ties else "id"
    rows = conn.execute(
        "SELECT * FROM findings WHERE project_id = ? ORDER BY created_at, " + tie_break,
        (project_id,),
    ).fetchall()
    return [finding_to_model(r) for r in rows]


# ── Timeout helpers ────────────────────────────────────────────────────

def get_step_timeout(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT step_timeout FROM settings WHERE rowid = 1").fetchone()
    return row["step_timeout"]


def get_decide_timeout(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT decide_timeout FROM settings WHERE rowid = 1").fetchone()
    return row["decide_timeout"]


# API compatibility only. Core code uses the Cairn-Y names above.
get_intent_timeout = get_step_timeout
get_reason_timeout = get_decide_timeout


# ── Project meta helpers ───────────────────────────────────────────────

def project_decide_from_row(row: sqlite3.Row) -> ProjectDecide | None:
    """Build ProjectDecide from a project row (decide_* columns)."""
    if row["decide_worker"] is None:
        return None
    return ProjectDecide(
        worker=row["decide_worker"],
        trigger=row["decide_trigger"],
        started_at=row["decide_started_at"],
        last_heartbeat_at=row["decide_last_heartbeat_at"],
    )


def project_reason_from_row(row: sqlite3.Row) -> ProjectReason | None:
    """Backward-compat: same as project_decide_from_row."""
    return project_decide_from_row(row)


def project_meta_from_row(row: sqlite3.Row) -> ProjectMeta:
    return ProjectMeta(
        id=row["id"],
        title=row["title"],
        status=row["status"],
        project_epoch=row["project_epoch"],
        bootstrap_enabled=bool(row["bootstrap_enabled"]),
        created_at=row["created_at"],
        decide=project_decide_from_row(row),
    )


def build_project_detail(
    conn: sqlite3.Connection,
    project_id: str,
    *,
    project_row: sqlite3.Row | None = None,
    include_evidence: bool = True,
    evidence_commitment_prefix: _EvidenceCommitmentPrefix | None = None,
    finding_insertion_ties: bool = False,
) -> ProjectDetail:
    """Build the canonical live graph projection without mutating lease state."""
    row = project_row if project_row is not None else get_project_or_404(conn, project_id)
    facts = conn.execute(
        "SELECT * FROM facts WHERE project_id = ? "
        "ORDER BY CASE WHEN id = 'origin' THEN 0 ELSE 1 END, id",
        (project_id,),
    ).fetchall()
    hints = conn.execute(
        "SELECT * FROM hints WHERE project_id = ? ORDER BY created_at, id", (project_id,)
    ).fetchall()
    fact_models = [fact_to_model(conn, fact) for fact in facts]
    step_models = build_steps(conn, project_id)
    reconciliation_required_step_ids = [
        step["id"]
        for step in conn.execute(
            "SELECT id FROM steps WHERE project_id = ? AND reconciliation_required = 1 "
            "ORDER BY id",
            (project_id,),
        ).fetchall()
    ]
    evidence = None
    if include_evidence:
        # Local import avoids the evidence command service's dependency on revision helpers.
        from cairn.server.evidence import build_evidence_view

        evidence = build_evidence_view(
            conn,
            project_id,
            facts=fact_models,
            steps=step_models,
            commitment_prefix=evidence_commitment_prefix,
        )

    return ProjectDetail(
        project=project_meta_from_row(row),
        facts=fact_models,
        steps=step_models,
        goals=build_goals(conn, project_id),
        findings=build_findings(conn, project_id, finding_insertion_ties=finding_insertion_ties),
        hints=[Hint(**dict(hint)) for hint in hints],
        evidence=evidence,
        reconciliation_required_step_ids=reconciliation_required_step_ids,
    )


def clear_project_decide(conn: sqlite3.Connection, project_id: str) -> None:
    conn.execute(
        """
        UPDATE projects
        SET decide_worker = NULL,
            decide_trigger = NULL,
            decide_started_at = NULL,
            decide_last_heartbeat_at = NULL
        WHERE id = ?
        """,
        (project_id,),
    )


clear_project_reason = clear_project_decide


# ── Worker lease expiry ────────────────────────────────────────────────

def expire_workers(conn: sqlite3.Connection, project_id: str | None = None) -> None:
    """Fence elapsed strict executions, then clean up pointer-free legacy workers."""
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    now = utcnow()
    strict_query = """
        SELECT e.execution_id, e.project_id, e.step_id, e.worker, e.generation
        FROM executions e
        JOIN projects p ON p.id = e.project_id
        WHERE p.protocol_mode = 'strict_v1'
          AND e.kind = 'execute'
          AND e.status IN ('claimed', 'running')
          AND e.revoked_at IS NULL
          AND e.lease_expires_at IS NOT NULL
          AND e.lease_expires_at <= ?
        ORDER BY e.project_id, e.rowid
    """
    strict_params: tuple = (now,)
    if project_id is not None:
        strict_query = strict_query.replace(
            "WHERE ", "WHERE e.project_id = ? AND ", 1
        )
        strict_params = (project_id, now)

    for execution in conn.execute(strict_query, strict_params).fetchall():
        expired = conn.execute(
            "UPDATE executions SET status = 'expired', finished_at = ?, revoked_at = ?, "
            "reason = 'lease_expired' WHERE execution_id = ? AND project_id = ? "
            "AND kind = 'execute' AND status IN ('claimed', 'running') "
            "AND revoked_at IS NULL AND lease_expires_at IS NOT NULL "
            "AND lease_expires_at <= ?",
            (
                now,
                now,
                execution["execution_id"],
                execution["project_id"],
                now,
            ),
        )
        if expired.rowcount != 1:
            continue
        step_state = conn.execute(
            "SELECT generation, active_execution_id FROM steps WHERE id = ? AND project_id = ?",
            (execution["step_id"], execution["project_id"]),
        ).fetchone()
        if step_state is not None and step_state["active_execution_id"] == execution["execution_id"]:
            if step_state["generation"] != execution["generation"]:
                raise RuntimeError("active execution generation mismatch during expiry")
            fenced = conn.execute(
                "UPDATE steps SET generation = generation + 1, active_execution_id = NULL, "
                "worker = NULL, last_heartbeat_at = NULL, reconciliation_required = 1 "
                "WHERE id = ? AND project_id = ? AND generation = ? "
                "AND active_execution_id = ?",
                (
                    execution["step_id"],
                    execution["project_id"],
                    execution["generation"],
                    execution["execution_id"],
                ),
            )
            if fenced.rowcount != 1:
                raise RuntimeError("active execution pointer changed during expiry")
        conn.execute(
            "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
            (execution["project_id"],),
        )
        event_seq = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?",
            (execution["project_id"],),
        ).fetchone()["event_seq"]
        conn.execute(
            "INSERT INTO events "
            "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, ?, 'execution.expired', ?, 'system:lease-expiry', ?, ?)",
            (
                execution["project_id"],
                event_seq,
                execution["execution_id"],
                now,
                json.dumps(
                    {"step_id": execution["step_id"], "reason": "lease_expired"},
                    separators=(",", ":"),
                ),
            ),
        )

    expire_compatibility_step_leases(conn, project_id, now=now)


def expire_compatibility_step_leases(
    conn: sqlite3.Connection, project_id: str | None, *, now: str,
) -> None:
    """Only a pointer-free worker lease can be cleared from its Step heartbeat."""
    timeout = get_step_timeout(conn)
    legacy_query = """
        UPDATE steps
        SET worker = NULL,
            last_heartbeat_at = NULL
        WHERE active_execution_id IS NULL
          AND to_fact_id IS NULL
          AND abandoned = 0
          AND worker IS NOT NULL
          AND last_heartbeat_at IS NOT NULL
          AND (julianday(?) - julianday(last_heartbeat_at)) * 86400 > ?
    """
    legacy_params: tuple = (now, timeout)
    if project_id is not None:
        legacy_query = legacy_query.replace("WHERE ", "WHERE project_id = ? AND ", 1)
        legacy_params = (project_id, now, timeout)
    conn.execute(legacy_query, legacy_params)


def expire_decide_leases(conn: sqlite3.Connection, project_id: str | None = None) -> None:
    timeout = get_decide_timeout(conn)
    now = utcnow()
    query = """
        UPDATE projects
        SET decide_worker = NULL,
            decide_trigger = NULL,
            decide_started_at = NULL,
            decide_last_heartbeat_at = NULL
        WHERE decide_worker IS NOT NULL
          AND decide_last_heartbeat_at IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM executions e
              WHERE e.project_id = projects.id
                AND e.kind = 'decide'
                AND e.status IN ('claimed', 'running')
                AND e.generation = projects.decide_generation
                AND e.worker = projects.decide_worker
          )
          AND (julianday(?) - julianday(decide_last_heartbeat_at)) * 86400 > ?
    """
    params: tuple = (now, timeout)
    if project_id is not None:
        query = query.replace("WHERE ", "WHERE id = ? AND ", 1)
        params = (project_id, now, timeout)
    conn.execute(query, params)


expire_reason_leases = expire_decide_leases


# ── Legacy complete helpers (backward compat) ──────────────────────────

def get_completion_step_or_409(conn: sqlite3.Connection, project_id: str) -> sqlite3.Row:
    """Find the step that completed the final goal (backward compat)."""
    rows = conn.execute(
        "SELECT * FROM steps WHERE project_id = ? AND to_fact_id = 'goal'",
        (project_id,),
    ).fetchall()
    if not rows:
        raise HTTPException(409, "Completed project is missing its completion step")
    if len(rows) != 1:
        raise HTTPException(409, "Completed project has multiple completion steps")
    return rows[0]


get_completion_intent_or_409 = get_completion_step_or_409


def validate_goal_not_in_sources(fact_ids: list[str]) -> None:
    """Legacy guard — no longer enforced since 'goal' is not a fact."""
    pass
