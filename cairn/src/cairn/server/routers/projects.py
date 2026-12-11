from __future__ import annotations

import hashlib
import uuid

import rfc8785
from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel

from cairn.server import db
from cairn.server.models import CreateProjectRequest, DecideClaimRequest, ProjectDetail, ProjectMeta, ProjectSummary, WorkerRequest
from cairn.server.services import build_project, get_project, lease_expired, lease_time, project_meta, utcnow

router = APIRouter()


def execution_headers(row, *, revisions: dict[str, int] | None = None) -> dict[str, str]:
    headers = {
        "X-Rabbit-Execution-Id": row["id"],
        "X-Rabbit-Project-Epoch": "0",
        "X-Rabbit-Generation": str(row["generation"]),
        "X-Rabbit-Lease-Expires-At": row["lease_expires_at"],
        "X-Rabbit-Receipt-Replayed": "false",
    }
    if revisions:
        headers |= {
            "X-Rabbit-Knowledge-Revision": str(revisions["knowledge_revision"]),
            "X-Rabbit-Planning-Revision": str(revisions["planning_revision"]),
            "X-Rabbit-Event-Seq": str(revisions["event_seq"]),
        }
    if row["snapshot_sha256"]:
        headers["X-Rabbit-Snapshot-SHA256"] = row["snapshot_sha256"]
    return headers


@router.get("/projects", response_model=list[ProjectSummary])
def list_projects():
    with db.get_conn() as conn:
        rows = conn.execute("SELECT * FROM projects ORDER BY created_at,id").fetchall()
        result = []
        for row in rows:
            counts = conn.execute(
                "SELECT (SELECT count(*) FROM facts WHERE project_id=?),"
                "(SELECT count(*) FROM steps WHERE project_id=?),"
                "(SELECT count(*) FROM steps WHERE project_id=? AND concluded_at IS NULL AND worker IS NOT NULL),"
                "(SELECT count(*) FROM steps WHERE project_id=? AND concluded_at IS NULL AND worker IS NULL AND abandoned=0),"
                "(SELECT count(*) FROM goals WHERE project_id=?),"
                "(SELECT count(*) FROM findings WHERE project_id=?),"
                "(SELECT count(*) FROM hints WHERE project_id=?)",
                (row["id"],) * 7,
            ).fetchone()
            meta = project_meta(row).model_dump()
            result.append(ProjectSummary(
                **meta, fact_count=counts[0], step_count=counts[1], working_step_count=counts[2],
                unclaimed_step_count=counts[3], goal_count=counts[4], finding_count=counts[5],
                hint_count=counts[6],
                knowledge_revision=row["knowledge_revision"], planning_revision=row["planning_revision"],
                event_seq=row["event_seq"], decide_generation=row["decide_generation"],
            ))
        return result


@router.post("/projects", response_model=ProjectDetail, status_code=201)
def create_project(body: CreateProjectRequest):
    if not body.title.strip() or not body.origin.strip() or not body.goal.strip():
        raise HTTPException(422, "title, origin, and goal are required")
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute("UPDATE counters SET value=value+1 WHERE name='project'")
        project_id = f"proj_{conn.execute('SELECT value FROM counters WHERE name=\'project\'').fetchone()[0]:03d}"
        conn.execute(
            "INSERT INTO projects(id,title,bootstrap_enabled,created_at) VALUES(?,?,?,?)",
            (project_id, body.title.strip(), body.bootstrap_enabled, now),
        )
        conn.execute(
            "INSERT INTO facts(id,project_id,description,kind,created_at) VALUES('origin',?,?, 'observation',?)",
            (project_id, body.origin.strip(), now),
        )
        conn.execute(
            "INSERT INTO goals(id,project_id,description,created_at) VALUES('g001',?,?,?)",
            (project_id, body.goal.strip(), now),
        )
        conn.execute("INSERT INTO scoped_counters VALUES(?, 'goal', 1)", (project_id,))
        return build_project(conn, project_id)


@router.get("/projects/{project_id}", response_model=ProjectDetail)
def read_project(project_id: str):
    with db.get_conn() as conn:
        return build_project(conn, project_id)


@router.delete("/projects/{project_id}", status_code=204)
def delete_project(project_id: str):
    with db.get_conn() as conn:
        get_project(conn, project_id)
        conn.execute("DELETE FROM projects WHERE id=?", (project_id,))


@router.put("/projects/{project_id}/status", response_model=ProjectMeta)
def set_status(project_id: str, status: str):
    if status not in {"active", "stopped", "completed"}:
        raise HTTPException(422, "Invalid status")
    with db.get_conn() as conn:
        get_project(conn, project_id)
        conn.execute("UPDATE projects SET status=? WHERE id=?", (status, project_id))
        return project_meta(get_project(conn, project_id))


def _claim_decision(project_id: str, body: DecideClaimRequest, response: Response):
    now = utcnow()
    with db.get_conn() as conn:
        project = get_project(conn, project_id)
        if project["status"] != "active":
            raise HTTPException(403, f"Project is {project['status']}")
        active = conn.execute(
            "SELECT * FROM executions WHERE project_id=? AND kind='decide' AND status IN ('claimed','running')",
            (project_id,),
        ).fetchone()
        if active and lease_expired(active["lease_expires_at"], now):
            conn.execute(
                "UPDATE executions SET status='expired',finished_at=? WHERE id=?", (now, active["id"])
            )
            conn.execute(
                "UPDATE projects SET decide_worker=NULL,decide_trigger=NULL,decide_started_at=NULL,"
                "decide_last_heartbeat_at=NULL WHERE id=?",
                (project_id,),
            )
            project = get_project(conn, project_id)
            active = None
        if active:
            raise HTTPException(409, "Decision already claimed")
        generation = project["decide_generation"] + 1
        event_seq = project["event_seq"] + 1
        conn.execute(
            "UPDATE projects SET decide_worker=?,decide_trigger=?,decide_started_at=?,"
            "decide_last_heartbeat_at=?,decide_generation=?,event_seq=? WHERE id=?",
            (body.worker, body.trigger, now, now, generation, event_seq, project_id),
        )
        snapshot = rfc8785.dumps(build_project(conn, project_id).model_dump(mode="json", by_alias=True))
        digest = hashlib.sha256(snapshot).hexdigest()
        execution_id = str(uuid.uuid4())
        expires = lease_time()
        conn.execute(
            "INSERT INTO executions(id,project_id,kind,status,worker,generation,created_at,started_at,lease_expires_at,input_snapshot,snapshot_sha256) "
            "VALUES(?,?,'decide','running',?,?,?,?,?,?,?)",
            (execution_id, project_id, body.worker, generation, now, now, expires, snapshot, digest),
        )
        execution = conn.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
        revisions = dict(conn.execute(
            "SELECT knowledge_revision,planning_revision,event_seq FROM projects WHERE id=?", (project_id,)
        ).fetchone())
        response.headers.update(execution_headers(execution, revisions=revisions))
        return project_meta(get_project(conn, project_id))


@router.post("/projects/{project_id}/decisions/claim", response_model=ProjectMeta)
def claim_decision(project_id: str, body: DecideClaimRequest, response: Response):
    return _claim_decision(project_id, body, response)


@router.get("/projects/{project_id}/decisions/{execution_id}/snapshot")
def decision_snapshot(project_id: str, execution_id: str):
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT input_snapshot FROM executions WHERE id=? AND project_id=? AND kind='decide'",
            (execution_id, project_id),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "Decision not found")
        return Response(content=row[0], media_type="application/json")


@router.post("/projects/{project_id}/decide/claim", response_model=ProjectMeta)
def claim_decide(project_id: str, body: DecideClaimRequest, response: Response):
    return _claim_decision(project_id, body, response)


@router.post("/projects/{project_id}/decide/heartbeat", response_model=ProjectMeta)
def heartbeat_decide(project_id: str, request: Request, response: Response):
    execution_id = request.headers.get("X-Rabbit-Execution-Id")
    generation = request.headers.get("X-Rabbit-Generation")
    if not execution_id or not generation or not generation.isdigit():
        raise HTTPException(409, "Execution identity required")
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        project = get_project(conn, project_id)
        execution = conn.execute(
            "SELECT * FROM executions WHERE id=? AND project_id=? AND kind='decide'",
            (execution_id, project_id),
        ).fetchone()
        if (
            execution is None
            or execution["generation"] != int(generation)
            or execution["status"] not in {"claimed", "running"}
            or project["decide_worker"] != execution["worker"]
        ):
            raise HTTPException(409, "Decision identity is stale")
        now = utcnow()
        updated_execution = conn.execute(
            "UPDATE executions SET status='running',started_at=COALESCE(started_at,?),"
            "lease_expires_at=? WHERE id=? AND status IN ('claimed','running')",
            (now, lease_time(), execution_id),
        )
        if updated_execution.rowcount != 1:
            raise HTTPException(409, "Decision identity is stale")
        conn.execute(
            "UPDATE projects SET decide_last_heartbeat_at=? WHERE id=?", (now, project_id)
        )
        updated = conn.execute(
            "SELECT * FROM executions WHERE id=?", (execution_id,)
        ).fetchone()
        revisions = dict(conn.execute(
            "SELECT knowledge_revision,planning_revision,event_seq FROM projects WHERE id=?",
            (project_id,),
        ).fetchone())
        response.headers.update(execution_headers(updated, revisions=revisions))
        return project_meta(get_project(conn, project_id))


@router.post("/projects/{project_id}/decide/release", response_model=ProjectMeta)
def release_decide(project_id: str, body: WorkerRequest):
    with db.get_conn() as conn:
        row = get_project(conn, project_id)
        if row["decide_worker"] not in {None, body.worker}:
            raise HTTPException(409, "Decision is owned by another worker")
        conn.execute(
            "UPDATE projects SET decide_worker=NULL,decide_trigger=NULL,decide_started_at=NULL,decide_last_heartbeat_at=NULL WHERE id=?",
            (project_id,),
        )
        conn.execute(
            "UPDATE executions SET status='cancelled',finished_at=? WHERE project_id=? AND kind='decide' AND status IN ('claimed','running')",
            (utcnow(), project_id),
        )
        return project_meta(get_project(conn, project_id))


# ── Additional project endpoints (frontend support) ──────────────────

@router.get("/projects/{project_id}/export")
def export_project_data(project_id: str):
    """Export project data as JSON."""
    from cairn.server import db as _db
    with _db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, title, status, created_at FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        steps = conn.execute(
            "SELECT id, description, worker, concluded_at, created_at FROM steps WHERE project_id=?",
            (project_id,),
        ).fetchall()
        facts = conn.execute(
            "SELECT id, description, producer_step_id, created_at FROM facts WHERE project_id=?",
            (project_id,),
        ).fetchall()
        goals = conn.execute(
            "SELECT id, description, status, created_at FROM goals WHERE project_id=?",
            (project_id,),
        ).fetchall()
    return {
        "project": dict(project),
        "goals": [dict(g) for g in goals],
        "steps": [dict(s) for s in steps],
        "facts": [dict(f) for f in facts],
    }


class ReopenBody(BaseModel):
    reason: str = ""


@router.post("/projects/{project_id}/reopen")
def reopen_project(project_id: str, body: ReopenBody):
    """Reopen a completed project."""
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        if project["status"] != "completed":
            raise HTTPException(409, "Project is not completed")
        conn.execute("UPDATE projects SET status='active' WHERE id=?", (project_id,))
    return {"accepted": True}


def _execution_trace_list_item(row) -> dict:
    return {
        "execution_id": row["id"],
        "execution_kind": row["kind"],
        "step_id": row["step_id"],
        "status": row["status"],
        "worker": row["worker"],
        "trace_created_at": row["created_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
    }


def _execution_trace_document(row) -> dict:
    return {
        **_execution_trace_list_item(row),
        "version": 1,
        "diagnostic_only": True,
        "redaction": "credentials_removed",
        "complete": False,
        "summary": {
            "parse_errors": None,
            "phase_count": 1,
            "tool_count": None,
            "truncated": False,
        },
        "phases": [
            {
                "phase": row["kind"],
                "returncode": None,
                "timed_out": False,
                "cancelled": row["status"] == "cancelled",
                "cancel_reason": None,
                "stream_truncated": False,
                "event_lines": 0,
                "parse_errors": None,
                "tools": [],
            }
        ],
    }


@router.get("/projects/{project_id}/execution-traces")
def list_project_execution_traces(project_id: str):
    """List execution traces for the project."""
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? ORDER BY created_at DESC LIMIT 100",
            (project_id,),
        ).fetchall()
    return [_execution_trace_list_item(row) for row in rows]


@router.get("/projects/{project_id}/executions/{execution_id}/trace")
def get_project_execution_trace(project_id: str, execution_id: str):
    """Get a single execution trace."""
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? AND id=?",
            (project_id, execution_id),
        ).fetchone()
    if not row:
        raise HTTPException(404, "Execution not found")
    return _execution_trace_document(row)


class TitleBody(BaseModel):
    title: str


@router.put("/projects/{project_id}/title")
def update_project_title(project_id: str, body: TitleBody):
    """Update a project title."""
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET title=? WHERE id=?", (body.title, project_id))
    return {"accepted": True}


class CompleteBody(BaseModel):
    description: str = ""


@router.post("/projects/{project_id}/complete")
def complete_project(project_id: str, body: CompleteBody):
    """Mark a project as completed."""
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        conn.execute("UPDATE projects SET status='completed' WHERE id=?", (project_id,))
    return {"accepted": True}
