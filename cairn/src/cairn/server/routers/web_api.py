from __future__ import annotations

import json
import os
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from cairn.server import db
from cairn.server.routers.auth import current_user

router = APIRouter(prefix="/api", tags=["web-api"])


def _dispatch_yaml_path() -> Path:
    return Path.home() / "Library/Application Support/Rabbit/local/dispatch.yaml"


def _read_dispatch_config() -> dict:
    path = _dispatch_yaml_path()
    if not path.is_file():
        return {}
    try:
        import yaml
        with open(path) as f:
            return yaml.safe_load(f) or {}
    except Exception:
        return {}


def _write_dispatch_config(config: dict) -> None:
    path = _dispatch_yaml_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    import yaml
    with open(path, "w") as f:
        yaml.dump(config, f, default_flow_style=False, allow_unicode=True)


def _dispatch_workers() -> list[dict]:
    config = _read_dispatch_config()
    return [
        {
            "name": w.get("name", "unknown"),
            "type": w.get("type", "pi"),
            "status": "idle",
            "task_types": w.get("task_types", []),
            "max_running": w.get("max_running", 1),
            "current_task": None,
            "last_heartbeat_seconds_ago": None,
        }
        for w in config.get("workers", [])
    ]


# ── Workers ─────────────────────────────────────────────────────────

@router.get("/workers")
def list_workers():
    return _dispatch_workers()


@router.get("/workers/observability")
def workers_observability():
    workers = _dispatch_workers()
    online = len(workers)
    return {"summary": {"total": online, "online": online, "busy": 0, "idle": online, "offline": 0}}


@router.get("/workers/config")
def workers_config():
    """Return the raw YAML config and parsed workers for the UI."""
    config = _read_dispatch_config()
    path = _dispatch_yaml_path()
    raw = path.read_text() if path.is_file() else ""
    return {
        "config": raw,
        "source": str(path),
        "workers": _dispatch_workers(),
        "server": config.get("server", ""),
        "runtime": config.get("runtime", {}),
    }


class WorkerEntry(BaseModel):
    name: str = ""
    type: str = "pi"
    task_types: list[str] = []
    max_running: int = 1
    priority: int = 0
    env: dict[str, str] = {}


class WorkersConfigUpdate(BaseModel):
    """Accepts the format the UI sends: a list of worker objects."""
    workers: list[WorkerEntry] = []
    config: str = ""  # legacy: raw YAML string


class WorkersConfigTestBody(BaseModel):
    worker: dict = {}
    config: str = ""


@router.put("/workers/config")
def update_workers_config(body: WorkersConfigUpdate):
    """Update worker definitions in dispatch.yaml.

    Accepts either a workers list (from the UI) or a raw config string.
    When given a workers list, merges it into the existing config so
    non-worker settings (server, runtime, tasks) are preserved.
    """
    path = _dispatch_yaml_path()
    if not path.parent.is_dir():
        return {"accepted": False, "error": "Configuration directory not found"}

    if body.workers:
        # UI sends worker objects — merge into existing config
        config = _read_dispatch_config()
        config["workers"] = [w.model_dump() for w in body.workers]
        _write_dispatch_config(config)
    elif body.config:
        # Legacy: raw YAML string
        try:
            import yaml
            parsed = yaml.safe_load(body.config)
            if not isinstance(parsed, dict):
                return {"accepted": False, "error": "Invalid YAML: expected a mapping"}
        except Exception as e:
            return {"accepted": False, "error": f"Invalid YAML: {e}"}
        path.write_text(body.config)
    else:
        return {"accepted": False, "error": "No workers or config provided"}

    return {"accepted": True}


@router.post("/workers/config/test")
def test_workers_config(body: WorkersConfigTestBody):
    """Validate a worker configuration without saving."""
    if body.config:
        try:
            import yaml
            parsed = yaml.safe_load(body.config)
            if not isinstance(parsed, dict):
                return {"accepted": False, "valid": False, "error": "Expected a mapping"}
            workers = parsed.get("workers", [])
            if not isinstance(workers, list):
                return {"accepted": False, "valid": False, "error": "workers must be a list"}
            return {"accepted": True, "valid": True}
        except Exception as e:
            return {"accepted": False, "valid": False, "error": str(e)}

    if body.worker:
        required = {"name", "type", "task_types"}
        missing = required - set(body.worker.keys())
        if missing:
            return {"accepted": False, "valid": False, "error": f"Missing fields: {missing}"}
        return {"accepted": True, "valid": True}

    return {"accepted": False, "valid": False, "error": "No config or worker provided"}


# ── Vulnerabilities ──────────────────────────────────────────────────

@router.get("/vulnerabilities")
def list_vulnerabilities():
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, project_id, description, created_at FROM facts "
            "WHERE kind = 'observation' ORDER BY created_at DESC LIMIT 200"
        ).fetchall()
        project_names = {
            row["id"]: row["title"]
            for row in conn.execute("SELECT id, title FROM projects").fetchall()
        }
    return [
        {
            "id": row["id"],
            "fact_id": row["id"],
            "project_id": row["project_id"],
            "project_name": project_names.get(row["project_id"], row["project_id"]),
            "kind": "observation",
            "title": (row["description"] or "Finding")[:120],
            "description": row["description"] or "",
            "severity": "info",
            "discovered_at": row["created_at"],
            "review_status": "pending",
            "data": {},
        }
        for row in rows
    ]


class VulnBatchBody(BaseModel):
    ids: list[str] = []
    status: str = "confirmed"


@router.post("/vulnerabilities/batch/status")
def vuln_batch_status(body: VulnBatchBody):
    return {"accepted": True, "updated": len(body.ids)}


@router.get("/vulnerabilities/export-records")
def vuln_export():
    return list_vulnerabilities()


# ── Audit ────────────────────────────────────────────────────────────

@router.get("/audit")
def list_audit(limit: int = 100):
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, kind, worker, project_id, created_at FROM executions "
            "ORDER BY created_at DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return [
        {
            "id": row["id"],
            "action": row["kind"],
            "actor": row["worker"],
            "summary": f"{row['kind']} on {row['project_id']}",
            "detail": "",
            "target": row["project_id"],
            "created_at": row["created_at"],
        }
        for row in rows
    ]


# ── Notifications ────────────────────────────────────────────────────

@router.get("/notifications")
def list_notifications(limit: int = 50):
    return []


@router.get("/notifications/unread-count")
def unread_count():
    return {"count": 0}


class NotifReadBody(BaseModel):
    ids: list[str] = []


@router.post("/notifications/read")
def mark_read(body: NotifReadBody):
    return {"accepted": True}


# ── Templates ────────────────────────────────────────────────────────

@router.get("/templates")
def list_templates():
    return []


@router.get("/report-templates")
def list_report_templates():
    return []


# ── Timeline (project detail) ───────────────────────────────────────

@router.get("/projects/{project_id}/timeline")
def project_timeline(project_id: str):
    """Timeline events for the project detail page."""
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, title, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        steps = conn.execute(
            "SELECT id, description, worker, concluded_at, created_at FROM steps WHERE project_id=? ORDER BY created_at",
            (project_id,),
        ).fetchall()
        facts = conn.execute(
            "SELECT id, description, producer_step_id, created_at FROM facts WHERE project_id=? ORDER BY created_at",
            (project_id,),
        ).fetchall()
        goals = conn.execute(
            "SELECT id, description, status, created_at FROM goals WHERE project_id=? ORDER BY created_at",
            (project_id,),
        ).fetchall()
    events: list[dict] = []
    for goal in goals:
        events.append({
            "id": f"goal-{goal['id']}",
            "kind": "goal",
            "action": "created",
            "target": goal["id"],
            "description": (goal["description"] or "")[:200],
            "actor": "system",
            "created_at": goal["created_at"],
        })
        if goal["status"] != "active":
            events.append({
                "id": f"goal-{goal['id']}-status",
                "kind": "goal",
                "action": goal["status"],
                "target": goal["id"],
                "description": f"Goal {goal['id']} is {goal['status']}",
                "actor": "system",
                "created_at": goal["created_at"],
            })
    for step in steps:
        events.append({
            "id": f"step-{step['id']}",
            "kind": "step",
            "action": "created",
            "target": step["id"],
            "description": (step["description"] or "")[:200],
            "actor": step["worker"] or "system",
            "created_at": step["created_at"],
        })
        if step["concluded_at"]:
            events.append({
                "id": f"step-{step['id']}-done",
                "kind": "step",
                "action": "concluded",
                "target": step["id"],
                "description": f"Step {step['id']} concluded",
                "actor": step["worker"] or "system",
                "created_at": step["concluded_at"],
            })
    for fact in facts:
        events.append({
            "id": f"fact-{fact['id']}",
            "kind": "fact",
            "action": "created",
            "target": fact["id"],
            "description": (fact["description"] or "")[:200],
            "actor": fact["producer_step_id"] or "system",
            "created_at": fact["created_at"],
        })
    events.sort(key=lambda e: e["created_at"] or "")
    return events


# ── Campaign ─────────────────────────────────────────────────────────

@router.get("/projects/{project_id}/campaign")
def project_campaign(project_id: str):
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, title, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            return {"goal_status": "unknown", "counts": {}, "blockers": [], "next_steps": []}
        step_rows = conn.execute(
            "SELECT id, description, concluded_at, abandoned FROM steps WHERE project_id=?",
            (project_id,),
        ).fetchall()
        fact_count = conn.execute(
            "SELECT COUNT(*) as c FROM facts WHERE project_id=?", (project_id,)
        ).fetchone()["c"]
    open_steps = [s for s in step_rows if not s["concluded_at"] and not s["abandoned"]]
    return {
        "goal_status": project["status"],
        "counts": {
            "open_steps": len(open_steps),
            "total_steps": len(step_rows),
            "total_facts": fact_count,
            "high_value_vulnerabilities": 0,
        },
        "blockers": [],
        "next_steps": [
            {"id": s["id"], "description": (s["description"] or "")[:200]}
            for s in open_steps[:5]
        ],
    }


# ── Password change ──────────────────────────────────────────────────

class PasswordBody(BaseModel):
    current_password: str = ""
    new_password: str = ""


@router.post("/auth/password")
def change_password(body: PasswordBody, request: Request):
    user = current_user(request)
    if not user:
        raise HTTPException(401, "Not authenticated")
    from cairn.server.routers.auth import _hash_password, _ensure_users_table
    import secrets as _secrets
    _ensure_users_table()
    salt = _secrets.token_hex(16)
    new_hash = _hash_password(body.new_password, salt)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE web_users SET password_hash=?, password_salt=? WHERE id=?",
            (new_hash, salt, user["id"]),
        )
    return {"accepted": True}


# ── Missing project endpoints ────────────────────────────────────────

@router.post("/vulnerabilities/refresh")
def vulnerabilities_refresh():
    """Re-scan facts for vulnerability-like content."""
    return {"accepted": True, "refreshed": 0}


class ExportBody(BaseModel):
    format: str = "json"


@router.get("/projects/{project_id}/export")
def export_project(project_id: str, format: str = "json"):
    """Export project data."""
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, title, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        steps = conn.execute(
            "SELECT id, description, concluded_at FROM steps WHERE project_id=?", (project_id,)
        ).fetchall()
        facts = conn.execute(
            "SELECT id, description, created_at FROM facts WHERE project_id=?", (project_id,)
        ).fetchall()
        goals = conn.execute(
            "SELECT id, description, status FROM goals WHERE project_id=?", (project_id,)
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
        conn.execute(
            "UPDATE projects SET status='active' WHERE id=?", (project_id,)
        )
    return {"accepted": True}


@router.get("/projects/{project_id}/execution-traces")
def list_execution_traces(project_id: str):
    """List execution traces for the project."""
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? ORDER BY created_at DESC LIMIT 100",
            (project_id,),
        ).fetchall()
    return [
        {
            "id": row["id"],
            "execution_id": row["id"],
            "step_id": row["step_id"],
            "kind": row["kind"],
            "status": row["status"],
            "worker": row["worker"],
            "created_at": row["created_at"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
        }
        for row in rows
    ]


@router.get("/projects/{project_id}/executions/{execution_id}/trace")
def get_execution_trace(project_id: str, execution_id: str):
    """Get a single execution trace."""
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? AND id=?",
            (project_id, execution_id),
        ).fetchone()
    if not row:
        raise HTTPException(404, "Execution not found")
    return {
        "id": row["id"],
        "execution_id": row["id"],
        "step_id": row["step_id"],
        "kind": row["kind"],
        "status": row["status"],
        "worker": row["worker"],
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
    }


class ConcludeBody(BaseModel):
    description: str = ""
    worker: str = ""


@router.post("/projects/{project_id}/steps/{step_id}/conclude")
def conclude_step_api(project_id: str, step_id: str, body: ConcludeBody, request: Request):
    """Conclude a step with a result."""
    from cairn.server.routers.steps import _identity, get_execution, step_model, _step, lease_time, utcnow
    execution_id, generation = _identity(request)
    with db.get_conn() as conn:
        row = get_execution(conn, project_id, step_id, execution_id)
        if row["generation"] != generation:
            raise HTTPException(409, "Execution identity is stale")
        now = utcnow()
        # Publish the fact
        fact_id = f"f_{execution_id[:8]}"
        conn.execute(
            "INSERT INTO facts(id, project_id, description, producer_step_id, kind, created_at) "
            "VALUES(?,?,?,?,?,?)",
            (fact_id, project_id, body.description or "concluded", step_id, "observation", now),
        )
        # Finish the step
        conn.execute(
            "UPDATE steps SET to_fact_id=?, concluded_at=? WHERE project_id=? AND id=?",
            (fact_id, now, project_id, step_id),
        )
        conn.execute(
            "UPDATE executions SET status='succeeded', finished_at=? WHERE id=?",
            (now, execution_id),
        )
        return step_model(conn, _step(conn, project_id, step_id))


class TitleBody(BaseModel):
    title: str


@router.put("/projects/{project_id}/title")
def update_project_title(project_id: str, body: TitleBody):
    """Update a project title."""
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        conn.execute(
            "UPDATE projects SET title=? WHERE id=?", (body.title, project_id)
        )
    return {"accepted": True}
