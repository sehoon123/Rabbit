from __future__ import annotations

import json
import os
import secrets
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from cairn.server import db
from cairn.server.routers.auth import current_user

router = APIRouter(prefix="/api", tags=["web-api"])


def _dispatch_workers() -> list[dict]:
    for path in (
        Path(os.environ.get("CAIRN_DISPATCH_CONFIG", "")),
        Path.home() / "Library/Application Support/Rabbit/local/dispatch.yaml",
    ):
        if not path.is_file():
            continue
        try:
            import yaml
            with open(path) as f:
                config = yaml.safe_load(f)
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
        except Exception:
            continue
    return []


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
    return {"config": "", "source": "dispatch.yaml"}


class WorkersConfigBody(BaseModel):
    config: str = ""


@router.put("/workers/config")
def update_workers_config(body: WorkersConfigBody):
    path = Path.home() / "Library/Application Support/Rabbit/local/dispatch.yaml"
    if path.parent.is_dir():
        path.write_text(body.config)
    return {"accepted": True}


@router.post("/workers/config/test")
def test_workers_config(body: WorkersConfigBody):
    try:
        import yaml
        yaml.safe_load(body.config)
        return {"accepted": True, "valid": True}
    except Exception as e:
        return {"accepted": False, "valid": False, "error": str(e)}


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
    _ensure_users_table()
    import secrets as _secrets
    salt = _secrets.token_hex(16)
    new_hash = _hash_password(body.new_password, salt)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE web_users SET password_hash=?, password_salt=? WHERE id=?",
            (new_hash, salt, user["id"]),
        )
    return {"accepted": True}
