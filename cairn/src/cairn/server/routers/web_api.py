from __future__ import annotations

import json
import os
from pathlib import Path

from fastapi import APIRouter

from cairn.server import db

router = APIRouter(prefix="/api", tags=["web-api"])


def _dispatch_config_workers() -> list[dict]:
    candidates = [
        Path(os.environ.get("CAIRN_DISPATCH_CONFIG", "")),
        Path.home() / "Library/Application Support/Rabbit/local/dispatch.yaml",
    ]
    for path in candidates:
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


@router.get("/workers")
def list_workers():
    return _dispatch_config_workers()


@router.get("/workers/observability")
def workers_observability():
    workers = _dispatch_config_workers()
    online = sum(1 for w in workers if w["status"] in ("idle", "busy"))
    busy = sum(1 for w in workers if w["status"] == "busy")
    idle = sum(1 for w in workers if w["status"] == "idle")
    return {
        "summary": {
            "total": len(workers),
            "online": online,
            "busy": busy,
            "idle": idle,
            "offline": len(workers) - online,
        }
    }


@router.get("/vulnerabilities")
def list_vulnerabilities():
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT f.id, f.project_id, f.kind, f.description, f.producer_step_id, f.created_at "
            "FROM facts f WHERE f.kind = 'observation' AND f.description LIKE '%vulnerab%' "
            "ORDER BY f.created_at DESC LIMIT 200"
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
            "kind": "security_vulnerability",
            "title": (row["description"] or "Finding")[:100],
            "description": row["description"] or "",
            "severity": "info",
            "discovered_at": row["created_at"],
            "data": {},
        }
        for row in rows
    ]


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
