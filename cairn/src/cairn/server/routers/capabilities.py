from __future__ import annotations

from fastapi import APIRouter, HTTPException

from cairn.server import db
from cairn.server.models import (
    Capability,
    CapabilityStatus,
    CreateCapabilityRequest,
)
from cairn.server.services import active_project, get_project, next_id, utcnow

router = APIRouter(tags=["capabilities"])


def _capability_model(row) -> Capability:
    return Capability(**dict(row))


@router.post("/projects/{project_id}/capabilities", response_model=Capability, status_code=201)
def create_capability(project_id: str, body: CreateCapabilityRequest):
    """Store a capability pointer, never the pointed-to secret or artifact content."""
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        active_project(conn, project_id)
        value_exists = conn.execute(
            "SELECT 1 FROM facts WHERE project_id=? AND id=? "
            "UNION ALL SELECT 1 FROM artifacts WHERE project_id=? AND id=? LIMIT 1",
            (project_id, body.value_ref, project_id, body.value_ref),
        ).fetchone()
        if value_exists is None:
            raise HTTPException(422, "value_ref must identify a Fact or artifact in this project")
        if body.source_fact_id is not None and conn.execute(
            "SELECT 1 FROM facts WHERE project_id=? AND id=?",
            (project_id, body.source_fact_id),
        ).fetchone() is None:
            raise HTTPException(404, "Source Fact not found")

        existing = conn.execute(
            "SELECT id FROM capabilities "
            "WHERE project_id=? AND type=? AND scope IS ? AND value_ref=? AND status='active'",
            (project_id, body.type, body.scope, body.value_ref),
        ).fetchone()
        if existing is not None:
            capability_id = existing["id"]
            conn.execute(
                "UPDATE capabilities SET acquired_at=?, source_fact_id=COALESCE(source_fact_id, ?) "
                "WHERE project_id=? AND id=?",
                (now, body.source_fact_id, project_id, capability_id),
            )
        else:
            capability_id = next_id(conn, project_id, "capability", "c")
            conn.execute(
                "INSERT INTO capabilities("
                "id,project_id,type,value_ref,scope,source_fact_id,acquired_at,status"
                ") VALUES(?,?,?,?,?,?,?,'active')",
                (
                    capability_id,
                    project_id,
                    body.type,
                    body.value_ref,
                    body.scope,
                    body.source_fact_id,
                    now,
                ),
            )

        row = conn.execute(
            "SELECT * FROM capabilities WHERE project_id=? AND id=?",
            (project_id, capability_id),
        ).fetchone()
        return _capability_model(row)


@router.get("/projects/{project_id}/capabilities", response_model=list[Capability])
def list_capabilities(project_id: str, status: CapabilityStatus = "active"):
    with db.get_conn() as conn:
        get_project(conn, project_id)
        rows = conn.execute(
            "SELECT * FROM capabilities WHERE project_id=? AND status=? ORDER BY acquired_at,id",
            (project_id, status),
        ).fetchall()
        return [_capability_model(row) for row in rows]
