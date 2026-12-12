from __future__ import annotations

from fastapi import APIRouter, HTTPException

from cairn.server import db
from cairn.server.models import Fact
from cairn.server.services import active_project, build_project

router = APIRouter()


@router.get("/projects/{project_id}/facts", response_model=list[Fact])
def list_facts(project_id: str):
    with db.get_conn() as conn:
        return build_project(conn, project_id).facts


@router.delete("/projects/{project_id}/facts/{fact_id}", status_code=204)
def delete_fact(project_id: str, fact_id: str):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        active_project(conn, project_id)
        if fact_id == "origin":
            raise HTTPException(409, "Origin Fact cannot be deleted")
        result = conn.execute("DELETE FROM facts WHERE project_id=? AND id=?", (project_id, fact_id))
        if result.rowcount != 1:
            raise HTTPException(404, "Fact not found")
        conn.execute("DELETE FROM fact_sources WHERE project_id=? AND source_fact_id=?", (project_id, fact_id))
        conn.execute("DELETE FROM step_sources WHERE project_id=? AND fact_id=?", (project_id, fact_id))
        conn.execute("DELETE FROM goal_sources WHERE project_id=? AND fact_id=?", (project_id, fact_id))
        conn.execute(
            "UPDATE steps SET to_fact_id=NULL, concluded_at=NULL, abandoned=1 "
            "WHERE project_id=? AND to_fact_id=?",
            (project_id, fact_id),
        )
