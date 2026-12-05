from __future__ import annotations

from fastapi import APIRouter, HTTPException

from cairn.server import db
from cairn.server.models import Fact
from cairn.server.services import build_project

router = APIRouter()


@router.get("/projects/{project_id}/facts", response_model=list[Fact])
def list_facts(project_id: str):
    with db.get_conn() as conn:
        return build_project(conn, project_id).facts


@router.delete("/projects/{project_id}/facts/{fact_id}", status_code=204)
def delete_fact(project_id: str, fact_id: str):
    if fact_id == "origin":
        raise HTTPException(409, "Origin Fact cannot be deleted")
    with db.get_conn() as conn:
        result = conn.execute("DELETE FROM facts WHERE project_id=? AND id=?", (project_id, fact_id))
        if result.rowcount != 1:
            raise HTTPException(404, "Fact not found")
