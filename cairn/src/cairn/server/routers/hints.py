from __future__ import annotations

from fastapi import APIRouter

from cairn.server import db
from cairn.server.models import CreateHintRequest, Hint
from cairn.server.services import get_project, next_id, utcnow

router = APIRouter()


@router.post("/projects/{project_id}/hints", response_model=Hint, status_code=201)
def create_hint(project_id: str, body: CreateHintRequest):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        get_project(conn, project_id)
        hint_id = next_id(conn, project_id, "hint", "h")
        now = utcnow()
        creator = body.creator or "Human"
        conn.execute(
            "INSERT INTO hints(id,project_id,content,creator,created_at) VALUES(?,?,?,?,?)",
            (hint_id, project_id, body.content.strip(), creator, now),
        )
        return Hint(id=hint_id, content=body.content.strip(), creator=creator, created_at=now)
