from __future__ import annotations

import base64
import hashlib
import json
import uuid

from fastapi import APIRouter, HTTPException, Request, Response

from cairn.server import db
from cairn.server.models import ArtifactMetadata, RegisterArtifactRequest
from cairn.server.services import utcnow

router = APIRouter()


def _metadata(row) -> ArtifactMetadata:
    return ArtifactMetadata(
        artifact_id=row["id"], project_id=row["project_id"], execution_id=row["execution_id"],
        kind=row["kind"], media_type=row["media_type"], byte_length=row["byte_length"],
        sha256=row["sha256"], redaction=row["redaction"],
        provenance=json.loads(row["provenance_json"]) if row["provenance_json"] else None,
        created_at=row["created_at"],
    )


@router.post("/projects/{project_id}/artifacts", response_model=ArtifactMetadata, status_code=201)
def register_artifact(project_id: str, body: RegisterArtifactRequest, request: Request):
    execution_id = request.headers.get("X-Rabbit-Execution-Id")
    if not execution_id:
        raise HTTPException(409, "Execution identity required")
    try:
        content = base64.b64decode(body.content_base64, validate=True)
    except ValueError:
        raise HTTPException(422, "Invalid artifact content")
    digest = hashlib.sha256(content).hexdigest()
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE id=? AND project_id=?", (execution_id, project_id)
        ).fetchone()
        if execution is None or execution["status"] not in {"claimed", "running"}:
            raise HTTPException(409, "Execution is not active")
        artifact_id = "art_" + uuid.uuid4().hex
        conn.execute(
            "INSERT INTO artifacts(id,project_id,execution_id,kind,media_type,byte_length,sha256,content,redaction,provenance_json,created_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (artifact_id, project_id, execution_id, body.kind, body.media_type, len(content), digest,
             content, body.redaction, json.dumps(body.provenance) if body.provenance else None, utcnow()),
        )
        return _metadata(conn.execute("SELECT * FROM artifacts WHERE id=?", (artifact_id,)).fetchone())


@router.get("/projects/{project_id}/artifacts/{artifact_id}", response_model=ArtifactMetadata)
def artifact_metadata(project_id: str, artifact_id: str):
    with db.get_conn() as conn:
        row = conn.execute("SELECT * FROM artifacts WHERE id=? AND project_id=?", (artifact_id, project_id)).fetchone()
        if row is None:
            raise HTTPException(404, "Artifact not found")
        return _metadata(row)


@router.get("/projects/{project_id}/artifacts/{artifact_id}/content")
def artifact_content(project_id: str, artifact_id: str):
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT content,media_type FROM artifacts WHERE id=? AND project_id=?", (artifact_id, project_id)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "Artifact not found")
        return Response(content=row["content"], media_type=row["media_type"])
