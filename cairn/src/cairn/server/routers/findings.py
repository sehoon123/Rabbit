from __future__ import annotations

from fastapi import APIRouter, HTTPException

from cairn.server import db
from cairn.server.models import CreateFindingRequest, Finding, VerificationBody
from cairn.server.services import active_project, finding_model, get_project, next_id, utcnow

router = APIRouter(tags=["findings"])


@router.post("/projects/{project_id}/findings", response_model=Finding, status_code=201)
def create_finding(project_id: str, body: CreateFindingRequest):
    with db.get_conn() as conn:
        active_project(conn, project_id)
        if body.step_id is not None and conn.execute(
            "SELECT 1 FROM steps WHERE project_id=? AND id=?", (project_id, body.step_id)
        ).fetchone() is None:
            raise HTTPException(404, "Step not found")
        if body.fact_id is not None and conn.execute(
            "SELECT 1 FROM facts WHERE project_id=? AND id=?", (project_id, body.fact_id)
        ).fetchone() is None:
            raise HTTPException(404, "Fact not found")
        if body.evidence_artifact_id is not None and conn.execute(
            "SELECT 1 FROM artifacts WHERE project_id=? AND id=?",
            (project_id, body.evidence_artifact_id),
        ).fetchone() is None:
            raise HTTPException(404, "Artifact not found")

        finding_id = next_id(conn, project_id, "finding", "v")
        conn.execute(
            "INSERT INTO findings("
            "id,project_id,step_id,fact_id,kind,severity,title,description,location,"
            "evidence_artifact_id,created_at"
            ") VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                finding_id, project_id, body.step_id, body.fact_id, body.kind, body.severity,
                body.title, body.description, body.location, body.evidence_artifact_id, utcnow(),
            ),
        )
        row = conn.execute(
            "SELECT * FROM findings WHERE project_id=? AND id=?", (project_id, finding_id)
        ).fetchone()
        return finding_model(row)


@router.post("/projects/{project_id}/findings/{finding_id}/verification", response_model=Finding)
def update_finding_verification(project_id: str, finding_id: str, body: VerificationBody):
    with db.get_conn() as conn:
        get_project(conn, project_id)
        updated = conn.execute(
            "UPDATE findings SET verification=?, verification_detail=? "
            "WHERE project_id=? AND id=?",
            (body.status, body.detail, project_id, finding_id),
        )
        if updated.rowcount == 0:
            raise HTTPException(404, "Finding not found")
        row = conn.execute(
            "SELECT * FROM findings WHERE project_id=? AND id=?", (project_id, finding_id)
        ).fetchone()
        return finding_model(row)


@router.get("/projects/{project_id}/findings", response_model=list[Finding])
def list_findings(project_id: str):
    with db.get_conn() as conn:
        get_project(conn, project_id)
        rows = conn.execute(
            "SELECT * FROM findings WHERE project_id=? ORDER BY created_at,id", (project_id,)
        ).fetchall()
        return [finding_model(row) for row in rows]
