from __future__ import annotations

from fastapi import APIRouter, HTTPException

from cairn.server import db
from cairn.server.models import CreateFindingRequest, Finding
from cairn.server.services import active_project, finding_model, get_project, next_id, utcnow

router = APIRouter(tags=["findings"])

_SEVERITY_RANK: dict[str, int] = {
    "critical": 0,
    "high": 1,
    "medium": 2,
    "low": 3,
    "info": 4,
}


def _norm_key(value: str | None) -> str:
    if not isinstance(value, str):
        return ""
    return " ".join(value.strip().split()).lower()


def _verification_rank(value: str | None) -> int:
    text = _norm_key(value)
    if text.startswith("confirmed") or text.startswith("verified"):
        return 0
    if text.startswith("partial"):
        return 1
    if text and not text.startswith("unverified"):
        return 2
    return 3


@router.post("/projects/{project_id}/findings", response_model=Finding, status_code=201)
def create_finding(project_id: str, body: CreateFindingRequest):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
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

        norm_loc = _norm_key(body.location)
        target_key = (_norm_key(body.kind), _norm_key(body.title), norm_loc)
        existing_rows = conn.execute(
            "SELECT * FROM findings WHERE project_id=? ORDER BY created_at, id",
            (project_id,),
        ).fetchall()
        existing = next(
            (
                row for row in existing_rows
                if (_norm_key(row["kind"]), _norm_key(row["title"]), _norm_key(row["location"])) == target_key
                and (
                    norm_loc != ""
                    or (body.fact_id is not None and row["fact_id"] == body.fact_id)
                )
            ),
            None,
        )
        if existing is not None:
            finding_id = existing["id"]
            existing_sev = _norm_key(existing["severity"]) or "info"
            incoming_sev = _norm_key(body.severity) or "info"
            existing_ver_rank = _verification_rank(existing["verification"])
            incoming_ver_rank = _verification_rank(body.verification)

            if existing_ver_rank < incoming_ver_rank:
                # Never let a weaker/unverified duplicate overwrite a more strongly verified finding.
                return finding_model(existing)

            strictly_stronger_ver = incoming_ver_rank < existing_ver_rank
            best_severity = (
                incoming_sev
                if _SEVERITY_RANK.get(incoming_sev, 4) < _SEVERITY_RANK.get(existing_sev, 4)
                else existing_sev
            )
            best_verification = (
                body.verification
                if body.verification and (not existing["verification"] or strictly_stronger_ver)
                else existing["verification"]
            )
            incoming_desc_nonempty = bool((body.description or "").strip())
            use_incoming_desc = incoming_desc_nonempty and (
                strictly_stronger_ver
                or len(body.description or "") > len(existing["description"] or "")
            )
            best_description = body.description if use_incoming_desc else existing["description"]
            incoming_detail_nonempty = bool((body.verification_detail or "").strip())
            use_incoming_detail = incoming_detail_nonempty and (
                strictly_stronger_ver
                or len(body.verification_detail or "") > len(existing["verification_detail"] or "")
            )
            best_verification_detail = (
                body.verification_detail if use_incoming_detail else existing["verification_detail"]
            )
            best_artifact = (
                body.evidence_artifact_id
                if (
                    body.evidence_artifact_id
                    and (not existing["evidence_artifact_id"] or use_incoming_desc)
                )
                else existing["evidence_artifact_id"]
            )
            best_step_id = (
                body.step_id
                if (body.step_id and (not existing["step_id"] or use_incoming_desc))
                else existing["step_id"]
            )
            best_fact_id = (
                body.fact_id
                if (body.fact_id and (not existing["fact_id"] or use_incoming_desc))
                else existing["fact_id"]
            )
            changed = (
                best_step_id != existing["step_id"]
                or best_fact_id != existing["fact_id"]
                or best_severity != existing["severity"]
                or best_description != existing["description"]
                or best_artifact != existing["evidence_artifact_id"]
                or best_verification != existing["verification"]
                or best_verification_detail != existing["verification_detail"]
            )
            if changed:
                conn.execute(
                    "UPDATE findings SET "
                    "step_id=?, fact_id=?, "
                    "severity=?, description=?, evidence_artifact_id=?, "
                    "verification=?, verification_detail=? "
                    "WHERE project_id=? AND id=?",
                    (
                        best_step_id,
                        best_fact_id,
                        best_severity,
                        best_description,
                        best_artifact,
                        best_verification,
                        best_verification_detail,
                        project_id,
                        finding_id,
                    ),
                )
                conn.execute(
                    "DELETE FROM vulnerability_reports WHERE project_id=? AND finding_id=?",
                    (project_id, finding_id),
                )
        else:
            finding_id = next_id(conn, project_id, "finding", "v")
            conn.execute(
                "INSERT INTO findings("
                "id,project_id,step_id,fact_id,kind,severity,title,description,location,"
                "evidence_artifact_id,verification,verification_detail,created_at"
                ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    finding_id, project_id, body.step_id, body.fact_id, body.kind,
                    _norm_key(body.severity) or "info",
                    body.title, body.description, body.location, body.evidence_artifact_id,
                    body.verification, body.verification_detail, utcnow(),
                ),
            )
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
