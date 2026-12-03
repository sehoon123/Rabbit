from typing import Annotated, Literal
import sqlite3

from fastapi import APIRouter, Header, HTTPException, Request, Response
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field
from starlette.requests import ClientDisconnect

from cairn.server.commands import IdempotencyConflict, strict_json_loads
from cairn.server.db import get_conn
from cairn.server.evidence import read_operator_evidence_time
from cairn.server.project_review import (
    CriterionAttestation,
    MAX_CLOSURE_DISPOSITION_BYTES,
    MAX_CRITERION_STATEMENT_BYTES,
    ReviewCommandReceipt,
    ReviewRevisionConflict,
    ReviewStateError,
    ReviewSubmission,
    WorkDisposition,
    close_review,
    prepare_review_submission,
    read_review_head,
    read_review_membership,
    record_work_disposition,
    revoke_criterion,
    start_review,
    verify_criterion,
    written_review_command,
)
from cairn.server.project_review_report import render_review_report
from cairn.server.routers.projects import _base_lifecycle_resume_blockers
from cairn.server.services import require_authenticated_actor, utcnow

_REVIEW_PATH = "/projects/{project_id}/review/v1"
_COMMAND_BODY_BYTES = 8 * 1024
_ReviewRevision = Annotated[int, Field(ge=1, le=2**53 - 1)]
_Identity = Annotated[str, Field(min_length=1, max_length=128)]


class _ReviewCommand(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    expected_review_revision: int = Field(ge=0, le=2**53 - 1)


class _StartReview(_ReviewCommand):
    kind: Literal["review_started"]


class _VerifyCriterion(_ReviewCommand):
    kind: Literal["criterion_verified"]
    root_incarnation: _Identity
    criterion_id: _Identity
    criterion_statement: str = Field(min_length=1, max_length=MAX_CRITERION_STATEMENT_BYTES)
    evidence_event_seq: Annotated[int, Field(ge=1, le=2**53 - 1)]


class _RevokeCriterion(_ReviewCommand):
    kind: Literal["criterion_revoked"]
    verified_revision: _ReviewRevision


class _WorkDisposition(_ReviewCommand):
    kind: Literal["work_disposition"]
    step_id: _Identity
    disposition: WorkDisposition
    reviewed_revision: _ReviewRevision | None = None


class _CloseReview(_ReviewCommand):
    kind: Literal["review_closed"]
    disposition: str = Field(min_length=1, max_length=MAX_CLOSURE_DISPOSITION_BYTES)


_ReviewCommandBody = Annotated[
    _StartReview | _VerifyCriterion | _RevokeCriterion | _WorkDisposition | _CloseReview,
    Field(discriminator="kind"),
]


class _ReviewCommandRoute(APIRoute):
    def get_route_handler(self):
        dispatch = super().get_route_handler()

        async def handle(request: Request):
            if request.method != "POST":
                return await dispatch(request)
            raw = bytearray()
            try:
                async for chunk in request.stream():
                    if len(raw) + len(chunk) > _COMMAND_BODY_BYTES:
                        raise HTTPException(413, "Project review command exceeds 8 KiB")
                    raw.extend(chunk)
                strict_json_loads(raw.decode("utf-8"))
            except ClientDisconnect as exc:
                raise HTTPException(400, "Project review command body disconnected") from exc
            except (ValueError, RecursionError) as exc:
                raise HTTPException(422, "Invalid project review command JSON") from exc

            async def receive_body():
                return {"type": "http.request", "body": bytes(raw)}

            # FastAPI still applies the typed request schema and existing auth dependency.
            return await dispatch(Request(request.scope, receive=receive_body))

        return handle


router = APIRouter(tags=["project-review"], route_class=_ReviewCommandRoute)


def _require_session_operator(request: Request) -> str:
    actor = require_authenticated_actor(request)
    if request.state.auth_kind != "session" or not actor.startswith("user:"):
        raise HTTPException(403, "Session operator required")
    return actor


def _require_governed_project(conn: sqlite3.Connection, project_id: str) -> tuple[str, str]:
    enrolled_at = read_review_membership(conn, project_id=project_id)
    row = conn.execute("SELECT status FROM projects WHERE id = ?", (project_id,)).fetchone()
    if row is None or enrolled_at is None:
        raise HTTPException(404, "Governed project not found")
    return row[0], enrolled_at


def _review_time() -> str | None:
    try:
        return utcnow()
    except (OSError, OverflowError, ValueError):
        return None


@router.get(_REVIEW_PATH, response_class=Response)
def get_project_review_report(project_id: str, request: Request) -> Response:
    _require_session_operator(request)
    try:
        with get_conn() as conn:
            conn.execute("BEGIN")
            project_status, enrolled_at = _require_governed_project(conn, project_id)
            head = read_review_head(conn, project_id=project_id)
            if not head.coverage_started_utc <= enrolled_at <= head.last_evaluated_utc:
                raise ReviewStateError("invalid governed project review coverage")
            report = render_review_report(
                conn, head, project_status=project_status,
                lifecycle_blockers=_base_lifecycle_resume_blockers(conn, project_id), now=_review_time(),
            )
    except (ReviewStateError, sqlite3.Error, UnicodeError) as exc:
        raise HTTPException(409, {"code": "PROJECT_REVIEW_REPORT_UNAVAILABLE"}) from exc
    return Response(report, media_type="application/json", headers={"Cache-Control": "no-store"})


def _apply_review_command(
    conn: sqlite3.Connection, submission: ReviewSubmission, body: _ReviewCommandBody, recorded_at: str,
) -> None:
    if isinstance(body, _StartReview):
        start_review(conn, submission, recorded_at=recorded_at)
    elif isinstance(body, _CloseReview):
        close_review(conn, submission, recorded_at=recorded_at, disposition=body.disposition)
    elif isinstance(body, _WorkDisposition):
        record_work_disposition(
            conn, submission, recorded_at=recorded_at, step_id=body.step_id, disposition=body.disposition,
            reviewed_revision=body.reviewed_revision,
        )
    else:
        project_id, actor_id = submission.ledger.project_id, submission.actor_id
        if isinstance(body, _VerifyCriterion):
            if submission.ledger.state != "under_review" or conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND id = ? AND parent_goal_id IS NULL",
                (project_id, body.root_incarnation),
            ).fetchone() is None:
                raise ReviewStateError("criterion verification requires a root in this project under review")
            # The authenticated reviewer attests the criterion and current relevance. The cited
            # existing event, not this command or the operator's clock, determines evidence time.
            evidence_at = read_operator_evidence_time(conn, project_id, body.evidence_event_seq)
            outcome = verify_criterion(
                conn, project_id=project_id, actor_id=actor_id, recorded_at=recorded_at, submission=submission,
                attestation=CriterionAttestation(
                    project_id, body.root_incarnation, body.criterion_id, evidence_at,
                    "authenticated_event", body.evidence_event_seq, "current", body.criterion_statement,
                ),
            )
        else:
            outcome = revoke_criterion(
                conn, project_id=project_id, actor_id=actor_id, recorded_at=recorded_at, submission=submission,
                verified_revision=body.verified_revision,
            )
        if outcome != "recorded":
            raise HTTPException(409, {"code": "PROJECT_REVIEW_CRITERION_UNCHANGED", "reason": outcome})


@router.post(_REVIEW_PATH + "/commands", response_model=ReviewCommandReceipt)
def submit_project_review_command(
    project_id: str, body: _ReviewCommandBody, request: Request, response: Response,
    submission_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=128)],
) -> ReviewCommandReceipt:
    actor_id = _require_session_operator(request)
    try:
        with get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            _require_governed_project(conn, project_id)
            result = prepare_review_submission(
                conn, project_id=project_id, actor_id=actor_id, submission_key=submission_key,
                expected_review_revision=body.expected_review_revision,
                payload=body.model_dump(mode="json", exclude={"expected_review_revision"}, exclude_unset=True),
            )
            replayed = isinstance(result, ReviewCommandReceipt)
            if replayed:
                receipt = result
            else:
                recorded_at = _review_time()
                if recorded_at is None:
                    raise ReviewStateError("project review clock unavailable")
                _apply_review_command(conn, result, body, recorded_at)
                receipt = written_review_command(conn, result)
    except IdempotencyConflict as exc:
        raise HTTPException(409, {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}) from exc
    except ReviewRevisionConflict as exc:
        raise HTTPException(409, {"code": "PROJECT_REVIEW_REVISION_CONFLICT", "message": str(exc)}) from exc
    except ReviewStateError as exc:
        raise HTTPException(409, {"code": "PROJECT_REVIEW_COMMAND_REFUSED", "message": str(exc)}) from exc
    except (sqlite3.Error, UnicodeError) as exc:
        raise HTTPException(409, {"code": "PROJECT_REVIEW_COMMAND_UNAVAILABLE"}) from exc
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    response.headers["Cache-Control"] = "no-store"
    return receipt
