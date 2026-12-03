from typing import Annotated, Literal
import hashlib
import sqlite3

from fastapi import APIRouter, Header, HTTPException, Path, Query, Request, Response
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field
from starlette.requests import ClientDisconnect

from cairn.server.commands import IdempotencyConflict, canonical_json_bytes, strict_json_loads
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
    _is_identity,
    _is_review_clock,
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
from cairn.server.project_review_audit import (
    AUDIT_CAPTURE_PATH,
    AUDIT_COPY_ID_LENGTH,
    AUDIT_CURSOR_MAX_LENGTH,
    AUDIT_PAGE_PATH,
    AuditCapacityError,
    AuditCopyBinding,
    AuditCopyUnavailable,
    AuditWorkClass,
    ReviewAuditCopies,
    capture_audit_projection,
)
from cairn.server.project_review_report import render_review_report
from cairn.server.routers.auth import SESSION_COOKIE_NAME
from cairn.server.routers.projects import _base_lifecycle_resume_blockers
from cairn.server.services import require_authenticated_actor, utcnow

_REVIEW_PATH = "/projects/{project_id}/review/v1"
_COMMAND_BODY_BYTES = 8 * 1024
_ReviewRevision = Annotated[int, Field(ge=1, le=2**53 - 1)]
_Identity = Annotated[str, Field(min_length=1, max_length=128)]
_AuditProjectId = Annotated[str, Path(min_length=1, max_length=256)]
_AUDIT_COPIES = ReviewAuditCopies()
_AUDIT_HEADERS = {"Cache-Control": "no-store"}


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
            if request.method != "POST" or self.path != _REVIEW_PATH + "/commands":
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


def _require_governed_project(conn: sqlite3.Connection, project_id: str) -> tuple[str, str, str]:
    enrolled_at = read_review_membership(conn, project_id=project_id)
    row = conn.execute("SELECT status, created_at FROM projects WHERE id = ?", (project_id,)).fetchone()
    if row is None or enrolled_at is None:
        raise HTTPException(404, "Governed project not found", headers=_AUDIT_HEADERS)
    return row[0], enrolled_at, row[1]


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
            project_status, enrolled_at, project_created_at = _require_governed_project(conn, project_id)
            head = read_review_head(conn, project_id=project_id)
            if not head.coverage_started_utc <= enrolled_at <= head.last_evaluated_utc:
                raise ReviewStateError("invalid governed project review coverage")
            report = render_review_report(
                conn, head, project_status=project_status, project_created_at=project_created_at,
                lifecycle_blockers=_base_lifecycle_resume_blockers(conn, project_id), now=_review_time(),
            )
    except (ReviewStateError, sqlite3.Error, UnicodeError) as exc:
        raise HTTPException(409, {"code": "PROJECT_REVIEW_REPORT_UNAVAILABLE"}) from exc
    return Response(report, media_type="application/json", headers={"Cache-Control": "no-store"})


def _audit_session_digest(request: Request) -> bytes:
    actor = _require_session_operator(request)
    token = request.cookies.get(SESSION_COOKIE_NAME)
    if not token:
        raise HTTPException(403, "Session operator required", headers=_AUDIT_HEADERS)
    return hashlib.sha256(f"{actor}\x00{token}".encode("utf-8")).digest()


def _audit_binding(conn: sqlite3.Connection, project_id: str, session_digest: bytes) -> AuditCopyBinding:
    _, enrolled_at, created_at = _require_governed_project(conn, project_id)
    if not _is_identity(created_at, max_bytes=64):
        raise ReviewStateError("invalid audit project instance")
    return AuditCopyBinding(session_digest, project_id, created_at, enrolled_at)


@router.post(AUDIT_CAPTURE_PATH, status_code=201, response_class=Response)
def capture_project_review_audit(project_id: _AuditProjectId, request: Request) -> Response:
    session_digest = _audit_session_digest(request)
    try:
        with _AUDIT_COPIES.capture_slot():
            with get_conn() as conn:
                conn.execute("BEGIN")
                binding = _audit_binding(conn, project_id, session_digest)
                head = read_review_head(conn, project_id=project_id)
                if not head.coverage_started_utc <= binding.enrolled_at <= head.last_evaluated_utc:
                    raise ReviewStateError("invalid governed project review coverage")
                now = _review_time()
                projection = capture_audit_projection(
                    conn, head, project_created_at=binding.project_created_at,
                    captured_at=now if _is_review_clock(now, head) else None,
                )
            captured = _AUDIT_COPIES.publish(binding, projection)
    except AuditCapacityError as exc:
        raise HTTPException(503, {"code": "PROJECT_REVIEW_AUDIT_CAPACITY"}, headers=_AUDIT_HEADERS) from exc
    except (ReviewStateError, sqlite3.Error, UnicodeError) as exc:
        raise HTTPException(409, {"code": "PROJECT_REVIEW_AUDIT_UNAVAILABLE"}, headers=_AUDIT_HEADERS) from exc
    return Response(canonical_json_bytes(captured), status_code=201, media_type="application/json", headers=_AUDIT_HEADERS)


@router.get(AUDIT_PAGE_PATH, response_class=Response)
def get_project_review_audit_page(
    project_id: _AuditProjectId, work_class: AuditWorkClass, request: Request,
    snapshot: Annotated[str, Query(min_length=AUDIT_COPY_ID_LENGTH, max_length=AUDIT_COPY_ID_LENGTH)],
    cursor: Annotated[str | None, Query(max_length=AUDIT_CURSOR_MAX_LENGTH)] = None,
) -> Response:
    session_digest = _audit_session_digest(request)
    try:
        with get_conn() as conn:
            conn.execute("BEGIN")
            binding = _audit_binding(conn, project_id, session_digest)
        page = _AUDIT_COPIES.read_page(binding, snapshot, work_class, cursor)
    except AuditCopyUnavailable as exc:
        raise HTTPException(404, {"code": "PROJECT_REVIEW_AUDIT_COPY_UNAVAILABLE"}, headers=_AUDIT_HEADERS) from exc
    except (AuditCapacityError, ReviewStateError, sqlite3.Error, UnicodeError) as exc:
        raise HTTPException(409, {"code": "PROJECT_REVIEW_AUDIT_UNAVAILABLE"}, headers=_AUDIT_HEADERS) from exc
    return Response(page, media_type="application/json", headers=_AUDIT_HEADERS)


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
