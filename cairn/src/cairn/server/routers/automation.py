from __future__ import annotations

import json
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers
from starlette.requests import ClientDisconnect

from cairn.context_capacity import DecisionCapacityReport, SchedulingCapacityReport
from cairn.server.automation import (
    DecisionCommandResult,
    PlanCommitResult,
    apply_plan_delta,
    claim_decision,
    get_decision_snapshot,
    get_decision_state,
    heartbeat_decision,
    release_decision,
    report_decision_capacity,
)
from cairn.server.commands import strict_json_loads
from cairn.server.models import (
    DecideClaimRequest,
    DecisionState,
    HeartbeatRequest,
    PlanCommit,
    PlanDeltaRequest,
    ProjectMeta,
)
from cairn.server.project_review_admission import (
    capacity_review_refusal,
    report_scheduling_capacity,
)

_MAX_APPLY_BODY_BYTES = 1024 * 1024
_MAX_CAPACITY_REPORT_BYTES = 1024
_INVALID_APPLY = {
    "detail": {"code": "INVALID_PLAN_DELTA", "message": "Invalid PlanDelta request"}
}
_HTTP_TOKEN_PUNCTUATION = b"!#$%&'*+-.^_`|~"


def _is_http_token_byte(value: int | None) -> bool:
    return value is not None and (
        48 <= value <= 57
        or 65 <= value <= 90
        or 97 <= value <= 122
        or value in _HTTP_TOKEN_PUNCTUATION
    )


class _MediaTypeParser:
    """Deterministically parse one HTTP media type from its latin-1 wire bytes."""

    __slots__ = ("value", "index", "character_inspections")

    def __init__(self, value: bytes) -> None:
        self.value = value
        self.index = 0
        self.character_inspections = 0

    def _current(self) -> int | None:
        self.character_inspections += 1
        if self.index == len(self.value):
            return None
        return self.value[self.index]

    def _consume_ows(self) -> None:
        while self._current() in (0x09, 0x20):
            self.index += 1

    def _consume_token(self) -> tuple[int, int] | None:
        start = self.index
        while _is_http_token_byte(self._current()):
            self.index += 1
        if self.index == start:
            return None
        return start, self.index

    def _consume_quoted_string(self) -> bool:
        self.index += 1  # Opening DQUOTE was checked by the caller.
        while True:
            value = self._current()
            if value is None:
                return False
            if value == 0x22:
                self.index += 1
                return True
            if value == 0x5C:
                self.index += 1
                escaped = self._current()
                if escaped is None or not (
                    escaped == 0x09 or 0x20 <= escaped <= 0x7E or escaped >= 0x80
                ):
                    return False
                self.index += 1
                continue
            if (
                value == 0x09
                or value in (0x20, 0x21)
                or 0x23 <= value <= 0x5B
                or 0x5D <= value <= 0x7E
                or value >= 0x80
            ):
                self.index += 1
                continue
            return False

    def uses_json_body(self) -> bool:
        self._consume_ows()
        type_bounds = self._consume_token()
        if type_bounds is None or self._current() != 0x2F:
            return False
        self.index += 1
        subtype_bounds = self._consume_token()
        if subtype_bounds is None:
            return False

        while True:
            self._consume_ows()
            value = self._current()
            if value is None:
                break
            if value != 0x3B:
                return False
            self.index += 1
            self._consume_ows()
            value = self._current()
            if value is None or value == 0x3B:
                continue

            if self._consume_token() is None or self._current() != 0x3D:
                return False
            self.index += 1
            if self._current() == 0x22:
                if not self._consume_quoted_string():
                    return False
            elif self._consume_token() is None:
                return False

        type_start, type_end = type_bounds
        subtype_start, subtype_end = subtype_bounds
        type_name = self.value[type_start:type_end].lower()
        subtype = self.value[subtype_start:subtype_end].lower()
        return type_name == b"application" and (
            subtype == b"json"
            or (len(subtype) > len(b"+json") and subtype.endswith(b"+json"))
        )


def _normalize_apply_content_type(request: Request) -> bytes | None:
    headers = list(request.scope.get("headers", ()))
    content_type_indexes = [
        index
        for index, (name, _value) in enumerate(headers)
        if name.lower() == b"content-type"
    ]
    if len(content_type_indexes) > 1:
        return None
    if content_type_indexes:
        index = content_type_indexes[0]
        value = headers[index][1]
        headers[index] = (b"content-type", value)
    else:
        value = b"application/json"
        headers.append((b"content-type", value))
    request.scope["headers"] = headers
    request._headers = Headers(scope=request.scope)
    return value


def _uses_json_body(content_type: bytes) -> bool:
    return _MediaTypeParser(content_type).uses_json_body()


async def _read_bounded_body(request: Request, maximum_bytes: int) -> bytes | None:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > maximum_bytes:
                return None
        except ValueError:
            pass
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > maximum_bytes:
            return None
        chunks.append(chunk)
    body = b"".join(chunks)
    request._body = body
    return body


class _AutomationValidationRoute(APIRoute):
    """Reject oversized or duplicate-member apply JSON before typed parsing."""

    def get_route_handler(self):
        route_handler = super().get_route_handler()

        async def validated_route_handler(request: Request):
            is_apply = (
                request.scope.get("method") == "POST"
                and request.scope.get("path", "").endswith("/apply")
            )
            if is_apply:
                content_type = _normalize_apply_content_type(request)
                if content_type is None or not _uses_json_body(content_type):
                    return JSONResponse(
                        status_code=415,
                        content={
                            "detail": {
                                "code": "INVALID_PLAN_DELTA",
                                "message": "PlanDelta request requires a JSON media type",
                            }
                        },
                    )
            if is_apply:
                try:
                    body_bytes = await _read_bounded_body(request, _MAX_APPLY_BODY_BYTES)
                except ClientDisconnect:
                    return JSONResponse(status_code=400, content=_INVALID_APPLY)
                if body_bytes is None:
                    return JSONResponse(
                        status_code=413,
                        content={
                            "detail": {
                                "code": "PLAN_DELTA_TOO_LARGE",
                                "message": "PlanDelta request exceeds 1 MiB",
                            }
                        },
                    )
                try:
                    value = strict_json_loads(body_bytes)
                    PlanDeltaRequest.model_validate(value, strict=True)
                except (
                    json.JSONDecodeError,
                    RecursionError,
                    TypeError,
                    UnicodeError,
                    ValueError,
                    ValidationError,
                ):
                    return JSONResponse(status_code=422, content=_INVALID_APPLY)
            try:
                return await route_handler(request)
            except RequestValidationError:
                if is_apply:
                    return JSONResponse(status_code=422, content=_INVALID_APPLY)
                if request.scope.get("path", "").endswith("/capacity-report"):
                    raise capacity_review_refusal() from None
                raise

        return validated_route_handler


router = APIRouter(tags=["automation"], route_class=_AutomationValidationRoute)


def _require_internal_actor(request: Request) -> str:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Decision automation requires authenticated host authority")
    return actor_id


def _set_command_headers(response: Response, result: DecisionCommandResult) -> None:
    metadata = result.metadata
    response.headers["X-Rabbit-Execution-Id"] = str(metadata["execution_id"])
    response.headers["X-Rabbit-Project-Epoch"] = str(metadata["project_epoch"])
    response.headers["X-Rabbit-Generation"] = str(metadata["generation"])
    response.headers["X-Rabbit-Lease-Expires-At"] = str(metadata["lease_expires_at"])
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Snapshot-SHA256"] = str(metadata["snapshot_sha256"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(result.replayed).lower()


def _set_apply_headers(response: Response, result: PlanCommitResult) -> None:
    metadata = result.metadata
    response.headers["X-Rabbit-Execution-Id"] = str(metadata["execution_id"])
    response.headers["X-Rabbit-Project-Epoch"] = str(metadata["project_epoch"])
    response.headers["X-Rabbit-Generation"] = str(metadata["generation"])
    response.headers["X-Rabbit-Lease-Expires-At"] = str(metadata["lease_expires_at"])
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Snapshot-SHA256"] = str(metadata["snapshot_sha256"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(result.replayed).lower()


def _require_matching_execution(path_execution_id: UUID, header_execution_id: UUID) -> str:
    if path_execution_id != header_execution_id:
        raise HTTPException(409, "Decision execution header does not match path")
    return str(path_execution_id)


@router.post("/projects/{project_id}/decisions/claim", response_model=ProjectMeta)
def claim(
    project_id: str,
    body: DecideClaimRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
):
    result = claim_decision(
        project_id=project_id,
        body=body,
        actor_id=_require_internal_actor(request),
        submission_key=submission_key,
    )
    _set_command_headers(response, result)
    return result.project


@router.get(
    "/projects/{project_id}/decisions/{execution_id}/state",
    response_model=DecisionState,
)
def state(
    project_id: str,
    execution_id: UUID,
    request: Request,
    header_execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**63 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**63 - 1)],
):
    execution = _require_matching_execution(execution_id, header_execution_id)
    return get_decision_state(
        project_id=project_id,
        execution_id=execution,
        project_epoch=project_epoch,
        generation=generation,
        actor_id=_require_internal_actor(request),
    )


@router.get("/projects/{project_id}/decisions/{execution_id}/snapshot")
def snapshot(
    project_id: str,
    execution_id: UUID,
    request: Request,
    header_execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**63 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**63 - 1)],
):
    stored = get_decision_snapshot(
        project_id=project_id,
        execution_id=str(execution_id),
        header_execution_id=str(header_execution_id),
        project_epoch=project_epoch,
        generation=generation,
        actor_id=_require_internal_actor(request),
    )
    metadata = stored.metadata
    return Response(
        content=stored.content,
        media_type="application/json",
        headers={
            "X-Rabbit-Execution-Id": str(metadata["execution_id"]),
            "X-Rabbit-Project-Epoch": str(metadata["project_epoch"]),
            "X-Rabbit-Generation": str(metadata["generation"]),
            "X-Rabbit-Knowledge-Revision": str(metadata["knowledge_revision"]),
            "X-Rabbit-Planning-Revision": str(metadata["planning_revision"]),
            "X-Rabbit-Event-Seq": str(metadata["event_seq"]),
            "X-Rabbit-Snapshot-SHA256": str(metadata["snapshot_sha256"]),
        },
    )


@router.post("/projects/{project_id}/decisions/{execution_id}/capacity-report", status_code=204)
async def capacity_report(
    project_id: str,
    execution_id: UUID,
    request: Request,
    header_execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**53 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**53 - 1)],
):
    actor_id = _require_internal_actor(request)
    try:
        execution = _require_matching_execution(execution_id, header_execution_id)
        body_bytes = await _read_bounded_body(request, _MAX_CAPACITY_REPORT_BYTES)
        if body_bytes is None:
            raise ValueError("capacity report exceeds its byte limit")
        report = DecisionCapacityReport.model_validate(strict_json_loads(body_bytes))
    except (ClientDisconnect, HTTPException, RecursionError, TypeError, ValueError) as exc:
        raise capacity_review_refusal() from exc
    await run_in_threadpool(
        report_decision_capacity, project_id=project_id, execution_id=execution, actor_id=actor_id,
        project_epoch=project_epoch, generation=generation, report=report,
    )
    return Response(status_code=204)


@router.post("/projects/{project_id}/scheduling/capacity-report", status_code=204)
async def scheduling_capacity_report(project_id: str, request: Request):
    _require_internal_actor(request)
    try:
        body_bytes = await _read_bounded_body(request, _MAX_CAPACITY_REPORT_BYTES)
        if body_bytes is None:
            raise ValueError("capacity report exceeds its byte limit")
        report = SchedulingCapacityReport.model_validate(strict_json_loads(body_bytes))
    except (ClientDisconnect, RecursionError, TypeError, ValueError) as exc:
        raise capacity_review_refusal() from exc
    await run_in_threadpool(report_scheduling_capacity, project_id=project_id, report=report)
    return Response(status_code=204)


@router.post(
    "/projects/{project_id}/decisions/{execution_id}/heartbeat",
    response_model=ProjectMeta,
)
def heartbeat(
    project_id: str,
    execution_id: UUID,
    body: HeartbeatRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    header_execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**63 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**63 - 1)],
):
    execution = _require_matching_execution(execution_id, header_execution_id)
    result = heartbeat_decision(
        project_id=project_id,
        execution_id=execution,
        body=body,
        project_epoch=project_epoch,
        generation=generation,
        actor_id=_require_internal_actor(request),
        submission_key=submission_key,
    )
    _set_command_headers(response, result)
    return result.project


@router.post(
    "/projects/{project_id}/decisions/{execution_id}/apply",
    response_model=PlanCommit,
)
def apply(
    project_id: str,
    execution_id: UUID,
    body: PlanDeltaRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    header_execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**63 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**63 - 1)],
):
    try:
        execution = _require_matching_execution(execution_id, header_execution_id)
    except HTTPException as exc:
        raise HTTPException(
            409,
            {"code": "STALE_DECISION_IDENTITY", "message": "Decision execution header does not match path"},
        ) from exc
    result = apply_plan_delta(
        project_id=project_id,
        execution_id=execution,
        body=body,
        project_epoch=project_epoch,
        generation=generation,
        actor_id=_require_internal_actor(request),
        submission_key=submission_key,
    )
    _set_apply_headers(response, result)
    return result.commit


@router.post(
    "/projects/{project_id}/decisions/{execution_id}/release",
    response_model=ProjectMeta,
)
def release(
    project_id: str,
    execution_id: UUID,
    body: HeartbeatRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    header_execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**63 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**63 - 1)],
):
    execution = _require_matching_execution(execution_id, header_execution_id)
    result = release_decision(
        project_id=project_id,
        execution_id=execution,
        body=body,
        project_epoch=project_epoch,
        generation=generation,
        actor_id=_require_internal_actor(request),
        submission_key=submission_key,
    )
    _set_command_headers(response, result)
    return result.project
