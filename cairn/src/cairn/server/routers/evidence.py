import json
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Path, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import TypeAdapter, ValidationError
from starlette.requests import ClientDisconnect

from cairn.server.commands import strict_json_loads
from cairn.server.db import get_conn
from cairn.server.evidence import command_evidence, read_evidence_event
from cairn.server.models import EvidenceCommand, EvidenceCommandResult, EvidenceEventEnvelope
from cairn.server.services import require_authenticated_actor

_COMMAND_ADAPTER = TypeAdapter(EvidenceCommand)
_INVALID_COMMAND = {"detail": "Invalid evidence command"}


def _uses_json_body(request: Request) -> bool:
    content_type = request.headers.get("content-type")
    if content_type is None:
        return True
    media_type = content_type.partition(";")[0].strip().lower()
    return media_type == "application/json" or (
        media_type.startswith("application/") and media_type.endswith("+json")
    )


class _EvidenceValidationRoute(APIRoute):
    """Validate raw JSON safely, then retain FastAPI's typed body/OpenAPI path."""

    def get_route_handler(self):
        route_handler = super().get_route_handler()

        async def validated_route_handler(request: Request):
            if request.method != "POST":
                return await route_handler(request)
            if _uses_json_body(request):
                try:
                    body_bytes = await request.body()
                except ClientDisconnect:
                    return JSONResponse(
                        status_code=400,
                        content={"detail": "There was an error parsing the body"},
                    )
                try:
                    raw_text = body_bytes.decode("utf-8")
                    value = strict_json_loads(raw_text)
                    _COMMAND_ADAPTER.validate_python(value, strict=True)
                except (
                    json.JSONDecodeError,
                    RecursionError,
                    TypeError,
                    UnicodeError,
                    ValueError,
                    ValidationError,
                ):
                    return JSONResponse(status_code=422, content=_INVALID_COMMAND)
            try:
                return await route_handler(request)
            except RequestValidationError:
                return JSONResponse(status_code=422, content=_INVALID_COMMAND)

        return validated_route_handler


router = APIRouter(tags=["evidence"], route_class=_EvidenceValidationRoute)


def _require_session_operator(request: Request) -> str:
    actor_id = getattr(request.state, "actor_id", None)
    if (
        getattr(request.state, "auth_kind", None) != "session"
        or not isinstance(actor_id, str)
        or not actor_id.startswith("user:")
    ):
        raise HTTPException(403, "Session operator required")
    return actor_id


@router.post(
    "/projects/{project_id}/evidence/commands",
    response_model=EvidenceCommandResult,
)
def submit_evidence_command(
    project_id: str,
    body: EvidenceCommand,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
):
    actor_id = _require_session_operator(request)
    result, metadata, replayed = command_evidence(
        project_id=project_id,
        command=body,
        actor_id=actor_id,
        submission_key=submission_key,
    )
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    return result


@router.get(
    "/projects/{project_id}/evidence/events/{event_seq}",
    response_model=EvidenceEventEnvelope,
)
def get_evidence_event(
    project_id: str,
    event_seq: Annotated[int, Path(ge=1, le=2**53 - 1)],
    request: Request,
):
    require_authenticated_actor(request)
    with get_conn() as conn:
        conn.execute("BEGIN")
        return read_evidence_event(conn, project_id, event_seq)
