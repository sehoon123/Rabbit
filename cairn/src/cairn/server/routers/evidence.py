import json
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Path, Request, Response
from pydantic import TypeAdapter, ValidationError

from cairn.server.commands import strict_json_loads
from cairn.server.db import get_conn
from cairn.server.evidence import command_evidence, read_evidence_event
from cairn.server.models import EvidenceCommand, EvidenceCommandResult, EvidenceEvent
from cairn.server.services import require_authenticated_actor

router = APIRouter(tags=["evidence"])
_COMMAND_ADAPTER = TypeAdapter(EvidenceCommand)
_COMMAND_SCHEMA = _COMMAND_ADAPTER.json_schema()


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
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": _COMMAND_SCHEMA}},
        }
    },
)
async def submit_evidence_command(
    project_id: str,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
):
    actor_id = _require_session_operator(request)
    try:
        body = _COMMAND_ADAPTER.validate_python(
            strict_json_loads(await request.body()), strict=True
        )
    except (json.JSONDecodeError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise HTTPException(422, "Invalid evidence command") from exc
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
    response_model=EvidenceEvent,
)
def get_evidence_event(
    project_id: str,
    event_seq: Annotated[int, Path(ge=1, le=2**53 - 1)],
    request: Request,
):
    require_authenticated_actor(request)
    with get_conn() as conn:
        return read_evidence_event(conn, project_id, event_seq)
