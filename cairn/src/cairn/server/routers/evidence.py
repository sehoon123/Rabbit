from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Path, Request, Response

from cairn.server.db import get_conn
from cairn.server.evidence import command_evidence, read_evidence_event
from cairn.server.models import EvidenceCommand, EvidenceCommandResult, EvidenceEvent
from cairn.server.services import require_authenticated_actor

router = APIRouter(tags=["evidence"])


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
