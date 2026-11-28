from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response

from cairn.server.artifacts import (
    ArtifactCommandResult,
    get_artifact_content,
    get_artifact_metadata,
    register_artifact,
)
from cairn.server.models import ArtifactMetadata, RegisterArtifactRequest

router = APIRouter(tags=["artifacts"])


def _require_internal_actor(request: Request) -> str:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Artifact registration requires authenticated host authority")
    return actor_id


def _set_command_headers(response: Response, result: ArtifactCommandResult) -> None:
    for header, key in (
        ("X-Rabbit-Execution-Id", "execution_id"),
        ("X-Rabbit-Project-Epoch", "project_epoch"),
        ("X-Rabbit-Generation", "generation"),
        ("X-Rabbit-Lease-Expires-At", "lease_expires_at"),
        ("X-Rabbit-Knowledge-Revision", "knowledge_revision"),
        ("X-Rabbit-Planning-Revision", "planning_revision"),
        ("X-Rabbit-Event-Seq", "event_seq"),
    ):
        response.headers[header] = str(result.metadata[key])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(result.replayed).lower()


@router.post(
    "/projects/{project_id}/artifacts",
    response_model=ArtifactMetadata,
    status_code=201,
)
def create_artifact(
    project_id: str,
    body: RegisterArtifactRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**53 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**53 - 1)],
):
    result = register_artifact(
        project_id=project_id,
        body=body,
        actor_id=_require_internal_actor(request),
        submission_key=submission_key,
        execution_id=str(execution_id),
        project_epoch=project_epoch,
        generation=generation,
    )
    _set_command_headers(response, result)
    return result.artifact


@router.get(
    "/projects/{project_id}/artifacts/{artifact_id}",
    response_model=ArtifactMetadata,
)
def read_artifact_metadata(project_id: str, artifact_id: str):
    return get_artifact_metadata(project_id, artifact_id)


@router.get("/projects/{project_id}/artifacts/{artifact_id}/content")
def read_artifact_content(project_id: str, artifact_id: str):
    stored = get_artifact_content(project_id, artifact_id)
    digest = stored.metadata.sha256
    return Response(
        content=stored.content,
        headers={
            "Content-Type": stored.metadata.media_type,
            "Content-Length": str(stored.metadata.byte_length),
            "ETag": f'"{digest}"',
            "X-Content-SHA256": digest,
            "X-Content-Type-Options": "nosniff",
            "Content-Disposition": f'attachment; filename="{stored.metadata.artifact_id}"',
        },
    )
