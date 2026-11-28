from __future__ import annotations

import json
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool

from cairn.server.artifacts import (
    ArtifactCommandResult,
    get_artifact_content,
    get_artifact_metadata,
    register_artifact,
)
from cairn.server.models import ArtifactMetadata, RegisterArtifactRequest

router = APIRouter(tags=["artifacts"])

# 11,184,812 base64 characters plus 16,384 bytes of JSON overhead.
_MAX_ARTIFACT_REQUEST_BYTES = 11_201_196
_REGISTER_ARTIFACT_REQUEST_SCHEMA = RegisterArtifactRequest.model_json_schema()


async def _read_register_artifact_request(request: Request) -> RegisterArtifactRequest:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > _MAX_ARTIFACT_REQUEST_BYTES:
                raise HTTPException(413, "Artifact request body exceeds the byte limit")
        except ValueError:
            pass
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > _MAX_ARTIFACT_REQUEST_BYTES:
            raise HTTPException(413, "Artifact request body exceeds the byte limit")
        chunks.append(chunk)
    try:
        value: Any = json.loads(b"".join(chunks))
    except (RecursionError, UnicodeError, ValueError) as exc:
        raise HTTPException(422, "Artifact request body must be valid JSON") from exc
    if type(value) is not dict:
        raise HTTPException(422, "Artifact request body must be a JSON object")
    try:
        return RegisterArtifactRequest.model_validate(value, strict=True)
    except ValidationError as exc:
        raise HTTPException(422, "Artifact request body is invalid") from exc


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
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": _REGISTER_ARTIFACT_REQUEST_SCHEMA}},
        }
    },
)
async def create_artifact(
    project_id: str,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**53 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**53 - 1)],
):
    actor_id = _require_internal_actor(request)
    body = await _read_register_artifact_request(request)
    result = await run_in_threadpool(
        register_artifact,
        project_id=project_id,
        body=body,
        actor_id=actor_id,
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
