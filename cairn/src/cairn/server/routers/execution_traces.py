from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request, Response
from starlette.concurrency import run_in_threadpool

from cairn.server.execution_traces import (
    EXECUTION_TRACE_MEDIA_TYPE,
    MAX_EXECUTION_TRACE_BYTES,
    get_execution_trace,
    list_execution_traces,
    put_execution_trace,
)
from cairn.server.models import ArtifactMetadata


router = APIRouter(tags=["execution-traces"])


def _require_internal_host(request: Request) -> str:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Execution trace upload requires authenticated host authority")
    return actor_id


async def _read_bounded_body(request: Request) -> bytes:
    content_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if content_type != EXECUTION_TRACE_MEDIA_TYPE:
        raise HTTPException(415, "Execution trace content type is not supported")
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > MAX_EXECUTION_TRACE_BYTES:
                raise HTTPException(413, "Execution trace exceeds the byte limit")
        except ValueError:
            pass
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > MAX_EXECUTION_TRACE_BYTES:
            raise HTTPException(413, "Execution trace exceeds the byte limit")
        chunks.append(chunk)
    return b"".join(chunks)


@router.put(
    "/projects/{project_id}/executions/{execution_id}/trace",
    response_model=ArtifactMetadata,
    status_code=201,
)
async def create_execution_trace(
    project_id: str,
    execution_id: str,
    request: Request,
    response: Response,
):
    actor_id = _require_internal_host(request)
    content = await _read_bounded_body(request)
    stored = await run_in_threadpool(
        put_execution_trace,
        project_id=project_id,
        execution_id=execution_id,
        actor_id=actor_id,
        content=content,
    )
    response.status_code = 200 if stored.replayed else 201
    response.headers["X-Rabbit-Trace-Replayed"] = str(stored.replayed).lower()
    return stored.metadata


@router.get("/projects/{project_id}/execution-traces")
def read_execution_trace_list(project_id: str):
    return list_execution_traces(project_id=project_id)


@router.get("/projects/{project_id}/executions/{execution_id}/trace")
def read_execution_trace(project_id: str, execution_id: str):
    stored = get_execution_trace(project_id=project_id, execution_id=execution_id)
    digest = stored.metadata.sha256
    return Response(
        content=stored.content,
        headers={
            "Content-Type": EXECUTION_TRACE_MEDIA_TYPE,
            "Content-Length": str(stored.metadata.byte_length),
            "ETag": f'"{digest}"',
            "X-Content-SHA256": digest,
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "private, no-store",
        },
    )
