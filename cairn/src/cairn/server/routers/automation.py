from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response

from cairn.server.automation import (
    DecisionCommandResult,
    PlanCommitResult,
    apply_plan_delta,
    claim_decision,
    get_decision_snapshot,
    get_decision_state,
    heartbeat_decision,
    release_decision,
)
from cairn.server.models import (
    DecideClaimRequest,
    DecisionState,
    HeartbeatRequest,
    PlanCommit,
    PlanDeltaRequest,
    ProjectMeta,
)

router = APIRouter(tags=["automation"])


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
