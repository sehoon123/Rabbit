"""Backward-compatible Intent creation and Step lifecycle aliases."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response

from cairn.server.models import (
    ConcludeRequest,
    ConcludeResponse,
    CreateIntentRequest,
    HeartbeatRequest,
    Intent,
)
from cairn.server.project_review_admission import review_write_transaction
from cairn.server.routers.steps import conclude_transition, heartbeat_transition, release_transition
from cairn.server.services import (
    check_project_active,
    next_step_id,
    record_planning_change,
    require_authenticated_actor,
    utcnow,
    validate_facts_exist,
)

router = APIRouter(tags=["intents"])


@router.post(
    "/projects/{project_id}/intents",
    response_model=Intent,
    status_code=201,
)
def create_intent(project_id: str, body: CreateIntentRequest, request: Request):
    actor_id = require_authenticated_actor(request)
    with review_write_transaction(project_id) as (conn, review):
        check_project_active(conn, project_id)
        validate_facts_exist(conn, project_id, body.from_)

        claimed = body.worker is not None
        review.prepare_fresh_work(claim_kind="execute" if claimed else None)
        now = utcnow()
        iid = next_step_id(conn, project_id)
        inserted = conn.execute(
            "INSERT INTO steps (id, project_id, to_fact_id, description, goal_id, priority, creator, worker, last_heartbeat_at, created_at, concluded_at, abandoned) "
            "VALUES (?, ?, NULL, ?, NULL, 0, ?, ?, ?, ?, NULL, 0)",
            (iid, project_id, body.description, body.creator, body.worker, now if claimed else None, now),
        )
        if inserted.rowcount != 1:
            raise HTTPException(409, "Intent creation was not written")
        for fid in body.from_:
            conn.execute(
                "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, ?)",
                (iid, project_id, fid),
            )
        record_planning_change(
            conn,
            project_id,
            "step.created",
            actor_id,
            {"action": "create", "step_id": iid},
        )

        return Intent(
            id=iid,
            **{"from": body.from_},
            to=None,
            description=body.description,
            creator=body.creator,
            worker=body.worker,
            last_heartbeat_at=now if claimed else None,
            created_at=now,
            concluded_at=None,
            abandoned=False,
        )


@router.post(
    "/projects/{project_id}/intents/{intent_id}/heartbeat",
    response_model=Intent,
)
def heartbeat(
    project_id: str,
    intent_id: str,
    body: HeartbeatRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=0)],
):
    return heartbeat_transition(
        project_id,
        intent_id,
        body,
        request,
        response,
        submission_key,
        execution_id,
        project_epoch,
        generation,
    )


@router.post(
    "/projects/{project_id}/intents/{intent_id}/release",
    response_model=Intent,
)
def release(
    project_id: str,
    intent_id: str,
    body: HeartbeatRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1)],
):
    return release_transition(
        project_id,
        intent_id,
        body,
        request,
        response,
        submission_key,
        execution_id,
        project_epoch,
        generation,
    )


@router.post(
    "/projects/{project_id}/intents/{intent_id}/conclude",
    response_model=ConcludeResponse,
)
def conclude(
    project_id: str,
    intent_id: str,
    body: ConcludeRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1)],
):
    return conclude_transition(
        project_id,
        intent_id,
        body,
        request,
        response,
        submission_key,
        execution_id,
        project_epoch,
        generation,
    )
