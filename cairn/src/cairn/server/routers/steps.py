import json
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response
from pydantic import ValidationError
import rfc8785
from starlette.concurrency import run_in_threadpool

from cairn.server.commands import (
    IdempotencyConflict,
    canonical_request_hash,
    load_receipt,
    record_receipt,
    strict_json_loads,
)
from cairn.server.db import get_conn
from cairn.server.executions import (
    check_execute_claim_target,
    claim_execute,
    conclude_execute,
    finish_step_command,
    heartbeat_execute,
    publish_fact_command,
    reconcile_step_retry_safe_command,
    release_execute,
    require_active_execute,
    require_current_claim_receipt,
)
from cairn.server.models import (
    ConcludeRequest,
    ConcludeResponse,
    CreateStepRequest,
    ExecuteClaimRequest,
    Fact,
    FinishStepRequest,
    HeartbeatRequest,
    PublishFactRequest,
    ReconcileStepRequest,
    ReconcileStepResponse,
    Step,
    UpdateStepRequest,
)
from cairn.server.services import (
    check_project_active,
    fact_to_model,
    finding_to_model,
    get_step_or_404,
    next_step_id,
    record_planning_change,
    require_authenticated_actor,
    step_to_model,
    utcnow,
    validate_facts_exist,
    validate_goal_active,
)

router = APIRouter(tags=["steps"])

# A 4,096-character note can require two six-byte surrogate escapes per character.
_MAX_RECONCILIATION_REQUEST_BYTES = 64 * 1024
_RECONCILIATION_REQUEST_SCHEMA = ReconcileStepRequest.model_json_schema()
_RECONCILIATION_INVALID = "Step reconciliation request is invalid"
_RECONCILIATION_HEADER_PARAMETERS = [
    {
        "name": "Idempotency-Key",
        "in": "header",
        "required": True,
        "schema": {"type": "string", "minLength": 1, "maxLength": 128},
    },
    {
        "name": "X-Rabbit-Execution-Id",
        "in": "header",
        "required": True,
        "schema": {"type": "string", "format": "uuid"},
    },
    {
        "name": "X-Rabbit-Project-Epoch",
        "in": "header",
        "required": True,
        "schema": {"type": "string", "pattern": "^(0|[1-9][0-9]*)$"},
    },
    {
        "name": "X-Rabbit-Generation",
        "in": "header",
        "required": True,
        "schema": {"type": "string", "pattern": "^[1-9][0-9]*$"},
    },
    {
        "name": "X-Rabbit-Expected-Project-Epoch",
        "in": "header",
        "required": True,
        "schema": {"type": "string", "pattern": "^(0|[1-9][0-9]*)$"},
    },
]


@router.post(
    "/projects/{project_id}/steps",
    response_model=Step,
    status_code=201,
)
def create_step(project_id: str, body: CreateStepRequest, request: Request):
    actor_id = require_authenticated_actor(request)
    with get_conn() as conn:
        check_project_active(conn, project_id)
        validate_facts_exist(conn, project_id, body.from_)
        if body.goal_id is not None:
            validate_goal_active(conn, project_id, body.goal_id)

        now = utcnow()
        sid = next_step_id(conn, project_id)
        claimed = body.worker is not None
        conn.execute(
            "INSERT INTO steps (id, project_id, to_fact_id, description, goal_id, priority, creator, worker, last_heartbeat_at, created_at, concluded_at, abandoned) "
            "VALUES (?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, NULL, 0)",
            (
                sid,
                project_id,
                body.description,
                body.goal_id,
                body.priority,
                body.creator,
                body.worker,
                now if claimed else None,
                now,
            ),
        )
        for fid in body.from_:
            conn.execute(
                "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, ?)",
                (sid, project_id, fid),
            )
        record_planning_change(
            conn,
            project_id,
            "step.created",
            actor_id,
            {"action": "create", "step_id": sid},
        )

        return Step(
            id=sid,
            **{"from": body.from_},
            to=None,
            description=body.description,
            goal_id=body.goal_id,
            priority=body.priority,
            creator=body.creator,
            worker=body.worker,
            last_heartbeat_at=now if claimed else None,
            created_at=now,
            concluded_at=None,
            abandoned=False,
        )


@router.patch(
    "/projects/{project_id}/steps/{step_id}",
    response_model=Step,
)
def update_step(
    project_id: str, step_id: str, body: UpdateStepRequest, request: Request
):
    actor_id = require_authenticated_actor(request)
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        check_project_active(conn, project_id)
        current = get_step_or_404(conn, project_id, step_id)
        if current["to_fact_id"] is not None or current["concluded_at"] is not None:
            raise HTTPException(409, "Concluded steps cannot be updated")
        if current["abandoned"]:
            raise HTTPException(409, "Abandoned steps cannot be updated")
        if current["worker"] is not None:
            raise HTTPException(409, "Claimed steps cannot be updated")

        changed_fields: list[str] = []
        if body.priority is not None and body.priority != current["priority"]:
            updated = conn.execute(
                "UPDATE steps SET priority = ? WHERE id = ? AND project_id = ?",
                (body.priority, step_id, project_id),
            )
            if updated.rowcount != 1:
                raise HTTPException(409, "Step changed concurrently")
            changed_fields.append("priority")
        if body.goal_id is not None:
            validate_goal_active(conn, project_id, body.goal_id)
            if body.goal_id != current["goal_id"]:
                updated = conn.execute(
                    "UPDATE steps SET goal_id = ? WHERE id = ? AND project_id = ?",
                    (body.goal_id, step_id, project_id),
                )
                if updated.rowcount != 1:
                    raise HTTPException(409, "Step changed concurrently")
                changed_fields.append("goal_id")
        if body.abandoned is not None and bool(current["abandoned"]) != body.abandoned:
            updated = conn.execute(
                "UPDATE steps SET abandoned = ? WHERE id = ? AND project_id = ?",
                (int(body.abandoned), step_id, project_id),
            )
            if updated.rowcount != 1:
                raise HTTPException(409, "Step changed concurrently")
            changed_fields.append("abandoned")
        if changed_fields:
            record_planning_change(
                conn,
                project_id,
                "step.updated",
                actor_id,
                {
                    "action": "update",
                    "changed_fields": sorted(changed_fields),
                    "step_id": step_id,
                },
            )

        updated = conn.execute(
            "SELECT * FROM steps WHERE id = ? AND project_id = ?",
            (step_id, project_id),
        ).fetchone()
        return step_to_model(conn, updated, project_id)


@router.post(
    "/projects/{project_id}/steps/{step_id}/claim",
    response_model=Step,
)
def claim(
    project_id: str,
    step_id: str,
    body: ExecuteClaimRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
):
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Execute claims require authenticated host authority")
    path = f"/projects/{project_id}/steps/{step_id}/claim"
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=body.model_dump(mode="json"),
            identity=None,
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    replayed = False
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        check_execute_claim_target(conn, project_id, step_id)
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(
                409,
                {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
            ) from exc

        if receipt is not None:
            current_identity = require_current_claim_receipt(
                conn,
                project_id=project_id,
                step_id=step_id,
                execution_id=receipt.execution_id,
                owner_actor=actor_id,
            )
            result = Step.model_validate(receipt.response_body)
            metadata = receipt.response_meta
            expected_identity = (
                metadata.get("execution_id"),
                metadata.get("project_epoch"),
                metadata.get("generation"),
            )
            if expected_identity != (
                current_identity.execution_id,
                current_identity.project_epoch,
                current_identity.generation,
            ):
                raise HTTPException(409, "Claim receipt identity does not match current execution")
            replayed = True
        else:
            row, identity, revisions, now = claim_execute(
                conn,
                project_id=project_id,
                step_id=step_id,
                worker=body.worker,
                owner_actor=actor_id,
            )
            result = step_to_model(conn, row, project_id)
            metadata = {
                **revisions,
                "execution_id": identity.execution_id,
                "project_epoch": identity.project_epoch,
                "generation": identity.generation,
                "lease_expires_at": identity.lease_expires_at,
            }
            record_receipt(
                conn,
                scope_key=f"project:{project_id}",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                method="POST",
                path=path,
                execution_id=identity.execution_id,
                status_code=200,
                response_body=result.model_dump(mode="json", by_alias=True),
                response_meta=metadata,
                created_at=now,
            )

    response.headers["X-Rabbit-Execution-Id"] = str(metadata["execution_id"])
    response.headers["X-Rabbit-Project-Epoch"] = str(metadata["project_epoch"])
    response.headers["X-Rabbit-Generation"] = str(metadata["generation"])
    response.headers["X-Rabbit-Lease-Expires-At"] = str(metadata["lease_expires_at"])
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    return result


def heartbeat_transition(
    project_id: str,
    step_id: str,
    body: HeartbeatRequest,
    request: Request,
    response: Response,
    submission_key: str,
    execution_id: UUID,
    project_epoch: int,
    generation: int,
) -> Step:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Execute heartbeat requires authenticated host authority")
    identity = {
        "execution_id": str(execution_id),
        "project_epoch": project_epoch,
        "generation": generation,
    }
    path = request.url.path
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=body.model_dump(mode="json"),
            identity=identity,
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    replayed = False
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        now = utcnow()
        require_active_execute(
            conn,
            project_id=project_id,
            step_id=step_id,
            execution_id=str(execution_id),
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            now=now,
        )
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(
                409,
                {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
            ) from exc
        if receipt is not None:
            if receipt.execution_id != str(execution_id):
                raise HTTPException(409, "Execute identity is not current")
            result = Step.model_validate(receipt.response_body)
            metadata = receipt.response_meta
            replayed = True
        else:
            row, metadata, accepted_at = heartbeat_execute(
                conn,
                project_id=project_id,
                step_id=step_id,
                execution_id=str(execution_id),
                project_epoch=project_epoch,
                generation=generation,
                owner_actor=actor_id,
            )
            result = step_to_model(conn, row, project_id)
            record_receipt(
                conn,
                scope_key=f"project:{project_id}",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                method="POST",
                path=path,
                execution_id=str(execution_id),
                status_code=200,
                response_body=result.model_dump(mode="json", by_alias=True),
                response_meta=metadata,
                created_at=accepted_at,
            )

    response.headers["X-Rabbit-Execution-Id"] = str(metadata["execution_id"])
    response.headers["X-Rabbit-Project-Epoch"] = str(metadata["project_epoch"])
    response.headers["X-Rabbit-Generation"] = str(metadata["generation"])
    response.headers["X-Rabbit-Lease-Expires-At"] = str(metadata["lease_expires_at"])
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    return result


@router.post(
    "/projects/{project_id}/steps/{step_id}/heartbeat",
    response_model=Step,
)
def heartbeat(
    project_id: str,
    step_id: str,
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
        step_id,
        body,
        request,
        response,
        submission_key,
        execution_id,
        project_epoch,
        generation,
    )


def release_transition(
    project_id: str,
    step_id: str,
    body: HeartbeatRequest,
    request: Request,
    response: Response,
    submission_key: str,
    execution_id: UUID,
    project_epoch: int,
    generation: int,
) -> Step:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Execute release requires authenticated host authority")
    identity = {
        "execution_id": str(execution_id),
        "project_epoch": project_epoch,
        "generation": generation,
    }
    path = request.url.path
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=body.model_dump(mode="json"),
            identity=identity,
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    replayed = False
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        owned = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ? AND project_id = ? "
            "AND step_id = ? AND kind = 'execute' AND owner_actor = ? "
            "AND project_epoch = ? AND generation = ?",
            (str(execution_id), project_id, step_id, actor_id, project_epoch, generation),
        ).fetchone()
        if owned is None:
            raise HTTPException(409, "Execute identity is not current")
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(
                409,
                {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
            ) from exc
        if receipt is not None:
            if receipt.execution_id != str(execution_id) or owned["status"] != "cancelled":
                raise HTTPException(409, "Execute identity is not current")
            result = Step.model_validate(receipt.response_body)
            metadata = receipt.response_meta
            replayed = True
        else:
            row, metadata, accepted_at = release_execute(
                conn,
                project_id=project_id,
                step_id=step_id,
                execution_id=str(execution_id),
                project_epoch=project_epoch,
                generation=generation,
                owner_actor=actor_id,
            )
            result = step_to_model(conn, row, project_id)
            record_receipt(
                conn,
                scope_key=f"project:{project_id}",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                method="POST",
                path=path,
                execution_id=str(execution_id),
                status_code=200,
                response_body=result.model_dump(mode="json", by_alias=True),
                response_meta=metadata,
                created_at=accepted_at,
            )

    response.headers["X-Rabbit-Execution-Id"] = str(metadata["execution_id"])
    response.headers["X-Rabbit-Project-Epoch"] = str(metadata["project_epoch"])
    response.headers["X-Rabbit-Generation"] = str(metadata["generation"])
    response.headers["X-Rabbit-Lease-Expires-At"] = str(metadata["lease_expires_at"])
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    return result


@router.post(
    "/projects/{project_id}/steps/{step_id}/release",
    response_model=Step,
)
def release(
    project_id: str,
    step_id: str,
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
        step_id,
        body,
        request,
        response,
        submission_key,
        execution_id,
        project_epoch,
        generation,
    )


def conclude_transition(
    project_id: str,
    step_id: str,
    body: ConcludeRequest,
    request: Request,
    response: Response,
    submission_key: str,
    execution_id: UUID,
    project_epoch: int,
    generation: int,
) -> ConcludeResponse:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Execute conclude requires authenticated host authority")
    identity = {
        "execution_id": str(execution_id),
        "project_epoch": project_epoch,
        "generation": generation,
    }
    path = request.url.path
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=body.model_dump(mode="json"),
            identity=identity,
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    replayed = False
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        owned = conn.execute(
            "SELECT e.status FROM executions e "
            "JOIN projects p ON p.id = e.project_id "
            "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
            "WHERE e.execution_id = ? AND e.project_id = ? AND e.step_id = ? "
            "AND e.kind = 'execute' AND e.owner_actor = ? AND e.project_epoch = ? "
            "AND e.generation = ? AND p.protocol_mode = 'strict_v1'",
            (
                str(execution_id),
                project_id,
                step_id,
                actor_id,
                project_epoch,
                generation,
            ),
        ).fetchone()
        if owned is None:
            raise HTTPException(409, "Execute identity is not current")
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(409, "Execute identity is not current") from exc

        if receipt is not None:
            succeeded = conn.execute(
                "SELECT 1 FROM executions e "
                "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
                "JOIN facts f ON f.project_id = e.project_id AND f.id = s.to_fact_id "
                "WHERE e.execution_id = ? AND e.project_id = ? AND e.step_id = ? "
                "AND e.owner_actor = ? AND e.project_epoch = ? AND e.generation = ? "
                "AND e.status = 'succeeded' AND f.producer_step_id = e.step_id "
                "AND f.producer_execution_id = e.execution_id",
                (
                    str(execution_id),
                    project_id,
                    step_id,
                    actor_id,
                    project_epoch,
                    generation,
                ),
            ).fetchone()
            metadata = receipt.response_meta
            if (
                succeeded is None
                or receipt.execution_id != str(execution_id)
                or (
                    metadata.get("execution_id"),
                    metadata.get("project_epoch"),
                    metadata.get("generation"),
                )
                != (str(execution_id), project_epoch, generation)
            ):
                raise HTTPException(409, "Execute identity is not current")
            result = ConcludeResponse.model_validate(receipt.response_body)
            response.status_code = receipt.status_code
            replayed = True
        else:
            fact_row, step_row, finding_row, metadata, accepted_at = conclude_execute(
                conn,
                project_id=project_id,
                step_id=step_id,
                execution_id=str(execution_id),
                project_epoch=project_epoch,
                generation=generation,
                owner_actor=actor_id,
                worker=body.worker,
                description=body.description,
                finding=body.finding,
            )
            result = ConcludeResponse(
                fact=fact_to_model(conn, fact_row),
                step=step_to_model(conn, step_row, project_id),
                finding=finding_to_model(finding_row) if finding_row is not None else None,
            )
            record_receipt(
                conn,
                scope_key=f"project:{project_id}",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                method="POST",
                path=path,
                execution_id=str(execution_id),
                status_code=200,
                response_body=result.model_dump(mode="json", by_alias=True),
                response_meta=metadata,
                created_at=accepted_at,
            )

    response.headers["X-Rabbit-Execution-Id"] = str(metadata["execution_id"])
    response.headers["X-Rabbit-Project-Epoch"] = str(metadata["project_epoch"])
    response.headers["X-Rabbit-Generation"] = str(metadata["generation"])
    response.headers["X-Rabbit-Lease-Expires-At"] = str(metadata["lease_expires_at"])
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    return result


def _require_execute_actor(request: Request) -> str:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Execute commands require authenticated host authority")
    return actor_id


def _set_execute_command_headers(
    response: Response, metadata: dict[str, int | str], replayed: bool
) -> None:
    for header, key in (
        ("X-Rabbit-Execution-Id", "execution_id"),
        ("X-Rabbit-Project-Epoch", "project_epoch"),
        ("X-Rabbit-Generation", "generation"),
        ("X-Rabbit-Lease-Expires-At", "lease_expires_at"),
        ("X-Rabbit-Knowledge-Revision", "knowledge_revision"),
        ("X-Rabbit-Planning-Revision", "planning_revision"),
        ("X-Rabbit-Event-Seq", "event_seq"),
    ):
        response.headers[header] = str(metadata[key])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()


def _set_reconciliation_headers(
    response: Response, metadata: dict[str, int | str], replayed: bool
) -> None:
    for header, key in (
        ("X-Rabbit-Execution-Id", "execution_id"),
        ("X-Rabbit-Project-Epoch", "project_epoch"),
        ("X-Rabbit-Generation", "generation"),
        ("X-Rabbit-Knowledge-Revision", "knowledge_revision"),
        ("X-Rabbit-Planning-Revision", "planning_revision"),
        ("X-Rabbit-Event-Seq", "event_seq"),
    ):
        response.headers[header] = str(metadata[key])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()


def _reconciliation_header(request: Request, name: str) -> str:
    values = [
        value.decode("latin-1")
        for key, value in request.scope["headers"]
        if key.decode("latin-1").lower() == name.lower()
    ]
    if len(values) != 1:
        raise HTTPException(422, _RECONCILIATION_INVALID)
    return values[0]


def _require_reconciliation_content_type(request: Request) -> None:
    media_type, *parameters = _reconciliation_header(request, "Content-Type").split(";")
    if media_type.strip().lower() != "application/json":
        raise HTTPException(422, _RECONCILIATION_INVALID)
    charsets: list[str] = []
    for parameter in parameters:
        if "=" not in parameter:
            raise HTTPException(422, _RECONCILIATION_INVALID)
        name, value = (part.strip() for part in parameter.split("=", 1))
        if not name or not value:
            raise HTTPException(422, _RECONCILIATION_INVALID)
        if value.startswith('"') or value.endswith('"'):
            if len(value) < 2 or not (value.startswith('"') and value.endswith('"')):
                raise HTTPException(422, _RECONCILIATION_INVALID)
            value = value[1:-1]
        if name.lower() == "charset":
            charsets.append(value.lower())
    if len(charsets) > 1 or (charsets and charsets[0] != "utf-8"):
        raise HTTPException(422, _RECONCILIATION_INVALID)


def _canonical_reconciliation_integer(value: str, *, minimum: int) -> int:
    if not value or (value != "0" and (not value.isascii() or not value.isdecimal())):
        raise HTTPException(422, _RECONCILIATION_INVALID)
    if len(value) > 16 or (len(value) > 1 and value[0] == "0"):
        raise HTTPException(422, _RECONCILIATION_INVALID)
    parsed = int(value)
    if not minimum <= parsed <= 2**53 - 1:
        raise HTTPException(422, _RECONCILIATION_INVALID)
    return parsed


def _reconciliation_authority(
    request: Request,
) -> tuple[str, str, int, int, int]:
    submission_key = _reconciliation_header(request, "Idempotency-Key")
    execution_value = _reconciliation_header(request, "X-Rabbit-Execution-Id")
    if not 1 <= len(submission_key) <= 128:
        raise HTTPException(422, _RECONCILIATION_INVALID)
    try:
        execution_id = UUID(execution_value)
    except ValueError as exc:
        raise HTTPException(422, _RECONCILIATION_INVALID) from exc
    if str(execution_id) != execution_value:
        raise HTTPException(422, _RECONCILIATION_INVALID)
    project_epoch = _canonical_reconciliation_integer(
        _reconciliation_header(request, "X-Rabbit-Project-Epoch"), minimum=0
    )
    generation = _canonical_reconciliation_integer(
        _reconciliation_header(request, "X-Rabbit-Generation"), minimum=1
    )
    expected_project_epoch = _canonical_reconciliation_integer(
        _reconciliation_header(request, "X-Rabbit-Expected-Project-Epoch"), minimum=0
    )
    return submission_key, execution_value, project_epoch, generation, expected_project_epoch


async def _read_reconciliation_request(request: Request) -> ReconcileStepRequest:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > _MAX_RECONCILIATION_REQUEST_BYTES:
                raise HTTPException(413, "Step reconciliation request body exceeds the byte limit")
        except ValueError:
            pass
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > _MAX_RECONCILIATION_REQUEST_BYTES:
            raise HTTPException(413, "Step reconciliation request body exceeds the byte limit")
        chunks.append(chunk)
    try:
        text = b"".join(chunks).decode("utf-8")
        if text.startswith("\ufeff"):
            raise UnicodeError("UTF-8 BOM is forbidden")
        value: Any = strict_json_loads(text)
    except (json.JSONDecodeError, UnicodeError, ValueError, RecursionError, TypeError) as exc:
        raise HTTPException(422, _RECONCILIATION_INVALID) from exc
    if type(value) is not dict:
        raise HTTPException(422, _RECONCILIATION_INVALID)
    try:
        return ReconcileStepRequest.model_validate(value, strict=True)
    except (ValidationError, ValueError, RecursionError, TypeError) as exc:
        raise HTTPException(422, _RECONCILIATION_INVALID) from exc


@router.post(
    "/projects/{project_id}/steps/{step_id}/reconcile",
    response_model=ReconcileStepResponse,
    openapi_extra={
        "parameters": _RECONCILIATION_HEADER_PARAMETERS,
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": _RECONCILIATION_REQUEST_SCHEMA}},
        },
    },
)
async def reconcile_step_retry_safe(
    project_id: str,
    step_id: str,
    request: Request,
    response: Response,
):
    actor_id = getattr(request.state, "actor_id", None)
    if (
        getattr(request.state, "auth_kind", None) != "internal"
        or actor_id != "service:dispatcher"
    ):
        raise HTTPException(403, "Step reconciliation requires dispatcher host authority")
    _require_reconciliation_content_type(request)
    (
        submission_key,
        execution_id,
        project_epoch,
        generation,
        expected_project_epoch,
    ) = _reconciliation_authority(request)
    body = await _read_reconciliation_request(request)
    result = await run_in_threadpool(
        reconcile_step_retry_safe_command,
        project_id=project_id,
        step_id=step_id,
        body=body,
        actor_id=actor_id,
        submission_key=submission_key,
        execution_id=execution_id,
        historical_project_epoch=project_epoch,
        historical_generation=generation,
        expected_project_epoch=expected_project_epoch,
    )
    _set_reconciliation_headers(response, result.metadata, result.replayed)
    return result.value


@router.post(
    "/projects/{project_id}/steps/{step_id}/facts",
    response_model=Fact,
)
def publish_fact(
    project_id: str,
    step_id: str,
    body: PublishFactRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**53 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**53 - 1)],
):
    result = publish_fact_command(
        project_id=project_id,
        step_id=step_id,
        body=body,
        actor_id=_require_execute_actor(request),
        submission_key=submission_key,
        execution_id=str(execution_id),
        project_epoch=project_epoch,
        generation=generation,
    )
    _set_execute_command_headers(response, result.metadata, result.replayed)
    return result.value


@router.post(
    "/projects/{project_id}/steps/{step_id}/finish",
    response_model=Step,
)
def finish_step(
    project_id: str,
    step_id: str,
    body: FinishStepRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    execution_id: Annotated[UUID, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0, le=2**53 - 1)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=1, le=2**53 - 1)],
):
    result = finish_step_command(
        project_id=project_id,
        step_id=step_id,
        body=body,
        actor_id=_require_execute_actor(request),
        submission_key=submission_key,
        execution_id=str(execution_id),
        project_epoch=project_epoch,
        generation=generation,
    )
    _set_execute_command_headers(response, result.metadata, result.replayed)
    return result.value


@router.post(
    "/projects/{project_id}/steps/{step_id}/conclude",
    response_model=ConcludeResponse,
)
def conclude(
    project_id: str,
    step_id: str,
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
        step_id,
        body,
        request,
        response,
        submission_key,
        execution_id,
        project_epoch,
        generation,
    )
