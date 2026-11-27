from __future__ import annotations

import json
import sqlite3
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response
from pydantic import TypeAdapter
import rfc8785

from cairn.server.commands import (
    IdempotencyConflict,
    canonical_request_hash,
    load_receipt,
    record_receipt,
)
from cairn.server.db import get_conn
from cairn.server.models import (
    CleanupConfirmedEvent,
    RuntimeLifecycleEventRequest,
    RuntimeLifecycleEventResponse,
)
from cairn.server.services import utcnow

router = APIRouter(tags=["runtime-events"])
_EVENT_ADAPTER = TypeAdapter(RuntimeLifecycleEventRequest)
_CONFLICT = "Runtime lifecycle event conflict"


def _require_canonical_uuid(value: str) -> str:
    try:
        parsed = UUID(value)
    except ValueError as exc:
        raise HTTPException(422, "Execution ID must be a canonical UUID") from exc
    if str(parsed) != value:
        raise HTTPException(422, "Execution ID must be a canonical UUID")
    return value


def _require_owned_execution(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT e.*, p.knowledge_revision, p.planning_revision, p.event_seq "
        "FROM executions e JOIN projects p ON p.id = e.project_id "
        "WHERE e.execution_id = ? AND e.project_id = ? AND e.owner_actor = ? "
        "AND e.project_epoch = ? AND e.generation = ?",
        (execution_id, project_id, actor_id, project_epoch, generation),
    ).fetchone()
    if row is None:
        raise HTTPException(409, _CONFLICT)
    return row


def _next_runtime_sequence(conn: sqlite3.Connection, execution_id: str) -> int:
    maximum = 0
    rows = conn.execute(
        "SELECT type, payload_json FROM events WHERE execution_id = ? "
        "AND type IN ('runtime_terminal', 'cleanup_confirmed') ORDER BY event_seq",
        (execution_id,),
    ).fetchall()
    for row in rows:
        try:
            envelope = json.loads(row["payload_json"])
            event = _EVENT_ADAPTER.validate_python(
                {
                    "runtime_seq": envelope["runtime_seq"],
                    "type": row["type"],
                    "payload": envelope["payload"],
                }
            )
            if set(envelope) != {"runtime_seq", "payload"}:
                raise ValueError
        except (KeyError, TypeError, ValueError) as exc:
            raise HTTPException(409, _CONFLICT) from exc
        maximum = max(maximum, event.runtime_seq)
    return maximum + 1


def _set_response_headers(
    response: Response, metadata: dict[str, object], replayed: bool
) -> None:
    response.headers["X-Rabbit-Execution-Id"] = str(metadata["execution_id"])
    response.headers["X-Rabbit-Project-Epoch"] = str(metadata["project_epoch"])
    response.headers["X-Rabbit-Generation"] = str(metadata["generation"])
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()


@router.post(
    "/projects/{project_id}/executions/{execution_id}/events",
    response_model=RuntimeLifecycleEventResponse,
)
def record_runtime_lifecycle_event(
    project_id: str,
    execution_id: str,
    body: RuntimeLifecycleEventRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    header_execution_id: Annotated[str, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=0)],
) -> RuntimeLifecycleEventResponse:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Runtime lifecycle events require authenticated host authority")

    execution_id = _require_canonical_uuid(execution_id)
    header_execution_id = _require_canonical_uuid(header_execution_id)
    if execution_id != header_execution_id:
        raise HTTPException(409, _CONFLICT)

    identity = {
        "execution_id": header_execution_id,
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
        execution = _require_owned_execution(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            actor_id=actor_id,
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
            raise HTTPException(409, _CONFLICT) from exc

        if receipt is not None:
            if receipt.execution_id != execution_id:
                raise HTTPException(409, _CONFLICT)
            result = RuntimeLifecycleEventResponse.model_validate(receipt.response_body)
            metadata = receipt.response_meta
            replayed = True
        else:
            if body.runtime_seq != _next_runtime_sequence(conn, execution_id):
                raise HTTPException(409, _CONFLICT)
            if isinstance(body, CleanupConfirmedEvent):
                if execution["status"] in {"claimed", "running"} or execution["cleanup_confirmed"]:
                    raise HTTPException(409, _CONFLICT)
                updated = conn.execute(
                    "UPDATE executions SET cleanup_confirmed = 1 "
                    "WHERE execution_id = ? AND project_id = ? AND owner_actor = ? "
                    "AND project_epoch = ? AND generation = ? "
                    "AND status NOT IN ('claimed', 'running') AND cleanup_confirmed = 0",
                    (
                        execution_id,
                        project_id,
                        actor_id,
                        project_epoch,
                        generation,
                    ),
                )
                if updated.rowcount != 1:
                    raise HTTPException(409, _CONFLICT)
                cleanup_confirmed = True
            else:
                cleanup_confirmed = bool(execution["cleanup_confirmed"])

            conn.execute(
                "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
                (project_id,),
            )
            revisions = conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
            now = utcnow()
            conn.execute(
                "INSERT INTO events "
                "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    project_id,
                    revisions["event_seq"],
                    body.type,
                    execution_id,
                    actor_id,
                    now,
                    json.dumps(
                        {
                            "runtime_seq": body.runtime_seq,
                            "payload": body.payload.model_dump(mode="json"),
                        },
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                ),
            )
            result = RuntimeLifecycleEventResponse(
                execution_id=execution_id,
                runtime_seq=body.runtime_seq,
                type=body.type,
                event_seq=int(revisions["event_seq"]),
                cleanup_confirmed=cleanup_confirmed,
            )
            metadata = {
                "execution_id": execution_id,
                "project_epoch": project_epoch,
                "generation": generation,
                "knowledge_revision": int(revisions["knowledge_revision"]),
                "planning_revision": int(revisions["planning_revision"]),
                "event_seq": int(revisions["event_seq"]),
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
                execution_id=execution_id,
                status_code=200,
                response_body=result.model_dump(mode="json"),
                response_meta=metadata,
                created_at=now,
            )

    _set_response_headers(response, metadata, replayed)
    return result
