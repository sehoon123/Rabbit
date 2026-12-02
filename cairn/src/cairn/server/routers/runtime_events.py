from __future__ import annotations

from dataclasses import dataclass
import json
import sqlite3
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response
from pydantic import TypeAdapter
import rfc8785

from cairn.server.commands import (
    IdempotencyConflict,
    ReceiptJsonCodec,
    canonical_request_hash,
    load_receipt,
    record_receipt,
    strict_json_loads,
)
from cairn.server.db import get_conn
from cairn.server.models import (
    CleanupConfirmedEvent,
    DispatcherLocalReapCandidate,
    RuntimeLifecycleEventRequest,
    RuntimeTerminalEvent,
    RuntimeLifecycleEventResponse,
)
from cairn.server.services import utcnow

router = APIRouter(tags=["runtime-events"])
_EVENT_ADAPTER = TypeAdapter(RuntimeLifecycleEventRequest)
_RESPONSE_ADAPTER = TypeAdapter(RuntimeLifecycleEventResponse)
_RUNTIME_RECEIPT_JSON_CODEC = ReceiptJsonCodec(64 * 1024)
_MAX_RUNTIME_HISTORY_JSON_BYTES = 64 * 1024
_CONFLICT = "Runtime lifecycle event conflict"
_CLEANUP_ACTIVE = "CLEANUP_EXECUTION_ACTIVE"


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


@dataclass(frozen=True, slots=True)
class RuntimeHistoryEntry:
    project_event_seq: int
    event: RuntimeLifecycleEventRequest
    payload_json: str


def _runtime_payload_json(event: RuntimeLifecycleEventRequest) -> str:
    return json.dumps(
        {
            "runtime_seq": event.runtime_seq,
            "payload": event.payload.model_dump(mode="json"),
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _bounded_text(row: sqlite3.Row, name: str, maximum_bytes: int) -> str:
    if row[f"{name}_type"] != "text":
        raise ValueError(f"runtime history {name} must use SQLite TEXT storage")
    value = row[f"{name}_bytes"]
    if type(value) is not bytes:
        raise ValueError(f"runtime history {name} exceeds its storage bound")
    if len(value) > maximum_bytes:
        raise ValueError(f"runtime history {name} exceeds its storage bound")
    return value.decode("utf-8")


def _runtime_history(
    conn: sqlite3.Connection, execution_id: str, project_id: str, actor_id: str,
) -> tuple[RuntimeHistoryEntry, ...]:
    # Read all rows for the TEXT execution ID and its BLOB alias.  Lifecycle
    # type filtering happens only after storage classes have been inspected, so
    # a BLOB alias cannot disappear from history merely because SQLite's IN
    # comparison treats it as distinct from TEXT.
    rows = conn.execute(
        "SELECT event_seq, typeof(event_seq) AS event_seq_type, "
        "typeof(execution_id) AS execution_id_type, "
        "CASE WHEN length(CAST(execution_id AS BLOB)) <= 256 "
        "THEN CAST(execution_id AS BLOB) ELSE 0 END AS execution_id_bytes, "
        "typeof(project_id) AS project_id_type, "
        "CASE WHEN length(CAST(project_id AS BLOB)) <= 256 "
        "THEN CAST(project_id AS BLOB) ELSE 0 END AS project_id_bytes, "
        "typeof(actor_id) AS actor_id_type, "
        "CASE WHEN length(CAST(actor_id AS BLOB)) <= 256 "
        "THEN CAST(actor_id AS BLOB) ELSE 0 END AS actor_id_bytes, "
        "typeof(type) AS type_type, "
        "CASE WHEN length(CAST(type AS BLOB)) <= 64 "
        "THEN CAST(type AS BLOB) ELSE 0 END AS type_bytes, "
        "typeof(payload_json) AS payload_json_type, "
        "CASE WHEN length(CAST(payload_json AS BLOB)) <= ? "
        "THEN CAST(payload_json AS BLOB) ELSE 0 END AS payload_json_bytes "
        "FROM events WHERE execution_id = ? OR "
        "(typeof(execution_id) = 'blob' AND execution_id = CAST(? AS BLOB)) "
        "ORDER BY event_seq",
        (_MAX_RUNTIME_HISTORY_JSON_BYTES, execution_id, execution_id),
    ).fetchall()
    history: list[RuntimeHistoryEntry] = []
    lifecycle_types = {b"runtime_terminal", b"cleanup_confirmed"}
    for row in rows:
        type_bytes = row["type_bytes"]
        if type(type_bytes) is not bytes or type_bytes not in lifecycle_types:
            continue
        try:
            stored_type = _bounded_text(row, "type", 64)
            stored_execution_id = _bounded_text(row, "execution_id", 256)
            stored_project_id = _bounded_text(row, "project_id", 256)
            stored_actor_id = _bounded_text(row, "actor_id", 256)
            payload_json = _bounded_text(
                row, "payload_json", _MAX_RUNTIME_HISTORY_JSON_BYTES
            )
            if (
                row["event_seq_type"] != "integer"
                or type(row["event_seq"]) is not int
                or row["event_seq"] < 1
                or stored_execution_id != execution_id
                or stored_project_id != project_id
                or stored_actor_id != actor_id
            ):
                raise ValueError("runtime history identity does not match")
            envelope = strict_json_loads(payload_json)
            if type(envelope) is not dict or set(envelope) != {"runtime_seq", "payload"}:
                raise ValueError("runtime history envelope is not exact")
            event = _EVENT_ADAPTER.validate_python(
                {
                    "runtime_seq": envelope["runtime_seq"],
                    "type": stored_type,
                    "payload": envelope["payload"],
                },
                strict=True,
            )
        except (KeyError, TypeError, UnicodeError, ValueError, RecursionError) as exc:
            raise HTTPException(409, _CONFLICT) from exc
        history.append(RuntimeHistoryEntry(row["event_seq"], event, payload_json))
    if [entry.event.runtime_seq for entry in history] != list(
        range(1, len(history) + 1)
    ):
        raise HTTPException(409, _CONFLICT)
    return tuple(history)


def _validate_receipt_metadata(
    value: object,
    *,
    execution_id: str,
    project_epoch: int,
    generation: int,
    event_seq: int,
) -> dict[str, object]:
    if type(value) is not dict or set(value) != {
        "execution_id",
        "project_epoch",
        "generation",
        "knowledge_revision",
        "planning_revision",
        "event_seq",
    }:
        raise ValueError("runtime receipt metadata is not exact")
    metadata = value
    if (
        metadata["execution_id"] != execution_id
        or type(metadata["execution_id"]) is not str
        or metadata["project_epoch"] != project_epoch
        or type(metadata["project_epoch"]) is not int
        or metadata["generation"] != generation
        or type(metadata["generation"]) is not int
        or metadata["event_seq"] != event_seq
        or type(metadata["event_seq"]) is not int
    ):
        raise ValueError("runtime receipt metadata identity does not match")
    for name in ("knowledge_revision", "planning_revision"):
        revision = metadata[name]
        if type(revision) is not int or not 0 <= revision <= 2**53 - 1:
            raise ValueError("runtime receipt revision is invalid")
    return metadata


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


def _has_legacy_conclude(conn: sqlite3.Connection, execution: sqlite3.Row) -> bool:
    # Both success paths emit step.finished. Only the CLI /conclude receipt
    # distinguishes it from SDK /finish, which can succeed before the sidecar exits.
    project_id, step_id = execution["project_id"], execution["step_id"]
    return conn.execute(
        "SELECT 1 FROM receipts WHERE scope_key = ? AND project_id = ? AND execution_id = ? "
        "AND actor_id = ? AND method = 'POST' AND path = ? AND status_code = 200 "
        "AND created_at = ? LIMIT 1",
        (f"project:{project_id}", project_id, execution["execution_id"], execution["owner_actor"],
         f"/projects/{project_id}/steps/{step_id}/conclude", execution["finished_at"]),
    ).fetchone() is not None


@router.get("/dispatcher/local-reap-candidates")
def list_dispatcher_local_reap_candidates(request: Request) -> list[DispatcherLocalReapCandidate]:
    """Provide server evidence to the opt-in local owner; never change cleanup state here."""
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Local cleanup candidates require authenticated host authority")
    result = []
    with get_conn() as conn:
        conn.execute("BEGIN")
        executions = conn.execute(
            "SELECT * FROM executions WHERE owner_actor = ? AND cleanup_confirmed = 0 "
            "AND status IN ('succeeded', 'failed', 'rejected', 'cancelled', 'expired', 'uncertain') "
            "ORDER BY project_id, finished_at, execution_id",
            (actor_id,),
        )
        for execution in executions:
            execution_id, project_id = execution["execution_id"], execution["project_id"]
            try:
                _require_canonical_uuid(execution_id)
                history = _runtime_history(conn, execution_id, project_id, actor_id)
                if len(history) > 1 or (history and not isinstance(history[0].event, RuntimeTerminalEvent)):
                    continue
                terminal = history[0].event if history else None
                exit_observed = bool(
                    isinstance(terminal, RuntimeTerminalEvent)
                    and terminal.payload.outcome != "lost" and terminal.payload.exit_code is not None
                )
                if not exit_observed and execution["status"] == "succeeded":
                    # The local CLI /conclude consumes the exited worker's output;
                    # a successful Decision likewise applies a plan parsed from that output.
                    exit_observed = execution["kind"] == "decide" or _has_legacy_conclude(conn, execution)
                result.append(DispatcherLocalReapCandidate(
                    project_id=project_id, execution_id=execution_id, kind=execution["kind"],
                    project_epoch=execution["project_epoch"], generation=execution["generation"],
                    lease_expires_at=execution["lease_expires_at"], runtime_seq=len(history) + 1,
                    exit_observed=exit_observed,
                ))
            except (HTTPException, TypeError, ValueError):
                # A damaged identity or conflicting lifecycle history isn't proof.
                continue
    return result


@router.get("/projects/{project_id}/executions/{execution_id}/state")
def get_execute_execution_state(
    project_id: str,
    execution_id: str,
    request: Request,
    response: Response,
    header_execution_id: Annotated[str, Header(alias="X-Rabbit-Execution-Id")],
    project_epoch: Annotated[int, Header(alias="X-Rabbit-Project-Epoch", ge=0)],
    generation: Annotated[int, Header(alias="X-Rabbit-Generation", ge=0)],
) -> dict[str, object]:
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "internal" or not actor_id:
        raise HTTPException(403, "Execute state requires authenticated host authority")

    execution_id = _require_canonical_uuid(execution_id)
    header_execution_id = _require_canonical_uuid(header_execution_id)
    if execution_id != header_execution_id:
        raise HTTPException(409, _CONFLICT)

    with get_conn() as conn:
        row = conn.execute(
            "SELECT e.*, p.status AS project_status, p.project_epoch AS current_project_epoch, "
            "s.active_execution_id AS step_active_execution_id, "
            "s.generation AS step_generation "
            "FROM executions e JOIN projects p ON p.id = e.project_id "
            "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
            "WHERE e.execution_id = ? AND e.project_id = ? AND e.kind = 'execute' "
            "AND e.owner_actor = ? AND e.project_epoch = ? AND e.generation = ?",
            (execution_id, project_id, actor_id, project_epoch, generation),
        ).fetchone()
        if row is None:
            raise HTTPException(
                409,
                {
                    "code": "UNRESOLVED_EXECUTE_AUTHORITY",
                    "message": "Execute identity is not owned by this host",
                },
            )
        now = utcnow()
        current = bool(
            row["project_status"] == "active"
            and row["current_project_epoch"] == project_epoch
            and row["step_generation"] == generation
            and row["step_active_execution_id"] == execution_id
            and row["status"] in {"claimed", "running"}
            and row["revoked_at"] is None
            and isinstance(row["lease_expires_at"], str)
            and row["lease_expires_at"] > now
        )
        result = {
            "project_id": project_id,
            "step_id": row["step_id"],
            "execution_id": execution_id,
            "owner_actor": actor_id,
            "project_epoch": project_epoch,
            "generation": generation,
            "status": row["status"],
            "current": current,
            "project_status": row["project_status"],
        }

    response.headers["X-Rabbit-Execution-Id"] = execution_id
    response.headers["X-Rabbit-Project-Epoch"] = str(project_epoch)
    response.headers["X-Rabbit-Generation"] = str(generation)
    return result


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
        history = _runtime_history(conn, execution_id, project_id, actor_id)
        next_seq = len(history) + 1
        if isinstance(body, CleanupConfirmedEvent) and body.payload.supervisor_id == "linux-subreaper-v1":
            has_terminal_predecessor = any(
                entry.event.type == "runtime_terminal"
                and entry.event.runtime_seq == 1
                for entry in history
            )
            if execution["kind"] == "execute" and (body.runtime_seq != 2 or not has_terminal_predecessor):
                raise HTTPException(409, _CONFLICT)
            if execution["kind"] == "decide" and body.runtime_seq != 1:
                raise HTTPException(409, _CONFLICT)
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=_RUNTIME_RECEIPT_JSON_CODEC,
            )
            if receipt is not None:
                if (
                    receipt.scope_key != f"project:{project_id}"
                    or receipt.project_id != project_id
                    or receipt.actor_id != actor_id
                    or receipt.submission_key != submission_key
                    or receipt.request_hash != request_hash
                    or receipt.method != "POST"
                    or receipt.path != path
                    or receipt.execution_id != execution_id
                    or receipt.status_code != 200
                ):
                    raise ValueError("runtime receipt request identity does not match")
                result = _RESPONSE_ADAPTER.validate_python(
                    receipt.response_body, strict=True
                )
                if (
                    result.execution_id != execution_id
                    or result.runtime_seq != body.runtime_seq
                    or result.type != body.type
                ):
                    raise ValueError("runtime receipt response identity does not match")
                metadata = _validate_receipt_metadata(
                    receipt.response_meta,
                    execution_id=execution_id,
                    project_epoch=project_epoch,
                    generation=generation,
                    event_seq=result.event_seq,
                )
                matching = [
                    entry for entry in history
                    if entry.project_event_seq == result.event_seq
                ]
                if (
                    len(matching) != 1
                    or matching[0].event.type != body.type
                    or matching[0].payload_json != _runtime_payload_json(body)
                    or (
                        isinstance(body, CleanupConfirmedEvent)
                        and result.cleanup_confirmed is not True
                    )
                ):
                    raise ValueError("runtime receipt does not match stored event")
        except (
            IdempotencyConflict,
            TypeError,
            UnicodeError,
            ValueError,
            RecursionError,
        ) as exc:
            raise HTTPException(409, _CONFLICT) from exc

        if receipt is not None:
            replayed = True
        else:
            if body.runtime_seq != next_seq:
                raise HTTPException(409, _CONFLICT)
            if isinstance(body, CleanupConfirmedEvent):
                if execution["cleanup_confirmed"]:
                    raise HTTPException(409, _CONFLICT)
                if execution["status"] in {"claimed", "running"}:
                    raise HTTPException(409, _CLEANUP_ACTIVE)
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
                    _runtime_payload_json(body),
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
                json_codec=_RUNTIME_RECEIPT_JSON_CODEC,
            )

    _set_response_headers(response, metadata, replayed)
    return result
