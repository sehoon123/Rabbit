from datetime import datetime, timezone
import hashlib
import json
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response
from pydantic import ValidationError
import rfc8785
from starlette.concurrency import run_in_threadpool

from cairn.server.commands import (
    IdempotencyConflict,
    canonical_json_bytes,
    canonical_request_hash,
    load_receipt,
    receipt_authority_digest,
    record_receipt,
    strict_json_loads,
)
from cairn.server.db import get_conn
from cairn.server.heartbeat_authority import (
    HeartbeatChainTip,
    decode_execution_heartbeat_storage,
    encode_execution_heartbeat_storage,
    heartbeat_member_digest,
)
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
    ApproveStepRetryRequest,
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
_EXECUTE_RECEIPT_BOUNDS = {
    "scope_key": 512, "project_id": 256, "actor_id": 256,
    "submission_key": 512, "request_hash": 64, "method": 16,
    "path": 4096, "execution_id": 256, "status_code": 3,
    "response_body_json": 9_502_720, "response_meta_json": 9_502_720,
    "created_at": 20,
}


def _bounded_receipt_projection() -> str:
    return ", ".join(
        f"typeof({name}) AS {name}_type, "
        f"CASE WHEN length(CAST({name} AS BLOB)) <= {maximum} "
        f"THEN CAST({name} AS BLOB) ELSE NULL END AS {name}_bytes"
        for name, maximum in _EXECUTE_RECEIPT_BOUNDS.items()
    )


def _decode_bounded_receipt(row: Any) -> dict[str, Any]:
    decoded: dict[str, Any] = {}
    for name in _EXECUTE_RECEIPT_BOUNDS:
        raw = row[f"{name}_bytes"]
        storage_type = row[f"{name}_type"]
        if name == "status_code":
            if storage_type != "integer" or type(raw) is not bytes:
                raise ValueError("receipt status storage is invalid")
            text = raw.decode("ascii")
            value = int(text)
            if str(value) != text or not 100 <= value <= 599:
                raise ValueError("receipt status storage is invalid")
            decoded[name] = value
        else:
            if storage_type != "text" or type(raw) is not bytes:
                raise ValueError(f"receipt {name} storage is invalid")
            decoded[name] = raw.decode("utf-8")
    return decoded


def _execute_chain_member(
    *,
    receipt_digest: str,
    submission_key: str,
    request_hash: str,
    path: str,
    created_at: str,
    previous_lease_expires_at: str,
    lease_expires_at: str,
    response_sha256: str,
    prior_chain_sha256: str,
) -> dict[str, Any]:
    return {
        "version": 1,
        "receipt_sha256": receipt_digest,
        "submission_key": submission_key,
        "request_hash": request_hash,
        "path": path,
        "created_at": created_at,
        "previous_lease_expires_at": previous_lease_expires_at,
        "lease_expires_at": lease_expires_at,
        "response_sha256": response_sha256,
        "prior_chain_sha256": prior_chain_sha256,
    }


def _execute_chain_tip(
    conn: Any, *, project_id: str, execution_id: str, claim_root: str,
    claim_lease_expires_at: str, worker: str, project_epoch: int,
    generation: int, execution_storage: Any,
) -> tuple[str, str, str | None, list[dict[str, Any]]]:
    """Validate the unique linear receipt chain held by the execution row."""
    prior = claim_root
    issued_lease = claim_lease_expires_at
    latest_at: str | None = None
    paths = (
        f"/projects/{project_id}/steps/", f"/projects/{project_id}/intents/",
    )
    stored_rows = conn.execute(
        f"SELECT rowid AS receipt_rowid, {_bounded_receipt_projection()} "
        "FROM receipts WHERE execution_id = ? "
        "AND (path LIKE ? OR path LIKE ?) ORDER BY created_at, rowid",
        (execution_id, paths[0] + "%/heartbeat", paths[1] + "%/heartbeat"),
    ).fetchall()
    try:
        rows = [_decode_bounded_receipt(row) for row in stored_rows]
    except (TypeError, UnicodeError, ValueError) as exc:
        raise HTTPException(409, "Execute heartbeat authority chain is invalid") from exc
    validated: list[dict[str, Any]] = []
    for stored in rows:
        try:
            response_body = strict_json_loads(stored["response_body_json"])
            response_meta = strict_json_loads(stored["response_meta_json"])
            step = Step.model_validate(response_body, strict=True)
            if type(response_meta) is not dict:
                raise ValueError("heartbeat receipt metadata has the wrong shape")
            expected_paths = {
                f"/projects/{project_id}/steps/{step.id}/heartbeat",
                f"/projects/{project_id}/intents/{step.id}/heartbeat",
            }
            expected_hash = canonical_request_hash(
                method="POST", path=stored["path"], body={"worker": worker},
                identity={"execution_id": execution_id, "project_epoch": project_epoch,
                          "generation": generation},
                expected_planning_revision=None,
            )
            receipt_digest = receipt_authority_digest(
                scope_key=stored["scope_key"], project_id=stored["project_id"],
                actor_id=stored["actor_id"], submission_key=stored["submission_key"],
                request_hash=stored["request_hash"], method=stored["method"],
                path=stored["path"], execution_id=stored["execution_id"],
                status_code=stored["status_code"], response_body=response_body,
                response_meta=response_meta, created_at=stored["created_at"],
            )
            member = _execute_chain_member(
                receipt_digest=receipt_digest, submission_key=stored["submission_key"],
                request_hash=stored["request_hash"], path=stored["path"],
                created_at=stored["created_at"], previous_lease_expires_at=issued_lease,
                lease_expires_at=response_meta["lease_expires_at"],
                response_sha256=hashlib.sha256(canonical_json_bytes(response_body)).hexdigest(),
                prior_chain_sha256=prior,
            )
            chain_digest = heartbeat_member_digest(member)
            committed_at = datetime.strptime(
                stored["created_at"], "%Y-%m-%dT%H:%M:%SZ",
            ).replace(tzinfo=timezone.utc)
            prior_expiry = datetime.strptime(
                issued_lease, "%Y-%m-%dT%H:%M:%SZ",
            ).replace(tzinfo=timezone.utc)
            issued_expiry = datetime.strptime(
                response_meta["lease_expires_at"], "%Y-%m-%dT%H:%M:%SZ",
            ).replace(tzinfo=timezone.utc)
            if (
                stored["scope_key"] != f"project:{project_id}"
                or stored["project_id"] != project_id
                or stored["execution_id"] != execution_id
                or stored["method"] != "POST" or stored["status_code"] != 200
                or stored["path"] not in expected_paths
                or stored["request_hash"] != expected_hash
                or step.worker != worker or step.last_heartbeat_at != stored["created_at"]
                or set(response_meta) != {
                    "execution_id", "project_epoch", "generation",
                    "previous_lease_expires_at", "lease_expires_at",
                    "knowledge_revision", "planning_revision", "event_seq",
                }
                or response_meta["execution_id"] != execution_id
                or response_meta["project_epoch"] != project_epoch
                or response_meta["generation"] != generation
                or response_meta["previous_lease_expires_at"] != issued_lease
                or prior_expiry <= committed_at or issued_expiry <= committed_at
                or (latest_at is not None and stored["created_at"] < latest_at)
                or any(type(response_meta[name]) is not int or not 0 <= response_meta[name] <= 2**53 - 1
                       for name in ("knowledge_revision", "planning_revision", "event_seq"))
            ):
                raise ValueError("heartbeat receipt differs from its authority member")
        except (KeyError, RecursionError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
            raise HTTPException(409, "Execute heartbeat authority chain is invalid") from exc
        validated.append({
            "actor_id": stored["actor_id"], "submission_key": stored["submission_key"],
            "request_hash": stored["request_hash"], "created_at": stored["created_at"],
            "response_body": response_body, "response_meta": response_meta,
            "chain_sha256": chain_digest,
        })
        prior = chain_digest
        issued_lease = response_meta["lease_expires_at"]
        latest_at = stored["created_at"]
    try:
        snapshot, stored_tip = decode_execution_heartbeat_storage(
            execution_storage, allow_legacy_snapshot=False,
        )
    except (RecursionError, TypeError, UnicodeError, ValueError) as exc:
        raise HTTPException(409, "Execute heartbeat authority chain is invalid") from exc
    if snapshot is not None:
        raise HTTPException(409, "Execute heartbeat authority chain is invalid")
    if rows:
        if stored_tip != HeartbeatChainTip(prior, latest_at, issued_lease):
            raise HTTPException(409, "Execute heartbeat authority chain is invalid")
    elif stored_tip is not None:
        raise HTTPException(409, "Execute heartbeat authority chain is invalid")
    return prior, issued_lease, latest_at, validated


def _require_execute_committed_authority(
    conn: Any, *, project_id: str, step_id: str, execution_id: str,
    worker: str, project_epoch: int, generation: int,
) -> tuple[Any, str, str]:
    execution = conn.execute(
        "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
        "AND step_id = ? AND kind = 'execute' LIMIT 2",
        (execution_id, project_id, step_id),
    ).fetchall()
    stored_claims = conn.execute(
        f"SELECT {_bounded_receipt_projection()} FROM receipts "
        "WHERE execution_id = ? AND path IN (?, ?) ORDER BY rowid LIMIT 2",
        (execution_id, f"/projects/{project_id}/steps/{step_id}/claim",
         f"/projects/{project_id}/intents/{step_id}/claim"),
    ).fetchall()
    try:
        claims = [_decode_bounded_receipt(row) for row in stored_claims]
    except (TypeError, UnicodeError, ValueError) as exc:
        raise HTTPException(409, "Execute authority chain is invalid") from exc
    events = conn.execute(
        "SELECT event_seq, actor_id, created_at, payload_json FROM events "
        "WHERE project_id = ? AND execution_id = ? AND type = 'execution.claimed' "
        "ORDER BY event_seq LIMIT 2",
        (project_id, execution_id),
    ).fetchall()
    try:
        if len(execution) != 1 or len(claims) != 1 or len(events) != 1:
            raise ValueError("claim authority is missing")
        current = execution[0]
        stored = claims[0]
        event = events[0]
        body = strict_json_loads(stored["response_body_json"])
        meta = strict_json_loads(stored["response_meta_json"])
        claim_digest = receipt_authority_digest(
            scope_key=stored["scope_key"], project_id=stored["project_id"],
            actor_id=stored["actor_id"], submission_key=stored["submission_key"],
            request_hash=stored["request_hash"], method=stored["method"],
            path=stored["path"], execution_id=stored["execution_id"],
            status_code=stored["status_code"], response_body=body,
            response_meta=meta, created_at=stored["created_at"],
        )
        payload = strict_json_loads(event["payload_json"])
        legacy = {"step_id": step_id, "worker": worker}
        if payload not in (legacy, {**legacy, "authority_sha256": claim_digest}):
            raise ValueError("claim event differs from receipt")
        if (
            current["worker"] != worker or current["project_epoch"] != project_epoch
            or current["generation"] != generation
            or stored["actor_id"] != current["owner_actor"]
            or stored["created_at"] != event["created_at"]
            or meta.get("execution_id") != execution_id
            or meta.get("project_epoch") != project_epoch
            or meta.get("generation") != generation
        ):
            raise ValueError("claim authority differs from execution")
        root = heartbeat_member_digest({
            "version": 1,
            "claim_event_sha256": hashlib.sha256(canonical_json_bytes({
                "event_seq": event["event_seq"], "actor_id": event["actor_id"],
                "created_at": event["created_at"], "payload": payload,
            })).hexdigest(),
            "claim_receipt_sha256": claim_digest,
        })
        _tip, lease, latest_at, _members = _execute_chain_tip(
            conn, project_id=project_id, execution_id=execution_id,
            claim_root=root, claim_lease_expires_at=meta["lease_expires_at"],
            worker=worker, project_epoch=project_epoch, generation=generation,
            execution_storage=current["input_snapshot_json"],
        )
        heartbeat_at = latest_at or event["created_at"]
        if current["lease_expires_at"] != lease:
            raise ValueError("execution lease differs from committed authority")
        return current, lease, heartbeat_at
    except (KeyError, RecursionError, TypeError, UnicodeError, ValueError) as exc:
        raise HTTPException(409, "Execute authority chain is invalid") from exc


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
            if current["reconciliation_required"] == 1:
                raise HTTPException(
                    409,
                    "Quarantined steps require an execution-bound retry disposition",
                )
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
    "/projects/{project_id}/steps/{step_id}/retry-decline",
    response_model=Step,
)
def decline_step_retry(
    project_id: str,
    step_id: str,
    request: Request,
    expected_project_epoch: Annotated[
        int, Header(alias="X-Rabbit-Expected-Project-Epoch", ge=0, le=2**53 - 1)
    ],
    reviewed_execution_id: Annotated[
        UUID, Header(alias="X-Rabbit-Execution-Id")
    ],
    reviewed_generation: Annotated[
        int, Header(alias="X-Rabbit-Generation", ge=1, le=2**53 - 2)
    ],
):
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "session" or not actor_id:
        raise HTTPException(403, "Retry disposition requires an authenticated operator")

    execution_id = str(reviewed_execution_id)
    conflict = HTTPException(409, "Step retry disposition conflict")
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        project = conn.execute(
            "SELECT status, project_epoch, typeof(project_epoch) AS epoch_type "
            "FROM projects WHERE id = ? AND protocol_mode = 'strict_v1' LIMIT 2",
            (project_id,),
        ).fetchall()
        step = conn.execute(
            "SELECT * FROM steps WHERE project_id = ? AND id = ? LIMIT 2",
            (project_id, step_id),
        ).fetchall()
        executions = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
            "AND step_id = ? AND kind = 'execute' AND generation = ? LIMIT 2",
            (execution_id, project_id, step_id, reviewed_generation),
        ).fetchall()
        produced_fact = conn.execute(
            "SELECT 1 FROM facts WHERE project_id = ? "
            "AND producer_execution_id = ? LIMIT 1",
            (project_id, execution_id),
        ).fetchone()
        if len(project) != 1 or len(step) != 1 or len(executions) != 1:
            raise conflict
        project_row = project[0]
        step_row = step[0]
        execution = executions[0]
        if (
            project_row["status"] != "active"
            or project_row["epoch_type"] != "integer"
            or project_row["project_epoch"] != expected_project_epoch
            or type(step_row["generation"]) is not int
            or step_row["generation"] != reviewed_generation + 1
            or step_row["to_fact_id"] is not None
            or step_row["concluded_at"] is not None
            or step_row["worker"] is not None
            or step_row["active_execution_id"] is not None
            or step_row["abandoned"] != 0
            or step_row["reconciliation_required"] != 1
            or type(execution["project_epoch"]) is not int
            or execution["project_epoch"] != expected_project_epoch
            or type(execution["generation"]) is not int
            or execution["generation"] != reviewed_generation
            or execution["status"] not in {"cancelled", "expired"}
            or produced_fact is not None
        ):
            raise conflict

        updated = conn.execute(
            "UPDATE steps SET abandoned = 1, reconciliation_required = 0 "
            "WHERE project_id = ? AND id = ? AND generation = ? "
            "AND to_fact_id IS NULL AND concluded_at IS NULL "
            "AND worker IS NULL AND active_execution_id IS NULL "
            "AND abandoned = 0 AND reconciliation_required = 1",
            (project_id, step_id, reviewed_generation + 1),
        )
        if updated.rowcount != 1:
            raise conflict
        record_planning_change(
            conn,
            project_id,
            "step.retry_declined",
            actor_id,
            {
                "action": "decline_retry",
                "changed_fields": ["abandoned", "reconciliation_required"],
                "execution_id": execution_id,
                "generation": reviewed_generation,
                "project_epoch": expected_project_epoch,
                "step_id": step_id,
            },
        )
        stored = conn.execute(
            "SELECT * FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        return step_to_model(conn, stored, project_id)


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
            response_body = result.model_dump(mode="json", by_alias=True)
            claim_digest = receipt_authority_digest(
                scope_key=f"project:{project_id}", project_id=project_id,
                actor_id=actor_id, submission_key=submission_key,
                request_hash=request_hash, method="POST", path=path,
                execution_id=identity.execution_id, status_code=200,
                response_body=response_body, response_meta=metadata, created_at=now,
            )
            anchored = conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? "
                "AND execution_id = ? AND type = 'execution.claimed' AND event_seq = ?",
                (
                    json.dumps(
                        {"step_id": step_id, "worker": body.worker,
                         "authority_sha256": claim_digest},
                        ensure_ascii=False, separators=(",", ":"),
                    ),
                    project_id, identity.execution_id, revisions["event_seq"],
                ),
            )
            if anchored.rowcount != 1:
                raise HTTPException(409, "Execute claim authority could not be anchored")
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
                response_body=response_body,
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
        active_execution = require_active_execute(
            conn,
            project_id=project_id,
            step_id=step_id,
            execution_id=str(execution_id),
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            now=now,
        )
        claim_rows = conn.execute(
            "SELECT * FROM receipts WHERE execution_id = ? "
            "AND path IN (?, ?) ORDER BY rowid LIMIT 2",
            (
                str(execution_id),
                f"/projects/{project_id}/steps/{step_id}/claim",
                f"/projects/{project_id}/intents/{step_id}/claim",
            ),
        ).fetchall()
        claim_events = conn.execute(
            "SELECT event_seq, actor_id, created_at, payload_json FROM events "
            "WHERE project_id = ? AND execution_id = ? "
            "AND type = 'execution.claimed' ORDER BY event_seq LIMIT 2",
            (project_id, str(execution_id)),
        ).fetchall()
        try:
            if len(claim_rows) != 1 or len(claim_events) != 1:
                raise ValueError("claim authority is missing")
            claim_receipt = claim_rows[0]
            claim_body = strict_json_loads(claim_receipt["response_body_json"])
            claim_meta = strict_json_loads(claim_receipt["response_meta_json"])
            claim_digest = receipt_authority_digest(
                scope_key=claim_receipt["scope_key"], project_id=claim_receipt["project_id"],
                actor_id=claim_receipt["actor_id"], submission_key=claim_receipt["submission_key"],
                request_hash=claim_receipt["request_hash"], method=claim_receipt["method"],
                path=claim_receipt["path"], execution_id=claim_receipt["execution_id"],
                status_code=claim_receipt["status_code"], response_body=claim_body,
                response_meta=claim_meta, created_at=claim_receipt["created_at"],
            )
            claim_event = claim_events[0]
            claim_payload = strict_json_loads(claim_event["payload_json"])
            legacy_payload = {"step_id": step_id, "worker": body.worker}
            anchored_payload = {**legacy_payload, "authority_sha256": claim_digest}
            if claim_payload not in (legacy_payload, anchored_payload):
                raise ValueError("claim event differs from receipt")
            claim_root = heartbeat_member_digest({
                "version": 1,
                "claim_event_sha256": hashlib.sha256(canonical_json_bytes({
                    "event_seq": claim_event["event_seq"],
                    "actor_id": claim_event["actor_id"],
                    "created_at": claim_event["created_at"],
                    "payload": claim_payload,
                })).hexdigest(),
                "claim_receipt_sha256": claim_digest,
            })
            prior_chain_digest, committed_lease, _latest_at, chain = _execute_chain_tip(
                conn, project_id=project_id, execution_id=str(execution_id),
                claim_root=claim_root,
                claim_lease_expires_at=claim_meta["lease_expires_at"],
                worker=body.worker, project_epoch=project_epoch,
                generation=generation,
                execution_storage=active_execution["input_snapshot_json"],
            )
            if committed_lease != active_execution["lease_expires_at"]:
                raise ValueError("execution lease differs from committed heartbeat chain")
        except (KeyError, TypeError, ValueError) as exc:
            raise HTTPException(409, "Execute heartbeat authority chain is invalid") from exc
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
            matching = [
                member for member in chain
                if member["actor_id"] == actor_id
                and member["submission_key"] == submission_key
                and member["request_hash"] == request_hash
            ]
            if (
                receipt.execution_id != str(execution_id)
                or len(matching) != 1
                or matching[0]["created_at"] != receipt.created_at
                or matching[0]["response_body"] != receipt.response_body
                or matching[0]["response_meta"] != receipt.response_meta
            ):
                raise HTTPException(409, "Execute heartbeat authority chain is invalid")
            result = Step.model_validate(receipt.response_body, strict=True)
            metadata = receipt.response_meta
            replayed = True
        else:
            pre_project = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,),
            ).fetchone()
            pre_execution = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ?", (str(execution_id),),
            ).fetchone()
            pre_step = conn.execute(
                "SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id),
            ).fetchone()
            pre_events = conn.execute(
                "SELECT COUNT(*) AS count, MAX(event_seq) AS tip FROM events WHERE project_id = ?",
                (project_id,),
            ).fetchone()
            if pre_project is None or pre_execution is None or pre_step is None:
                raise HTTPException(409, "Execute heartbeat authority chain is invalid")
            for name in ("project_epoch", "knowledge_revision", "planning_revision", "event_seq"):
                if type(pre_project[name]) is not int or not 0 <= pre_project[name] <= 2**53 - 1:
                    raise HTTPException(409, "Execute heartbeat Project fence is invalid")
            expected_project = dict(pre_project)
            expected_execution = dict(pre_execution)
            expected_step = dict(pre_step)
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
            response_body = result.model_dump(mode="json", by_alias=True)
            receipt_digest = receipt_authority_digest(
                scope_key=f"project:{project_id}", project_id=project_id,
                actor_id=actor_id, submission_key=submission_key,
                request_hash=request_hash, method="POST", path=path,
                execution_id=str(execution_id), status_code=200,
                response_body=response_body, response_meta=metadata,
                created_at=accepted_at,
            )
            member = _execute_chain_member(
                receipt_digest=receipt_digest, submission_key=submission_key,
                request_hash=request_hash, path=path, created_at=accepted_at,
                previous_lease_expires_at=str(metadata["previous_lease_expires_at"]),
                lease_expires_at=str(metadata["lease_expires_at"]),
                response_sha256=hashlib.sha256(canonical_json_bytes(response_body)).hexdigest(),
                prior_chain_sha256=prior_chain_digest,
            )
            chain_digest = heartbeat_member_digest(member)
            heartbeat_storage = encode_execution_heartbeat_storage(
                snapshot_bytes=None,
                tip=HeartbeatChainTip(
                    chain_sha256=chain_digest, created_at=accepted_at,
                    lease_expires_at=str(metadata["lease_expires_at"]),
                ),
            )
            stored_tip = conn.execute(
                "UPDATE executions SET input_snapshot_json = ? WHERE execution_id = ? "
                "AND input_snapshot_json IS ?",
                (heartbeat_storage, str(execution_id), active_execution["input_snapshot_json"]),
            )
            if stored_tip.rowcount != 1:
                raise HTTPException(409, "Execute heartbeat authority chain is invalid")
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
                response_body=response_body,
                response_meta=metadata,
                created_at=accepted_at,
            )
            tip_digest, tip_lease, _tip_at, _members = _execute_chain_tip(
                conn, project_id=project_id, execution_id=str(execution_id),
                claim_root=claim_root,
                claim_lease_expires_at=claim_meta["lease_expires_at"],
                worker=body.worker, project_epoch=project_epoch,
                generation=generation, execution_storage=heartbeat_storage,
            )
            if tip_digest != chain_digest or tip_lease != metadata["lease_expires_at"]:
                raise HTTPException(409, "Execute heartbeat authority chain is invalid")
            expected_execution.update({
                "status": "running", "started_at": pre_execution["started_at"] or accepted_at,
                "lease_expires_at": metadata["lease_expires_at"],
                "input_snapshot_json": heartbeat_storage,
            })
            expected_step["last_heartbeat_at"] = accepted_at
            final_project = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,),
            ).fetchone()
            final_execution = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ?", (str(execution_id),),
            ).fetchone()
            final_step = conn.execute(
                "SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id),
            ).fetchone()
            final_events = conn.execute(
                "SELECT COUNT(*) AS count, MAX(event_seq) AS tip FROM events WHERE project_id = ?",
                (project_id,),
            ).fetchone()
            if (
                final_project is None or final_execution is None or final_step is None
                or dict(final_project) != expected_project
                or dict(final_execution) != expected_execution
                or dict(final_step) != expected_step
                or tuple(final_events) != tuple(pre_events)
            ):
                raise HTTPException(409, "Execute heartbeat authority chain is invalid")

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
        if owned is None or owned["status"] not in {"claimed", "running", "cancelled"}:
            raise HTTPException(409, "Execute identity is not current")
        committed_execution, committed_lease, committed_heartbeat = (
            _require_execute_committed_authority(
                conn, project_id=project_id, step_id=step_id,
                execution_id=str(execution_id), worker=body.worker,
                project_epoch=project_epoch, generation=generation,
            )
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
            terminal_events = conn.execute(
                "SELECT event_seq, actor_id, created_at, payload_json FROM events "
                "WHERE project_id = ? AND execution_id = ? AND type = 'execution.cancelled' "
                "ORDER BY event_seq LIMIT 2",
                (project_id, str(execution_id)),
            ).fetchall()
            metadata = receipt.response_meta
            try:
                result = Step.model_validate(receipt.response_body, strict=True)
                terminal_payload = strict_json_loads(terminal_events[0]["payload_json"])
                if (
                    receipt.execution_id != str(execution_id)
                    or receipt.path != path or receipt.method != "POST"
                    or receipt.status_code != 200 or receipt.actor_id != actor_id
                    or owned["status"] != "cancelled" or len(terminal_events) != 1
                    or terminal_events[0]["actor_id"] != actor_id
                    or terminal_events[0]["created_at"] != receipt.created_at
                    or terminal_events[0]["event_seq"] <= metadata["event_seq"] - 1
                    or terminal_events[0]["created_at"] < committed_heartbeat
                    or terminal_payload != {"step_id": step_id, "reason": "dispatcher_release"}
                    or metadata.get("execution_id") != str(execution_id)
                    or metadata.get("project_epoch") != project_epoch
                    or metadata.get("generation") != generation
                    or metadata.get("lease_expires_at") != committed_lease
                    or metadata.get("event_seq") != terminal_events[0]["event_seq"]
                    or result.id != step_id or result.worker is not None
                    or result.last_heartbeat_at is not None
                ):
                    raise ValueError("release evidence differs from receipt")
            except (IndexError, KeyError, RecursionError, TypeError, ValueError, ValidationError) as exc:
                raise HTTPException(409, "Execute release receipt is invalid") from exc
            replayed = True
        else:
            live_step = conn.execute(
                "SELECT * FROM steps WHERE project_id = ? AND id = ? LIMIT 2",
                (project_id, step_id),
            ).fetchall()
            if (
                owned["status"] not in {"claimed", "running"}
                or committed_execution["lease_expires_at"] != committed_lease
                or len(live_step) != 1
                or live_step[0]["active_execution_id"] != str(execution_id)
                or live_step[0]["worker"] != body.worker
                or live_step[0]["last_heartbeat_at"] != committed_heartbeat
            ):
                raise HTTPException(409, "Execute identity is not current")
            pre_project = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
            pre_execution = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ?", (str(execution_id),),
            ).fetchone()
            pre_step = live_step[0]
            if (
                pre_project is None or pre_execution is None
                or type(pre_project["event_seq"]) is not int
                or not 0 <= pre_project["event_seq"] < 2**53 - 1
            ):
                raise HTTPException(409, "Execute release Project fence is invalid")
            expected_project = dict(pre_project)
            expected_project["event_seq"] += 1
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
            expected_execution = dict(pre_execution)
            expected_execution.update({
                "status": "cancelled", "finished_at": accepted_at,
                "revoked_at": accepted_at, "reason": "dispatcher_release",
            })
            expected_step = dict(pre_step)
            expected_step.update({
                "generation": generation + 1, "active_execution_id": None,
                "worker": None, "last_heartbeat_at": None,
                "reconciliation_required": 1,
            })
            final_project = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,),
            ).fetchone()
            final_execution = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ?", (str(execution_id),),
            ).fetchone()
            final_step = conn.execute(
                "SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id),
            ).fetchone()
            new_events = conn.execute(
                "SELECT event_seq, type, execution_id, actor_id, created_at, payload_json "
                "FROM events WHERE project_id = ? AND event_seq > ? ORDER BY event_seq",
                (project_id, pre_project["event_seq"]),
            ).fetchall()
            if (
                final_project is None or final_execution is None or final_step is None
                or dict(final_project) != expected_project
                or dict(final_execution) != expected_execution
                or dict(final_step) != expected_step
                or len(new_events) != 1
                or tuple(new_events[0]) != (
                    pre_project["event_seq"] + 1, "execution.cancelled",
                    str(execution_id), actor_id, accepted_at,
                    json.dumps(
                        {"step_id": step_id, "reason": "dispatcher_release"},
                        separators=(",", ":"),
                    ),
                )
            ):
                raise HTTPException(409, "Execute release transition is invalid")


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
    parts = _reconciliation_header(request, "Content-Type").split(";")
    if parts[0].strip(" \t").lower() != "application/json" or len(parts) > 2:
        raise HTTPException(422, _RECONCILIATION_INVALID)
    if len(parts) == 2:
        if "=" not in parts[1]:
            raise HTTPException(422, _RECONCILIATION_INVALID)
        name, value = (part.strip(" \t") for part in parts[1].split("=", 1))
        if name.lower() != "charset" or value.lower() != "utf-8":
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
    "/projects/{project_id}/steps/{step_id}/retry-approval",
    response_model=ReconcileStepResponse,
)
def approve_step_retry(
    project_id: str,
    step_id: str,
    body: ApproveStepRetryRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    expected_project_epoch: Annotated[
        int, Header(alias="X-Rabbit-Expected-Project-Epoch", ge=0, le=2**53 - 1)
    ],
    reviewed_execution_id: Annotated[
        UUID, Header(alias="X-Rabbit-Execution-Id")
    ],
    reviewed_generation: Annotated[
        int, Header(alias="X-Rabbit-Generation", ge=1, le=2**53 - 1)
    ],
):
    actor_id = getattr(request.state, "actor_id", None)
    if getattr(request.state, "auth_kind", None) != "session" or not actor_id:
        raise HTTPException(403, "Retry approval requires an authenticated operator")
    path = f"/projects/{project_id}/steps/{step_id}/retry-approval"
    result = reconcile_step_retry_safe_command(
        project_id=project_id,
        step_id=step_id,
        body=ReconcileStepRequest(disposition="retry_safe", note=body.note),
        actor_id=actor_id,
        submission_key=submission_key,
        execution_id=str(reviewed_execution_id),
        historical_project_epoch=None,
        historical_generation=reviewed_generation,
        expected_project_epoch=expected_project_epoch,
        command_path=path,
        derive_historical_binding=True,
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
