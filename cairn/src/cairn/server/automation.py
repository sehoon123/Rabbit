from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import sqlite3
import uuid
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException
from pydantic import ValidationError
import rfc8785

if TYPE_CHECKING:
    from cairn.dispatcher.decision_context import FrozenDecisionSnapshot
    from cairn.server.evidence import _EvidenceCommitmentPrefix

from cairn.context_capacity import CapacityBasis, CapacityMeasurement, DecisionCapacityReport, SNAPSHOT_CAPACITY_POLICY
from cairn.decision_review import ReviewResourcePin, ShadowDecisionSnapshot
from cairn.dispatcher.decision_context_selection import (
    DecisionContextBudgetError,
    build_selected_decision_context,
    decision_open_steps,
    measure_selected_decision_required_prefix,
)
from cairn.server.cleanup_recovery import cleanup_attestation_resolution
from cairn.server.commands import (
    APPLY_RECEIPT_JSON_CODEC,
    AUTHORITY_RECEIPT_JSON_CODEC,
    IdempotencyConflict,
    ReceiptJsonTooLarge,
    ReceiptStorageError,
    StoredReceipt,
    canonical_json_bytes,
    canonical_request_hash,
    execute_claim_request_hash_matches,
    load_receipt,
    record_receipt,
    receipt_authority_digest,
    strict_json_loads,
)
from cairn.server.db import get_conn
from cairn.server.decision_review_snapshot import ReviewClaimAuthority, project_frozen_decision_review
from cairn.server.event_storage import (
    EVENT_STORAGE_ALIAS_PROBE_QUERY as _APPLY_EVENT_STORAGE_ALIAS_PROBE_QUERY,
    MODEL_CHILD_EVENT_SEQS_QUERY as _MODEL_CHILD_EVENT_SEQS_QUERY,
    has_event_storage_alias,
    model_child_event_seqs_for_execution as _model_child_event_seqs_for_execution,
)
from cairn.server.heartbeat_authority import (
    MAX_DECISION_HEARTBEAT_TIP_BYTES,
    HeartbeatChainTip,
    decode_execution_heartbeat_storage,
    encode_decision_heartbeat_tip,
    heartbeat_member_digest,
)
from cairn.server.models import (
    ConflictCandidateCommitResult,
    DecideClaimRequest,
    DecisionState,
    FinishStepRequest,
    HeartbeatRequest,
    MAX_EVIDENCE_RELATION_EVENTS,
    ModelConflictBatchManifest,
    ModelConflictCandidateEventPayload,
    NormalizedEvidenceRelation,
    PlanCommit,
    PlanDeltaRequest,
    PlanStepCreate,
    PlanStepUpdate,
    PlanSubGoalCreate,
    PlanSubGoalDelete,
    PlanTerminalLimitation,
    ProjectDetail,
    ProjectMeta,
    ReconcileStepResponse,
    RelationSequenceError,
    RelationSequenceState,
    Step,
    _reduce_evidence_relation_sequence,
    fact_kind_for_test_result,
)
from cairn.server.project_review_admission import (
    ProjectReviewAdmission, ProjectionCapacityError, capacity_review_refusal, review_write_transaction,
)
from cairn.server.services import (
    MAX_PLANNING_EVENT_PAYLOAD_BYTES,
    PLANNING_EVENT_ID_SAMPLE_LIMIT,
    build_project_detail,
    check_project_active,
    clear_project_decide,
    expire_decide_leases,
    get_decide_timeout,
    next_goal_id,
    next_step_id,
    project_meta_from_row,
    utcnow,
)
from cairn.server.step_admission import OPEN_EXECUTE_STEP_SQL, has_execute_frontier, snapshot_execute_frontier

LOG = logging.getLogger(__name__)

_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_MAX_SNAPSHOT_BYTES = 8 * 1024 * 1024
_REQUIRED_CONTEXT_WARNING_BYTES = 26_214
_MAX_PLAN_BODY_BYTES = 1024 * 1024
_MAX_DECISION_EVENT_PAYLOAD_BYTES = 16 * 1024
_MAX_AUTHORITY_RECEIPT_JSON_BYTES = AUTHORITY_RECEIPT_JSON_CODEC.maximum_bytes
# Older Execute claim producers used ASCII JSON escaping.  A worker that fits the
# 8 MiB UTF-8 snapshot can therefore occupy up to three times as many bytes in an
# existing claim event (two UTF-16 surrogate escapes for one four-byte scalar).
# New producers use compact UTF-8, but lifecycle verification remains compatible
# with those bounded existing rows.
_MAX_EXECUTE_EVENT_PAYLOAD_BYTES = 3 * _MAX_SNAPSHOT_BYTES
_CREATED_MAP_SAMPLE_LIMIT = 16
_IJSON_MAX_INTEGER = 2**53 - 1
_SQLITE_MAX_INTEGER = 2**63 - 1
_MAX_IJSON_INTEGER_BYTES = len(str(_IJSON_MAX_INTEGER).encode("ascii"))
_MAX_SQLITE_INTEGER_BYTES = len(str(_SQLITE_MAX_INTEGER).encode("ascii"))
_STATUS_EVENT_TIMESTAMP_PROJECTION = (
    "typeof(execution_id) AS execution_id_type, "
    "length(CAST(execution_id AS BLOB)) AS execution_id_byte_length, "
    "CASE WHEN typeof(execution_id) = 'text' "
    "AND length(CAST(execution_id AS BLOB)) BETWEEN 1 AND 256 "
    "THEN CAST(execution_id AS BLOB) ELSE NULL END AS execution_id_bytes, "
    "typeof(actor_id) AS actor_id_type, "
    "length(CAST(actor_id AS BLOB)) AS actor_id_byte_length, "
    "CASE WHEN typeof(actor_id) = 'text' "
    "AND length(CAST(actor_id AS BLOB)) BETWEEN 1 AND 256 "
    "THEN CAST(actor_id AS BLOB) ELSE NULL END AS actor_id_bytes, "
    "typeof(created_at) AS created_at_type, "
    "length(CAST(created_at AS BLOB)) AS created_at_byte_length, "
    "CASE WHEN typeof(created_at) = 'text' "
    "AND length(CAST(created_at AS BLOB)) BETWEEN 1 AND 20 "
    "THEN CAST(created_at AS BLOB) ELSE NULL END AS created_at_bytes, "
    "typeof(payload_json) AS payload_json_type, "
    "length(CAST(payload_json AS BLOB)) AS payload_json_byte_length, "
    "CASE WHEN typeof(payload_json) = 'text' "
    f"AND length(CAST(payload_json AS BLOB)) BETWEEN 1 AND {_MAX_DECISION_EVENT_PAYLOAD_BYTES} "
    "THEN CAST(payload_json AS BLOB) ELSE NULL END AS payload_json_bytes"
)


def _decode_bounded_status_event(row: sqlite3.Row) -> dict[str, object]:
    event = dict(row)
    for name, maximum_bytes, nullable in (
        ("execution_id", 256, True),
        ("actor_id", 256, False),
        ("created_at", 20, False),
        ("payload_json", _MAX_DECISION_EVENT_PAYLOAD_BYTES, False),
    ):
        raw = event.pop(f"{name}_bytes")
        storage_type = event.pop(f"{name}_type")
        byte_length = event.pop(f"{name}_byte_length")
        if nullable and storage_type == "null":
            event[name] = None
            continue
        invalid: object = False if nullable else None
        try:
            event[name] = (
                raw.decode("utf-8")
                if storage_type == "text"
                and type(byte_length) is int
                and 1 <= byte_length <= maximum_bytes
                and type(raw) is bytes
                else invalid
            )
        except UnicodeDecodeError:
            event[name] = invalid
    return event


def _bounded_integer_storage_column(
    name: str, *, maximum_bytes: int = _MAX_IJSON_INTEGER_BYTES,
) -> str:
    return (
        f"typeof({name}) AS {name}_type, "
        f"CASE WHEN typeof({name}) = 'integer' THEN "
        f"CASE WHEN length(CAST({name} AS BLOB)) <= {maximum_bytes} "
        f"THEN CAST({name} AS BLOB) ELSE NULL END ELSE NULL END AS {name}_bytes"
    )


_PROJECT_FENCE_FIELDS = (
    "project_epoch",
    "knowledge_revision",
    "planning_revision",
    "event_seq",
    "decide_generation",
)
_PROJECT_FENCE_STORAGE_COLUMNS = ", ".join(
    _bounded_integer_storage_column(
        name,
        maximum_bytes=(
            _MAX_SQLITE_INTEGER_BYTES
            if name in {"knowledge_revision", "event_seq"}
            else _MAX_IJSON_INTEGER_BYTES
        ),
    )
    for name in _PROJECT_FENCE_FIELDS
)


def _decode_bounded_project_integer(
    row: sqlite3.Row, name: str, *, maximum: int = _IJSON_MAX_INTEGER,
) -> int:
    if row[f"{name}_type"] != "integer":
        raise ValueError(f"invalid Project integer storage: {name}")
    value = row[f"{name}_bytes"]
    if type(value) is not bytes:
        raise ValueError(f"invalid Project integer storage: {name}")
    try:
        decoded = value.decode("ascii")
        parsed = int(decoded)
    except (UnicodeError, ValueError) as exc:
        raise ValueError(f"invalid Project integer storage: {name}") from exc
    if str(parsed) != decoded or not 0 <= parsed <= maximum:
        raise ValueError(f"invalid Project integer storage: {name}")
    return parsed


@dataclass(frozen=True, slots=True)
class _ProjectFence:
    project_epoch: int
    knowledge_revision: int
    planning_revision: int
    event_seq: int
    decide_generation: int


def _load_project_fence(conn: sqlite3.Connection, project_id: str) -> _ProjectFence:
    """Load the complete Project apply fence without SQLite affinity coercion."""
    row = conn.execute(
        f"SELECT {_PROJECT_FENCE_STORAGE_COLUMNS} FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    if row is None:
        raise ValueError("Project disappeared")
    return _ProjectFence(**{
        name: _decode_bounded_project_integer(
            row,
            name,
            maximum=(
                _SQLITE_MAX_INTEGER
                if name in {"knowledge_revision", "event_seq"}
                else _IJSON_MAX_INTEGER
            ),
        )
        for name in _PROJECT_FENCE_FIELDS
    })


def _validate_live_project_authority_storage(
    conn: sqlite3.Connection, project_id: str
) -> dict[str, str | None]:
    columns = (
        "status", "protocol_mode", "decide_worker", "decide_trigger",
        "decide_started_at", "decide_last_heartbeat_at",
    )
    projection = ", ".join(
        f"typeof({name}) AS {name}_type, "
        f"CASE WHEN {name} IS NULL THEN NULL WHEN length(CAST({name} AS BLOB)) <= 16384 "
        f"THEN CAST({name} AS BLOB) ELSE 0 END AS {name}_bytes"
        for name in columns
    )
    row = conn.execute(f"SELECT {projection} FROM projects WHERE id = ?", (project_id,)).fetchone()
    if row is None:
        raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Project authority storage is missing")
    try:
        values: dict[str, str | None] = {}
        for name in columns:
            storage_type = row[f"{name}_type"]
            raw = row[f"{name}_bytes"]
            if storage_type == "null" and name not in {"status", "protocol_mode"}:
                values[name] = None
            elif storage_type == "text" and type(raw) is bytes:
                values[name] = raw.decode("utf-8")
            else:
                raise ValueError("invalid Project authority storage")
        if values["status"] not in {"active", "stopped", "completed"}:
            raise ValueError("invalid Project status")
        if values["protocol_mode"] not in {"strict_v1", "legacy"}:
            raise ValueError("invalid Project protocol mode")
        display_names = (
            "decide_worker", "decide_trigger", "decide_started_at",
            "decide_last_heartbeat_at",
        )
        display_present = [values[name] is not None for name in display_names]
        if any(display_present) and not all(display_present):
            raise ValueError("partial Project Decision display")
        if all(display_present):
            if not values["decide_worker"] or not values["decide_trigger"]:
                raise ValueError("invalid Project Decision display")
            started = _parse_timestamp(values["decide_started_at"], "apply")
            heartbeat = _parse_timestamp(values["decide_last_heartbeat_at"], "apply")
            if heartbeat < started:
                raise ValueError("Project Decision heartbeat predates its claim")
    except (HTTPException, TypeError, UnicodeError, ValueError) as exc:
        raise _apply_error(
            409, "INVALID_PROJECT_HISTORY", "Project authority storage cannot be decoded safely"
        ) from exc
    return values


def _require_project_fence(
    conn: sqlite3.Connection,
    project_id: str,
    *,
    expected: _ProjectFence,
    message: str,
) -> _ProjectFence:
    try:
        actual = _load_project_fence(conn, project_id)
    except (sqlite3.Error, TypeError, UnicodeError, ValueError) as exc:
        raise _apply_error(
            409,
            "INVALID_PROJECT_HISTORY",
            "Stored Project history cannot be decoded safely",
        ) from exc
    if actual != expected:
        raise _apply_error(409, "INVALID_PROJECT_HISTORY", message)
    return actual


def _validate_live_project_transition(
    fence: _ProjectFence,
    *,
    basis_project_epoch: int,
    basis_generation: int,
    basis_knowledge_revision: int,
    basis_planning_revision: int,
    basis_event_seq: int,
) -> None:
    event_delta = fence.event_seq - basis_event_seq
    knowledge_delta = fence.knowledge_revision - basis_knowledge_revision
    planning_delta = fence.planning_revision - basis_planning_revision
    impossible = (
        fence.project_epoch < basis_project_epoch
        or fence.decide_generation < basis_generation
        or event_delta < 0
        or knowledge_delta < 0
        or planning_delta < 0
        or knowledge_delta > event_delta
        or planning_delta > event_delta
    )
    if impossible:
        raise _apply_error(
            409,
            "INVALID_PROJECT_HISTORY",
            "Stored Project revision history is inconsistent",
        )


def _strict_equal(actual: Any, expected: Any) -> bool:
    """Compare JSON-compatible values without bool/integer coercion."""
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return set(actual) == set(expected) and all(
            _strict_equal(actual[key], value) for key, value in expected.items()
        )
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(
            _strict_equal(left, right) for left, right in zip(actual, expected, strict=True)
        )
    return actual == expected


@dataclass(frozen=True, slots=True)
class DecisionCommandResult:
    project: ProjectMeta
    metadata: dict[str, Any]
    replayed: bool


@dataclass(frozen=True, slots=True)
class StoredDecisionSnapshot:
    content: bytes
    metadata: dict[str, Any]


@dataclass(frozen=True, slots=True)
class PlanCommitResult:
    commit: PlanCommit
    metadata: dict[str, Any]
    replayed: bool


def get_decision_state(
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
) -> DecisionState:
    """Return exact stored authority state after materializing elapsed expiry."""
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        now = utcnow()
        expire_decision_executions(
            conn, project_id, execution_id=execution_id, now=now,
        )
        row = conn.execute(
            "SELECT e.*, p.status AS project_status, p.project_epoch AS current_project_epoch, "
            "p.decide_generation, p.decide_worker FROM executions e "
            "JOIN projects p ON p.id = e.project_id "
            "WHERE e.execution_id = ? AND e.project_id = ? AND e.kind = 'decide' "
            "AND e.owner_actor = ? AND e.project_epoch = ? AND e.generation = ?",
            (execution_id, project_id, actor_id, project_epoch, generation),
        ).fetchone()
        if row is None:
            raise HTTPException(
                409,
                {"code": "UNRESOLVED_DECISION_AUTHORITY", "message": "Decision identity is not owned by this host"},
            )
        current = bool(
            row["project_status"] == "active"
            and row["current_project_epoch"] == project_epoch
            and row["decide_generation"] == generation
            and row["decide_worker"] == row["worker"]
            and row["status"] in {"claimed", "running"}
            and row["revoked_at"] is None
            and row["lease_expires_at"] is not None
            and row["lease_expires_at"] > now
        )
        cleanup_resolution = (
            "trusted_supervisor" if row["cleanup_confirmed"] == 1
            else cleanup_attestation_resolution(conn, project_id, execution_id) or "unresolved"
        )
        return DecisionState(
            project_id=project_id,
            execution_id=execution_id,
            owner_actor=actor_id,
            project_epoch=project_epoch,
            generation=generation,
            status=row["status"],
            reason=row["reason"],
            lease_expires_at=row["lease_expires_at"],
            current=current,
            project_status=row["project_status"],
            cleanup_resolution=cleanup_resolution,
        )


def _apply_error(status_code: int, code: str, message: str) -> HTTPException:
    return HTTPException(status_code, {"code": code, "message": message[:512]})


def _now_and_expiry(timeout_seconds: int) -> tuple[str, str]:
    now = datetime.now(timezone.utc)
    return (
        now.strftime(_TIMESTAMP_FORMAT),
        (now + timedelta(seconds=timeout_seconds)).strftime(_TIMESTAMP_FORMAT),
    )


def _idempotency_conflict(exc: IdempotencyConflict) -> HTTPException:
    return HTTPException(
        409,
        {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
    )


def _record_decision_event(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    event_type: str,
    execution_id: str,
    actor_id: str,
    created_at: str,
    payload: dict[str, Any],
) -> int:
    updated = conn.execute(
        "UPDATE projects SET event_seq = event_seq + 1 "
        "WHERE id = ? AND typeof(event_seq) = 'integer' "
        "AND event_seq >= 0 AND event_seq < ?",
        (project_id, _SQLITE_MAX_INTEGER),
    )
    if updated.rowcount != 1:
        exists = conn.execute(
            "SELECT 1 FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        if exists is None:
            raise HTTPException(404, "Project not found")
        raise HTTPException(409, "Project event sequence storage is exhausted")
    stored_event_seq = conn.execute(
        f"SELECT {_bounded_integer_storage_column('event_seq', maximum_bytes=_MAX_SQLITE_INTEGER_BYTES)} "
        "FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    if stored_event_seq is None:
        raise HTTPException(404, "Project not found")
    try:
        event_seq = _decode_bounded_project_integer(
            stored_event_seq, "event_seq", maximum=_SQLITE_MAX_INTEGER,
        )
    except ValueError as exc:
        raise HTTPException(409, "Project event sequence storage is invalid") from exc
    payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    try:
        canonical_payload = canonical_json_bytes(payload)
    except rfc8785.CanonicalizationError as exc:
        raise RuntimeError("Decision event payload is not canonicalizable") from exc
    if max(len(payload_json.encode("utf-8")), len(canonical_payload)) > _MAX_DECISION_EVENT_PAYLOAD_BYTES:
        raise RuntimeError("Decision event payload exceeds 16 KiB")
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            project_id,
            event_seq,
            event_type,
            execution_id,
            actor_id,
            created_at,
            payload_json,
        ),
    )
    inserted = conn.execute(
        "SELECT type, execution_id, actor_id, created_at, payload_json FROM events "
        "WHERE project_id = ? AND event_seq = ?", (project_id, event_seq),
    ).fetchone()
    if inserted is None or tuple(inserted) != (event_type, execution_id, actor_id, created_at, payload_json):
        raise RuntimeError("Decision event insert was not uniquely persisted")
    return event_seq


def build_decision_snapshot(
    conn: sqlite3.Connection,
    project_row: sqlite3.Row,
    *,
    evidence_commitment_prefix: _EvidenceCommitmentPrefix | None = None,
    finding_insertion_ties: bool = False,
) -> tuple[bytes, str, ProjectDetail]:
    detail = build_project_detail(
        conn,
        project_row["id"],
        project_row=project_row,
        evidence_commitment_prefix=evidence_commitment_prefix,
        finding_insertion_ties=finding_insertion_ties,
    )
    content, snapshot_sha256 = _serialize_decision_snapshot(detail)
    return content, snapshot_sha256, detail


def freeze_shadow_decision_snapshot(
    conn: sqlite3.Connection, *, authority: ReviewClaimAuthority, resources: ReviewResourcePin,
) -> tuple[bytes, str]:
    """Freeze an explicit offline claim inside its caller-owned claim transaction; grant nothing."""
    if not conn.in_transaction:
        raise ValueError("shadow review freeze requires the caller's claim transaction")
    basis = authority.basis
    row = conn.execute("SELECT * FROM projects WHERE id = ?", (basis.project_id,)).fetchone()
    if row is None or (row["knowledge_revision"], row["planning_revision"], row["event_seq"]) != (
        basis.knowledge_revision, basis.planning_revision, basis.basis_seq,
    ):
        raise ValueError("shadow review authority does not match the claim revision fence")
    detail = build_project_detail(conn, basis.project_id, project_row=row)
    review = project_frozen_decision_review(detail, authority, resources)
    return _serialize_decision_snapshot(ShadowDecisionSnapshot(**dict(detail), decision_review=review))


def _serialize_decision_snapshot(detail: ProjectDetail) -> tuple[bytes, str]:
    try:
        content = canonical_json_bytes(detail.model_dump(mode="json", by_alias=True))
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Project snapshot cannot be canonicalized") from exc
    snapshot_sha256 = hashlib.sha256(content).hexdigest()
    if len(content) > _MAX_SNAPSHOT_BYTES:
        raise ProjectionCapacityError("Project snapshot exceeds 8 MiB", CapacityMeasurement(
            policy=SNAPSHOT_CAPACITY_POLICY, component="snapshot_bytes", observed_value=len(content),
            unit="utf8_bytes", limit=_MAX_SNAPSHOT_BYTES, is_lower_bound=False, item_count=None,
        ), snapshot_sha256=snapshot_sha256)
    return content, snapshot_sha256


def _metadata_from_execution(row: sqlite3.Row, *, lease_expires_at: str | None = None) -> dict[str, Any]:
    return {
        "execution_id": row["execution_id"],
        "project_epoch": row["project_epoch"],
        "generation": row["generation"],
        "lease_expires_at": lease_expires_at or row["lease_expires_at"],
        "knowledge_revision": row["input_knowledge_revision"],
        "planning_revision": row["input_planning_revision"],
        "event_seq": row["input_event_seq"],
        "snapshot_sha256": row["input_snapshot_sha256"],
    }


def require_owned_decision(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
        "AND kind = 'decide' AND owner_actor = ? AND project_epoch = ? AND generation = ?",
        (execution_id, project_id, owner_actor, project_epoch, generation),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Decision identity is not owned by this host")
    return row


def require_active_decision(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
    worker: str,
    now: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT e.execution_id, e.project_epoch, e.generation, e.lease_expires_at, "
        "e.input_knowledge_revision, e.input_planning_revision, e.input_event_seq, "
        "e.input_snapshot_sha256 "
        "FROM executions e JOIN projects p ON p.id = e.project_id "
        "WHERE e.execution_id = ? AND e.project_id = ? AND e.kind = 'decide' "
        "AND e.owner_actor = ? AND e.worker = ? "
        "AND e.project_epoch = ? AND p.project_epoch = ? "
        "AND e.generation = ? AND p.decide_generation = ? "
        "AND p.decide_worker = e.worker "
        "AND e.status IN ('claimed', 'running') AND e.revoked_at IS NULL "
        "AND e.lease_expires_at IS NOT NULL AND e.lease_expires_at > ? "
        "AND p.protocol_mode = 'strict_v1' AND p.status = 'active'",
        (
            execution_id,
            project_id,
            owner_actor,
            worker,
            project_epoch,
            project_epoch,
            generation,
            generation,
            now,
        ),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Decision identity is not current")
    return row


def expire_decision_executions(
    conn: sqlite3.Connection,
    project_id: str | None = None,
    *,
    execution_id: str | None = None,
    now: str | None = None,
) -> int:
    now = now or datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    query = (
        "SELECT execution_id, project_id, worker, generation FROM executions "
        "WHERE kind = 'decide' AND status IN ('claimed', 'running') "
        "AND revoked_at IS NULL AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?"
    )
    params: tuple[Any, ...] = (now,)
    if project_id is not None:
        query += " AND project_id = ?"
        params += (project_id,)
    if execution_id is not None:
        query += " AND execution_id = ?"
        params += (execution_id,)
    expired_count = 0
    for execution in conn.execute(query + " ORDER BY rowid", params).fetchall():
        expired = conn.execute(
            "UPDATE executions SET status = 'expired', finished_at = ?, revoked_at = ?, "
            "reason = 'lease_expired' WHERE execution_id = ? AND project_id = ? "
            "AND kind = 'decide' AND status IN ('claimed', 'running') "
            "AND revoked_at IS NULL AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?",
            (now, now, execution["execution_id"], execution["project_id"], now),
        )
        if expired.rowcount != 1:
            continue
        conn.execute(
            "UPDATE projects SET decide_worker = NULL, decide_trigger = NULL, "
            "decide_started_at = NULL, decide_last_heartbeat_at = NULL "
            "WHERE id = ? AND decide_generation = ? AND decide_worker = ?",
            (execution["project_id"], execution["generation"], execution["worker"]),
        )
        _record_decision_event(
            conn,
            project_id=execution["project_id"],
            event_type="decision.expired",
            execution_id=execution["execution_id"],
            actor_id="system:lease-expiry",
            created_at=now,
            payload={"reason": "lease_expired"},
        )
        expired_count += 1
    return expired_count


def _invalid_receipt(command: str) -> HTTPException:
    return HTTPException(409, f"Decision {command} receipt is invalid")


def _parse_timestamp(value: Any, command: str) -> datetime:
    if not isinstance(value, str):
        raise _invalid_receipt(command)
    try:
        parsed = datetime.strptime(value, _TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise _invalid_receipt(command) from exc
    if parsed.strftime(_TIMESTAMP_FORMAT) != value:
        raise _invalid_receipt(command)
    return parsed


def _claim_event(
    conn: sqlite3.Connection, row: sqlite3.Row | dict[str, Any], command: str
) -> tuple[dict[str, Any], dict[str, Any]]:
    columns = (
        ("project_id", 256), ("event_seq", 16), ("type", 64),
        ("execution_id", 256), ("actor_id", 256), ("created_at", 20),
        ("payload_json", _MAX_DECISION_EVENT_PAYLOAD_BYTES),
    )
    events = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*columns)} FROM events "
        "WHERE project_id = ? AND execution_id = ? AND type = 'decision.claimed' "
        "ORDER BY event_seq LIMIT 2",
        (row["project_id"], row["execution_id"]),
    ).fetchall()
    if len(events) != 1:
        raise _invalid_receipt(command)
    stored = events[0]
    try:
        event = {
            name: _apply_replay_text(stored, name)
            for name in (
                "project_id", "type", "execution_id", "actor_id", "created_at",
                "payload_json",
            )
        }
        event["event_seq"] = _apply_replay_integer(stored, "event_seq")
        payload = strict_json_loads(event["payload_json"])
    except (RecursionError, TypeError, UnicodeError, ValueError, json.JSONDecodeError) as exc:
        raise _invalid_receipt(command) from exc
    expected_payload = {
        "request_hash": payload.get("request_hash") if type(payload) is dict else None,
        "submission_key_sha256": (
            payload.get("submission_key_sha256") if type(payload) is dict else None
        ),
        "lease_expires_at": payload.get("lease_expires_at") if type(payload) is dict else None,
        "worker": row["worker"],
        "trigger": payload.get("trigger") if type(payload) is dict else None,
        "input_knowledge_revision": row["input_knowledge_revision"],
        "input_planning_revision": row["input_planning_revision"],
        "input_event_seq": row["input_event_seq"],
        "snapshot_sha256": row["input_snapshot_sha256"],
    }
    if type(payload) is not dict or not _strict_equal(payload, expected_payload):
        raise _invalid_receipt(command)
    if not _strict_equal(
        {key: event[key] for key in ("project_id", "event_seq", "type", "execution_id", "actor_id")},
        {
            "project_id": row["project_id"],
            "event_seq": row["input_event_seq"],
            "type": "decision.claimed",
            "execution_id": row["execution_id"],
            "actor_id": row["owner_actor"],
        },
    ):
        raise _invalid_receipt(command)
    trigger = payload["trigger"]
    request_hash = payload["request_hash"]
    key_digest = payload["submission_key_sha256"]
    if (
        type(trigger) is not str
        or not trigger.strip()
        or type(request_hash) is not str
        or len(request_hash) != 64
        or any(char not in "0123456789abcdef" for char in request_hash)
        or type(key_digest) is not str
        or len(key_digest) != 64
        or any(char not in "0123456789abcdef" for char in key_digest)
        or type(payload["lease_expires_at"]) is not str
    ):
        raise _invalid_receipt(command)
    created = _parse_timestamp(event["created_at"], command)
    issued_lease = _parse_timestamp(payload["lease_expires_at"], command)
    if issued_lease <= created:
        raise _invalid_receipt(command)
    return event, payload


def _validate_fresh_claim_commitment(
    conn: sqlite3.Connection,
    row: sqlite3.Row | dict[str, Any],
    event: dict[str, Any],
    payload: dict[str, Any],
) -> None:
    """Cross-check every typed field in the claim event and durable receipt."""
    text_bounds = (
        ("scope_key", 512), ("project_id", 256), ("actor_id", 256),
        ("submission_key", 512), ("request_hash", 64), ("method", 16),
        ("path", 4096), ("execution_id", 256), ("created_at", 20),
        ("response_body_json", 9_502_720), ("response_meta_json", 9_502_720),
        ("status_code", 3),
    )
    receipts = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*text_bounds)} FROM receipts "
        "WHERE execution_id = ? AND path = ? ORDER BY rowid LIMIT 2",
        (
            row["execution_id"],
            f"/projects/{row['project_id']}/decisions/claim",
        ),
    ).fetchall()
    if len(receipts) != 1:
        raise ValueError("claim receipt is missing or ambiguous")
    stored = receipts[0]
    receipt = {
        name: _apply_replay_text(stored, name)
        for name in (
            "scope_key", "project_id", "actor_id", "submission_key", "request_hash",
            "method", "path", "execution_id", "created_at", "response_body_json",
            "response_meta_json",
        )
    }
    receipt["status_code"] = _apply_replay_integer(stored, "status_code")
    body = strict_json_loads(receipt.pop("response_body_json"))
    meta = strict_json_loads(receipt.pop("response_meta_json"))
    expected_envelope = {
        "scope_key": f"project:{row['project_id']}",
        "project_id": row["project_id"],
        "actor_id": row["owner_actor"],
        "submission_key": receipt["submission_key"],
        "request_hash": payload["request_hash"],
        "method": "POST",
        "path": f"/projects/{row['project_id']}/decisions/claim",
        "execution_id": row["execution_id"],
        "created_at": event["created_at"],
        "status_code": 200,
    }
    expected_meta = {
        "execution_id": row["execution_id"],
        "project_epoch": row["project_epoch"],
        "generation": row["generation"],
        "lease_expires_at": payload["lease_expires_at"],
        "knowledge_revision": row["input_knowledge_revision"],
        "planning_revision": row["input_planning_revision"],
        "event_seq": row["input_event_seq"],
        "snapshot_sha256": row["input_snapshot_sha256"],
    }
    if (
        not _strict_equal(receipt, expected_envelope)
        or hashlib.sha256(receipt["submission_key"].encode("utf-8")).hexdigest()
        != payload["submission_key_sha256"]
        or not _strict_equal(meta, expected_meta)
    ):
        raise ValueError("claim receipt envelope differs from the claim event")
    _parse_timestamp(receipt["created_at"], "apply")
    try:
        project = ProjectMeta.model_validate(body, strict=True)
        exact_body = project.model_dump(mode="json")
    except ValidationError as exc:
        raise ValueError("claim receipt body is invalid") from exc
    expected_decide = {
        "worker": row["worker"],
        "trigger": payload["trigger"],
        "started_at": event["created_at"],
        "last_heartbeat_at": event["created_at"],
    }
    snapshot_rows = conn.execute(
        "SELECT CASE WHEN typeof(input_snapshot_json) = 'text' "
        "AND length(CAST(input_snapshot_json AS BLOB)) <= ? "
        "THEN CAST(input_snapshot_json AS BLOB) ELSE NULL END AS snapshot "
        "FROM executions WHERE execution_id = ? LIMIT 2",
        (9 * 1024 * 1024, row["execution_id"]),
    ).fetchall()
    if len(snapshot_rows) != 1 or type(snapshot_rows[0]["snapshot"]) is not bytes:
        raise ValueError("claim snapshot commitment is unavailable")
    snapshot_bytes, _stored_tip = decode_execution_heartbeat_storage(
        snapshot_rows[0]["snapshot"].decode("utf-8"), allow_legacy_snapshot=True,
        decision_heartbeat_tip_json=row["decision_heartbeat_tip_json"],
    )
    if snapshot_bytes is None or len(snapshot_bytes) > _MAX_SNAPSHOT_BYTES:
        raise ValueError("claim snapshot commitment is unavailable")
    if hashlib.sha256(snapshot_bytes).hexdigest() != row["input_snapshot_sha256"]:
        raise ValueError("claim snapshot commitment differs from execution")
    try:
        snapshot = ProjectDetail.model_validate_json(snapshot_bytes, strict=True)
    except (RecursionError, ValidationError) as exc:
        raise ValueError("claim snapshot commitment is invalid") from exc
    expected_body = snapshot.project.model_dump(mode="json")
    expected_body["decide"] = expected_decide
    if (
        not _strict_equal(body, exact_body)
        or not _strict_equal(body, expected_body)
        or project.id != row["project_id"]
        or project.project_epoch != row["project_epoch"]
        or project.status != "active"
        or project.decide is None
        or not _strict_equal(project.decide.model_dump(mode="json"), expected_decide)
    ):
        raise ValueError("claim receipt body differs from the committed claim")


def _authority_digest(value: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def _status_retry_authority_digest(members: list[dict[str, Any]]) -> str:
    return _authority_digest({"version": 1, "members": members})


def _decision_claim_chain_root(
    conn: sqlite3.Connection, row: sqlite3.Row | dict[str, Any]
) -> str:
    columns = (
        ("scope_key", 512), ("project_id", 256), ("actor_id", 256),
        ("submission_key", 512), ("request_hash", 64), ("method", 16),
        ("path", 4096), ("execution_id", 256), ("created_at", 20),
        ("response_body_json", _MAX_AUTHORITY_RECEIPT_JSON_BYTES),
        ("response_meta_json", _MAX_AUTHORITY_RECEIPT_JSON_BYTES),
        ("status_code", 3),
    )
    stored = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*columns)} FROM receipts "
        "WHERE execution_id = ? AND path = ? ORDER BY rowid LIMIT 2",
        (row["execution_id"], f"/projects/{row['project_id']}/decisions/claim"),
    ).fetchall()
    if len(stored) != 1:
        raise ValueError("Decision claim receipt is missing or ambiguous")
    receipt = {
        name: _apply_replay_text(stored[0], name)
        for name in (
            "scope_key", "project_id", "actor_id", "submission_key", "request_hash",
            "method", "path", "execution_id", "created_at", "response_body_json",
            "response_meta_json",
        )
    }
    receipt["status_code"] = _apply_replay_integer(stored[0], "status_code")
    body = strict_json_loads(receipt.pop("response_body_json"))
    meta = strict_json_loads(receipt.pop("response_meta_json"))
    receipt_digest = receipt_authority_digest(
        **receipt, response_body=body, response_meta=meta,
    )
    claim_event = {
        "type": "decision.claimed", "project_id": row["project_id"],
        "execution_id": row["execution_id"], "actor_id": row["owner_actor"],
        "created_at": row["_claim_created_at"],
        "lease_expires_at": row["_issued_lease_expires_at"],
        "worker": row["worker"], "trigger": row["_claim_trigger"],
        "knowledge_revision": row["input_knowledge_revision"],
        "planning_revision": row["input_planning_revision"],
        "event_seq": row["input_event_seq"],
        "snapshot_sha256": row["input_snapshot_sha256"],
    }
    return _authority_digest({
        "claim_event_sha256": _authority_digest(claim_event),
        "claim_receipt_sha256": receipt_digest, "version": 1,
    })


def _validate_current_decision_lease(
    conn: sqlite3.Connection,
    row: sqlite3.Row | dict[str, Any],
    display: dict[str, str | None],
) -> list[dict[str, Any]]:
    """Verify one linear receipt chain from the exact claim to the stored tip."""
    claim_at = row["_claim_created_at"]
    previous_lease = row["_issued_lease_expires_at"]
    previous_heartbeat_at = claim_at
    previous_chain_digest = _decision_claim_chain_root(conn, row)
    path = f"/projects/{row['project_id']}/decisions/{row['execution_id']}/heartbeat"
    columns = (
        ("scope_key", 512), ("project_id", 256), ("actor_id", 256),
        ("submission_key", 512), ("request_hash", 64), ("method", 16),
        ("path", 4096), ("execution_id", 256), ("created_at", 20),
        ("response_body_json", _MAX_AUTHORITY_RECEIPT_JSON_BYTES),
        ("response_meta_json", _MAX_AUTHORITY_RECEIPT_JSON_BYTES),
        ("status_code", 3),
    )
    stored_receipts = conn.execute(
        f"SELECT rowid AS receipt_rowid, {_apply_replay_storage_columns(*columns)} "
        "FROM receipts WHERE execution_id = ? AND path = ? ORDER BY created_at, rowid",
        (row["execution_id"], path),
    ).fetchall()
    snapshot_bytes, stored_tip = decode_execution_heartbeat_storage(
        row["input_snapshot_json"], allow_legacy_snapshot=True,
        decision_heartbeat_tip_json=row["decision_heartbeat_tip_json"],
    )
    if snapshot_bytes is None or hashlib.sha256(snapshot_bytes).hexdigest() != row["input_snapshot_sha256"]:
        raise ValueError("Decision snapshot changed while validating heartbeat authority")
    validated: list[dict[str, Any]] = []
    for stored in stored_receipts:
        receipt = {
            name: _apply_replay_text(stored, name)
            for name in (
                "scope_key", "project_id", "actor_id", "submission_key",
                "request_hash", "method", "path", "execution_id", "created_at",
                "response_body_json", "response_meta_json",
            )
        }
        receipt["status_code"] = _apply_replay_integer(stored, "status_code")
        body = strict_json_loads(receipt.pop("response_body_json"))
        meta = strict_json_loads(receipt.pop("response_meta_json"))
        heartbeat_at = receipt["created_at"]
        expected_request_hash = _decision_command_hash(
            method="POST", path=path, body=HeartbeatRequest(worker=row["worker"]),
            execution_id=row["execution_id"], project_epoch=row["project_epoch"],
            generation=row["generation"],
        )
        expected_envelope = {
            "scope_key": f"project:{row['project_id']}",
            "project_id": row["project_id"], "actor_id": row["owner_actor"],
            "submission_key": receipt["submission_key"],
            "request_hash": expected_request_hash, "method": "POST", "path": path,
            "execution_id": row["execution_id"], "created_at": heartbeat_at,
            "status_code": 200,
        }
        immutable = _metadata_from_execution(row, lease_expires_at=meta.get("lease_expires_at"))
        expected_meta = {**immutable, "previous_lease_expires_at": previous_lease}
        project = ProjectMeta.model_validate(body, strict=True)
        expected_decide = {
            "worker": row["worker"], "trigger": row["_claim_trigger"],
            "started_at": claim_at, "last_heartbeat_at": heartbeat_at,
        }
        committed_at = _parse_timestamp(heartbeat_at, "apply")
        prior_expiry = _parse_timestamp(previous_lease, "apply")
        issued_expiry = _parse_timestamp(meta.get("lease_expires_at"), "apply")
        receipt_digest = receipt_authority_digest(
            **receipt, response_body=body, response_meta=meta,
        )
        member = {
            "version": 1, "receipt_sha256": receipt_digest,
            "submission_key": receipt["submission_key"],
            "request_hash": receipt["request_hash"], "path": receipt["path"],
            "created_at": heartbeat_at, "previous_lease_expires_at": previous_lease,
            "lease_expires_at": meta.get("lease_expires_at"),
            "response_sha256": hashlib.sha256(canonical_json_bytes(body)).hexdigest(),
            "prior_chain_sha256": previous_chain_digest,
        }
        chain_digest = heartbeat_member_digest(member)
        finished_at = row.get("finished_at") if isinstance(row, dict) else row["finished_at"]
        if (
            not _strict_equal(receipt, expected_envelope)
            or not _strict_equal(meta, expected_meta)
            or not _strict_equal(body, project.model_dump(mode="json"))
            or project.id != row["project_id"] or project.project_epoch != row["project_epoch"]
            or project.status != "active" or project.decide is None
            or not _strict_equal(project.decide.model_dump(mode="json"), expected_decide)
            or committed_at < _parse_timestamp(previous_heartbeat_at, "apply")
            or prior_expiry <= committed_at or issued_expiry <= committed_at
            or (finished_at is not None and committed_at > _parse_timestamp(finished_at, "apply"))
        ):
            raise ValueError("Decision heartbeat commitment breaks the lease chain")
        validated.append({
            **receipt, "response_body": body, "response_meta": meta,
            "chain_sha256": chain_digest,
        })
        previous_lease = meta["lease_expires_at"]
        previous_heartbeat_at = heartbeat_at
        previous_chain_digest = chain_digest
    if row["lease_expires_at"] != previous_lease:
        raise ValueError("Decision lease changed without a heartbeat commitment")
    if stored_receipts:
        if stored_tip != HeartbeatChainTip(
            chain_sha256=previous_chain_digest, created_at=previous_heartbeat_at,
            lease_expires_at=previous_lease,
        ):
            raise ValueError("Decision execution does not hold the verified heartbeat tip")
    elif stored_tip is not None:
        raise ValueError("Decision execution holds an unlinked heartbeat tip")
    row["_committed_heartbeat_at"] = previous_heartbeat_at
    row["_latest_chain_digest"] = previous_chain_digest
    return validated

def _validate_decision_replay(
    conn: sqlite3.Connection,
    *,
    receipt: StoredReceipt,
    command: str,
    project_id: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
    worker: str,
    execution_id: str | None = None,
    claim_trigger: str | None = None,
) -> tuple[ProjectMeta, dict[str, Any]]:
    expected_execution_id = execution_id or receipt.execution_id
    if (
        receipt.scope_key != f"project:{project_id}"
        or receipt.project_id != project_id
        or receipt.actor_id != actor_id
        or receipt.submission_key != submission_key
        or receipt.request_hash != request_hash
        or receipt.method != "POST"
        or receipt.path != path
        or receipt.status_code != 200
        or receipt.execution_id != expected_execution_id
        or expected_execution_id is None
        or not isinstance(receipt.response_meta, dict)
    ):
        raise _invalid_receipt(command)
    row = conn.execute(
        "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
        "AND kind = 'decide' AND owner_actor = ?",
        (expected_execution_id, project_id, actor_id),
    ).fetchone()
    if row is None or row["worker"] != worker:
        raise _invalid_receipt(command)

    event, claim_payload = _claim_event(conn, row, command)
    try:
        _validate_fresh_claim_commitment(conn, row, event, claim_payload)
    except (KeyError, RecursionError, sqlite3.Error, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise _invalid_receipt(command) from exc
    row = dict(row)
    row["_claim_created_at"] = event["created_at"]
    row["_issued_lease_expires_at"] = claim_payload["lease_expires_at"]
    row["_claim_trigger"] = claim_payload["trigger"]
    metadata = receipt.response_meta
    try:
        immutable = _metadata_from_execution(row)
    except (TypeError, ValueError) as exc:
        raise _invalid_receipt(command) from exc
    expected_metadata_keys = {
        "execution_id", "project_epoch", "generation", "lease_expires_at",
        "knowledge_revision", "planning_revision", "event_seq", "snapshot_sha256",
    }
    if command == "heartbeat":
        expected_metadata_keys.add("previous_lease_expires_at")
    if set(metadata) != expected_metadata_keys or any(
        not _strict_equal(metadata[key], immutable[key])
        for key in expected_metadata_keys - {"lease_expires_at", "previous_lease_expires_at"}
    ):
        raise _invalid_receipt(command)
    created_at = _parse_timestamp(receipt.created_at, command)
    lease_expires_at = _parse_timestamp(metadata["lease_expires_at"], command)
    if lease_expires_at <= created_at:
        raise _invalid_receipt(command)
    if command in {"heartbeat", "release"}:
        try:
            chain = _validate_current_decision_lease(conn, row, {})
        except (
            KeyError, RecursionError, sqlite3.Error, TypeError, UnicodeError,
            ValueError, ValidationError,
        ) as exc:
            raise _invalid_receipt(command) from exc
        if command == "heartbeat":
            matching = [
                item for item in chain
                if item["actor_id"] == actor_id
                and item["submission_key"] == submission_key
                and item["request_hash"] == request_hash
            ]
            if (
                len(matching) != 1
                or not _strict_equal(matching[0]["response_meta"], metadata)
                or not _strict_equal(matching[0]["response_body"], receipt.response_body)
                or matching[0]["created_at"] != receipt.created_at
            ):
                raise _invalid_receipt(command)

    try:
        project = ProjectMeta.model_validate(receipt.response_body, strict=True)
        if not _strict_equal(receipt.response_body, project.model_dump(mode="json")):
            raise ValueError("Decision receipt body is not exact")
    except (TypeError, ValueError, ValidationError) as exc:
        raise _invalid_receipt(command) from exc
    if (
        project.id != project_id
        or project.project_epoch != int(row["project_epoch"])
        or project.status != "active"
    ):
        raise _invalid_receipt(command)

    if command == "release":
        stored_lease = _parse_timestamp(row["lease_expires_at"], command)
        if (
            project.decide is not None
            or row["status"] != "cancelled"
            or row["reason"] != "dispatcher_release"
            or lease_expires_at != stored_lease
        ):
            raise _invalid_receipt(command)
        release_columns = (
            ("project_id", 256), ("event_seq", 16), ("type", 64),
            ("execution_id", 256), ("actor_id", 256), ("created_at", 20),
            ("payload_json", _MAX_DECISION_EVENT_PAYLOAD_BYTES),
        )
        released = conn.execute(
            f"SELECT {_apply_replay_storage_columns(*release_columns)} FROM events "
            "WHERE project_id = ? AND execution_id = ? "
            "AND type = 'decision.released' ORDER BY event_seq LIMIT 2",
            (project_id, expected_execution_id),
        ).fetchall()
        try:
            if len(released) != 1:
                raise ValueError("release event is missing or ambiguous")
            released_event = {
                name: _apply_replay_text(released[0], name)
                for name in (
                    "project_id", "type", "execution_id", "actor_id",
                    "created_at", "payload_json",
                )
            }
            released_event["event_seq"] = _apply_replay_sqlite_integer(released[0], "event_seq")
            release_payload = strict_json_loads(released_event.pop("payload_json"))
            project_tip = conn.execute(
                "SELECT typeof(event_seq) AS storage_type, event_seq FROM projects "
                "WHERE id = ? LIMIT 2", (project_id,),
            ).fetchall()
            if (
                len(project_tip) != 1 or project_tip[0]["storage_type"] != "integer"
                or type(project_tip[0]["event_seq"]) is not int
                or released_event != {
                    "project_id": project_id,
                    "event_seq": released_event["event_seq"],
                    "type": "decision.released",
                    "execution_id": expected_execution_id,
                    "actor_id": actor_id,
                    "created_at": receipt.created_at,
                }
                or released_event["event_seq"] > project_tip[0]["event_seq"]
                or released_event["event_seq"] <= row["input_event_seq"]
                or _parse_timestamp(released_event["created_at"], command)
                    < _parse_timestamp(row["_committed_heartbeat_at"], command)
                or not _strict_equal(release_payload, {"reason": "dispatcher_release"})
            ):
                raise ValueError("release event differs from receipt")
        except (RecursionError, TypeError, UnicodeError, ValueError, json.JSONDecodeError) as exc:
            raise _invalid_receipt(command) from exc
    else:
        expected_decide = {
            "worker": row["worker"],
            "trigger": claim_payload["trigger"],
            "started_at": event["created_at"],
            "last_heartbeat_at": event["created_at"] if command == "claim" else receipt.created_at,
        }
        if project.decide is None or project.decide.model_dump(mode="json") != expected_decide:
            raise _invalid_receipt(command)

    if command == "claim":
        expected_claim = {
            "request_hash": request_hash,
            "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
            "lease_expires_at": metadata["lease_expires_at"],
            "trigger": claim_trigger,
        }
        if any(claim_payload.get(key) != value for key, value in expected_claim.items()):
            raise _invalid_receipt(command)
        if event["created_at"] != receipt.created_at:
            raise _invalid_receipt(command)

    validated_metadata = dict(immutable)
    validated_metadata["lease_expires_at"] = metadata["lease_expires_at"]
    if command == "heartbeat":
        validated_metadata["previous_lease_expires_at"] = metadata["previous_lease_expires_at"]
    return project, validated_metadata


def claim_decision(
    *,
    project_id: str,
    body: DecideClaimRequest,
    actor_id: str,
    submission_key: str,
) -> DecisionCommandResult:
    path = f"/projects/{project_id}/decisions/claim"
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

    with review_write_transaction(project_id) as (conn, review):
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
        except IdempotencyConflict as exc:
            raise _idempotency_conflict(exc) from exc
        except (
            json.JSONDecodeError, RecursionError, sqlite3.Error, TypeError,
            UnicodeError, ValueError,
        ) as exc:
            raise _invalid_receipt("claim") from exc
        if receipt is not None:
            project, metadata = _validate_decision_replay(
                conn,
                receipt=receipt,
                command="claim",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
                worker=body.worker,
                claim_trigger=body.trigger,
            )
            return DecisionCommandResult(project=project, metadata=metadata, replayed=True)

        expire_decision_executions(conn, project_id)
        expire_decide_leases(conn, project_id)
        project = check_project_active(conn, project_id)
        review.prepare_fresh_work(claim_kind="decide")
        expected_project_storage = dict(project)
        if project["decide_worker"] is not None:
            raise HTTPException(409, "Project already has an active compatibility Decide claim")
        active = conn.execute(
            "SELECT 1 FROM executions WHERE project_id = ? AND kind = 'decide' "
            "AND status IN ('claimed', 'running')",
            (project_id,),
        ).fetchone()
        if active is not None:
            raise HTTPException(409, "Project already has an active automated Decision")
        if conn.execute(
            "SELECT 1 FROM executions WHERE project_id = ? AND kind = 'execute' "
            "AND status IN ('claimed', 'running') LIMIT 1",
            (project_id,),
        ).fetchone() is not None:
            raise _apply_error(409, "EXECUTIONS_ACTIVE", "Project still has active Execute executions")

        try:
            claim_fence = _load_project_fence(conn, project_id)
        except (sqlite3.Error, TypeError, UnicodeError, ValueError) as exc:
            raise HTTPException(409, "Project Decision counters are invalid") from exc
        if (
            claim_fence.project_epoch > _IJSON_MAX_INTEGER
            or claim_fence.knowledge_revision > _IJSON_MAX_INTEGER
            or claim_fence.planning_revision > _IJSON_MAX_INTEGER
            or claim_fence.decide_generation >= _IJSON_MAX_INTEGER
            or claim_fence.event_seq >= _IJSON_MAX_INTEGER
        ):
            raise HTTPException(
                409,
                {"code": "PROJECT_REVISION_LIMIT", "message": "Decision claim fence cannot be serialized or advanced safely"},
            )
        stored_generation = claim_fence.decide_generation
        stored_event_seq = claim_fence.event_seq
        try:
            # Carry Campaign's same-timestamp representative tie-break in the frozen list order.
            snapshot, snapshot_sha256, _detail = build_decision_snapshot(conn, project, finding_insertion_ties=True)
        except ProjectionCapacityError as exc:
            if review.governed:
                review.refuse_capacity(CapacityBasis(
                    **exc.measurement.model_dump(), source="freeze", project_created_at=project["created_at"],
                    snapshot_sha256=exc.snapshot_sha256,
                ))
            raise
        execution_id = str(uuid.uuid4())
        generation = stored_generation + 1
        input_event_seq = stored_event_seq + 1
        now, lease_expires_at = _now_and_expiry(get_decide_timeout(conn))
        conn.execute(
            "UPDATE projects SET decide_generation = ?, decide_worker = ?, decide_trigger = ?, "
            "decide_started_at = ?, decide_last_heartbeat_at = ? WHERE id = ?",
            (generation, body.worker, body.trigger, now, now, project_id),
        )
        conn.execute(
            "INSERT INTO executions "
            "(execution_id, project_id, kind, step_id, worker, owner_actor, project_epoch, "
            "generation, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, lease_expires_at, "
            "started_at, cleanup_confirmed) "
            "VALUES (?, ?, 'decide', NULL, ?, ?, ?, ?, 'claimed', ?, ?, ?, ?, ?, ?, NULL, 0)",
            (
                execution_id,
                project_id,
                body.worker,
                actor_id,
                claim_fence.project_epoch,
                generation,
                claim_fence.knowledge_revision,
                claim_fence.planning_revision,
                input_event_seq,
                snapshot.decode("utf-8"),
                snapshot_sha256,
                lease_expires_at,
            ),
        )
        expected_project_storage.update({
            "decide_generation": generation,
            "decide_worker": body.worker,
            "decide_trigger": body.trigger,
            "decide_started_at": now,
            "decide_last_heartbeat_at": now,
            "event_seq": input_event_seq,
        })
        expected_execution_storage = {
            "execution_id": execution_id, "project_id": project_id, "kind": "decide",
            "step_id": None, "worker": body.worker, "owner_actor": actor_id,
            "project_epoch": claim_fence.project_epoch, "generation": generation,
            "status": "claimed", "input_knowledge_revision": claim_fence.knowledge_revision,
            "input_planning_revision": claim_fence.planning_revision,
            "input_event_seq": input_event_seq, "input_snapshot_json": snapshot.decode("utf-8"),
            "input_snapshot_sha256": snapshot_sha256, "lease_expires_at": lease_expires_at,
            "started_at": None, "finished_at": None, "cleanup_confirmed": 0,
            "revoked_at": None, "reason": None, "outcome": None,
            "decision_heartbeat_tip_json": None,
        }
        recorded_event_seq = _record_decision_event(
            conn,
            project_id=project_id,
            event_type="decision.claimed",
            execution_id=execution_id,
            actor_id=actor_id,
            created_at=now,
            payload={
                "request_hash": request_hash,
                "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                "lease_expires_at": lease_expires_at,
                "worker": body.worker,
                "trigger": body.trigger,
                "input_knowledge_revision": claim_fence.knowledge_revision,
                "input_planning_revision": claim_fence.planning_revision,
                "input_event_seq": input_event_seq,
                "snapshot_sha256": snapshot_sha256,
            },
        )
        if recorded_event_seq != input_event_seq:
            raise RuntimeError("Decision claim event sequence changed inside transaction")
        execution = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        updated_project = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        if (
            execution is None or updated_project is None
            or dict(execution) != expected_execution_storage
            or dict(updated_project) != expected_project_storage
        ):
            raise _invalid_receipt("claim")
        metadata = _metadata_from_execution(execution)
        result = project_meta_from_row(updated_project)
        try:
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
        except (ReceiptStorageError, sqlite3.Error, TypeError, ValueError) as exc:
            raise _invalid_receipt("claim") from exc
        try:
            stored = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
            if stored is None:
                raise ValueError("just-written Claim receipt disappeared")
            replay_project, replay_metadata = _validate_decision_replay(
                conn,
                receipt=stored,
                command="claim",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
                worker=body.worker,
                execution_id=execution_id,
                claim_trigger=body.trigger,
            )
            final_project_row = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            final_execution_row = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
            ).fetchone()
            if (
                not _strict_equal(replay_project.model_dump(mode="json"), result.model_dump(mode="json"))
                or not _strict_equal(replay_metadata, metadata)
                or final_project_row is None or final_execution_row is None
                or dict(final_project_row) != expected_project_storage
                or dict(final_execution_row) != expected_execution_storage
            ):
                raise ValueError("just-written Claim commitment differs from issued state")
        except (HTTPException, IdempotencyConflict, KeyError, RecursionError, ReceiptStorageError, sqlite3.Error, TypeError, UnicodeError, ValueError, ValidationError) as exc:
            raise _invalid_receipt("claim") from exc
        return DecisionCommandResult(project=result, metadata=metadata, replayed=False)


def cancel_project_executions(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    actor_id: str,
    now: str,
    reason: str,
) -> None:
    """Revoke live leases without treating cancellation as cleanup evidence."""
    executions = conn.execute(
        "SELECT e.execution_id, e.kind, e.step_id, e.generation, e.cleanup_confirmed, "
        "s.generation AS step_generation, s.active_execution_id FROM executions e "
        "LEFT JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
        "WHERE e.project_id = ? AND e.status IN ('claimed', 'running') ORDER BY e.rowid",
        (project_id,),
    ).fetchall()
    # A pointerless Step is a compatibility claim only if no live Execute owns it.
    # Check before revocation so this update cannot alter a fenced successor.
    conn.execute(
        "UPDATE steps SET worker = NULL, last_heartbeat_at = NULL "
        "WHERE project_id = ? AND active_execution_id IS NULL "
        "AND to_fact_id IS NULL AND concluded_at IS NULL AND NOT EXISTS ("
        "SELECT 1 FROM executions e WHERE e.project_id = steps.project_id AND e.step_id = steps.id "
        "AND e.kind = 'execute' AND e.status IN ('claimed', 'running'))",
        (project_id,),
    )
    for execution in executions:
        execution_id = execution["execution_id"]
        terminal = conn.execute(
            "UPDATE executions SET status = 'cancelled', finished_at = ?, revoked_at = ?, "
            "reason = ? WHERE execution_id = ? AND project_id = ? "
            "AND status IN ('claimed', 'running')",
            (now, now, reason, execution_id, project_id),
        )
        if terminal.rowcount != 1:
            raise RuntimeError("execution changed during project cancellation")
        step_id = execution["step_id"]
        if execution["kind"] == "execute":
            step_generation = execution["step_generation"]
            if step_generation is None:
                raise RuntimeError("missing active execution Step during cancellation")
            if type(step_generation) is not int or type(execution["generation"]) is not int:
                raise RuntimeError("invalid active execution generation during cancellation")
            if execution["active_execution_id"] == execution_id:
                if step_generation != execution["generation"]:
                    raise RuntimeError("active execution generation mismatch during cancellation")
                fenced = conn.execute(
                    "UPDATE steps SET generation = generation + 1, active_execution_id = NULL, "
                    "worker = NULL, last_heartbeat_at = NULL, reconciliation_required = 1 "
                    "WHERE id = ? AND project_id = ? AND generation = ? AND active_execution_id = ?",
                    (step_id, project_id, execution["generation"], execution_id),
                )
                if fenced.rowcount != 1:
                    raise RuntimeError("active execution pointer changed during cancellation")
            elif step_generation <= execution["generation"]:
                raise RuntimeError("active execution pointer mismatch during cancellation")
        _record_decision_event(
            conn,
            project_id=project_id,
            event_type=("decision.cancelled" if reason == "project_completed"
                        and execution["kind"] == "decide" else "execution.cancelled"),
            execution_id=execution_id,
            actor_id=actor_id,
            created_at=now,
            payload={"reason": reason, **({"step_id": step_id} if step_id else {})},
        )
    clear_project_decide(conn, project_id)
    # Rowcount describes the matched row, not the state left by storage triggers.
    for execution in executions:
        if conn.execute(
            "SELECT 1 FROM executions WHERE project_id = ? AND execution_id = ? "
            "AND kind = ? AND step_id IS ? AND generation = ? AND cleanup_confirmed = ? "
            "AND status = 'cancelled' AND finished_at = ? AND revoked_at = ? AND reason = ?",
            (project_id, execution["execution_id"], execution["kind"], execution["step_id"],
             execution["generation"], execution["cleanup_confirmed"], now, now, reason),
        ).fetchone() is None:
            raise RuntimeError("terminal execution state changed during cancellation")
        if execution["active_execution_id"] == execution["execution_id"] and conn.execute(
            "SELECT 1 FROM steps WHERE project_id = ? AND id = ? AND generation = ? "
            "AND active_execution_id IS NULL AND worker IS NULL AND last_heartbeat_at IS NULL "
            "AND reconciliation_required = 1",
            (project_id, execution["step_id"], execution["generation"] + 1),
        ).fetchone() is None:
            raise RuntimeError("Step fence changed during cancellation")


def finish_project(
    conn: sqlite3.Connection, *, project_id: str, actor_id: str, now: str,
) -> None:
    # Unlike Stop, Complete must not create a quarantine that can neither be
    # retried nor declined after Reopen. A concluded or superseded claim is not fenced.
    if conn.execute(
        "SELECT 1 FROM executions e JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
        "JOIN facts f ON f.project_id = e.project_id AND f.producer_execution_id = e.execution_id "
        "WHERE e.project_id = ? AND e.kind = 'execute' AND e.status IN ('claimed', 'running') "
        "AND s.active_execution_id = e.execution_id AND s.generation = e.generation LIMIT 1",
        (project_id,),
    ).fetchone() is not None:
        raise HTTPException(409, "Cannot complete project while an unfinished Execute has published Facts.")
    cancel_project_executions(
        conn, project_id=project_id, actor_id=actor_id, now=now, reason="project_completed",
    )
    completed = conn.execute(
        "UPDATE projects SET status = 'completed', project_epoch = project_epoch + 1 "
        "WHERE id = ? AND status = 'active'",
        (project_id,),
    )
    if completed.rowcount != 1:
        raise HTTPException(409, "Project status changed concurrently")


def get_decision_snapshot(
    *,
    project_id: str,
    execution_id: str,
    header_execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
) -> StoredDecisionSnapshot:
    if header_execution_id != execution_id:
        raise HTTPException(409, "Decision execution header does not match path")
    with get_conn() as conn:
        row = require_owned_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        if row["input_snapshot_json"] is None or row["input_snapshot_sha256"] is None:
            raise HTTPException(409, "Decision snapshot is unavailable")
        try:
            snapshot, _tip = decode_execution_heartbeat_storage(
                row["input_snapshot_json"], allow_legacy_snapshot=True,
                decision_heartbeat_tip_json=row["decision_heartbeat_tip_json"],
            )
        except (RecursionError, TypeError, UnicodeError, ValueError) as exc:
            raise HTTPException(409, "Decision snapshot is unavailable") from exc
        if snapshot is None or hashlib.sha256(snapshot).hexdigest() != row["input_snapshot_sha256"]:
            raise HTTPException(409, "Decision snapshot is unavailable")
        return StoredDecisionSnapshot(
            content=snapshot,
            metadata=_metadata_from_execution(row),
        )


def _decision_command_hash(
    *,
    method: str,
    path: str,
    body: HeartbeatRequest,
    execution_id: str,
    project_epoch: int,
    generation: int,
) -> str:
    try:
        return canonical_request_hash(
            method=method,
            path=path,
            body=body.model_dump(mode="json"),
            identity={
                "execution_id": execution_id,
                "project_epoch": project_epoch,
                "generation": generation,
            },
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc


def heartbeat_decision(
    *,
    project_id: str,
    execution_id: str,
    body: HeartbeatRequest,
    project_epoch: int,
    generation: int,
    actor_id: str,
    submission_key: str,
) -> DecisionCommandResult:
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"
    request_hash = _decision_command_hash(
        method="POST",
        path=path,
        body=body,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
    )
    with review_write_transaction(project_id) as (conn, review):
        require_owned_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
        except IdempotencyConflict as exc:
            raise _idempotency_conflict(exc) from exc
        except (
            json.JSONDecodeError, RecursionError, sqlite3.Error, TypeError,
            UnicodeError, ValueError,
        ) as exc:
            raise _invalid_receipt("heartbeat") from exc
        if receipt is not None:
            project, metadata = _validate_decision_replay(
                conn,
                receipt=receipt,
                command="heartbeat",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
                execution_id=execution_id,
                worker=body.worker,
            )
            return DecisionCommandResult(project=project, metadata=metadata, replayed=True)

        now, lease_expires_at = _now_and_expiry(get_decide_timeout(conn))
        require_active_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            worker=body.worker,
            now=now,
        )
        pre_execution = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        pre_project = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        if pre_execution is None or pre_project is None:
            raise _invalid_receipt("heartbeat")
        try:
            pre_fence = _load_project_fence(conn, project_id)
            if any(value > _IJSON_MAX_INTEGER for value in (
                pre_fence.project_epoch, pre_fence.knowledge_revision,
                pre_fence.planning_revision, pre_fence.event_seq,
                pre_fence.decide_generation,
            )):
                raise ValueError("Project fence exceeds the wire boundary")
            pre_event_shape = conn.execute(
                "SELECT COUNT(*) AS count, MAX(event_seq) AS tip FROM events WHERE project_id = ?",
                (project_id,),
            ).fetchone()
        except (sqlite3.Error, TypeError, ValueError) as exc:
            raise _invalid_receipt("heartbeat") from exc
        previous_lease_expires_at = pre_execution["lease_expires_at"]
        try:
            claim_event, claim_payload = _claim_event(conn, pre_execution, "heartbeat")
            _validate_fresh_claim_commitment(conn, pre_execution, claim_event, claim_payload)
            committed_execution = dict(pre_execution)
            committed_execution["_claim_created_at"] = claim_event["created_at"]
            committed_execution["_issued_lease_expires_at"] = claim_payload["lease_expires_at"]
            committed_execution["_claim_trigger"] = claim_payload["trigger"]
            _validate_current_decision_lease(conn, committed_execution, dict(pre_project))
            expected_display = {
                "decide_worker": pre_execution["worker"],
                "decide_trigger": claim_payload["trigger"],
                "decide_started_at": claim_event["created_at"],
                "decide_last_heartbeat_at": committed_execution["_committed_heartbeat_at"],
            }
            if any(pre_project[name] != value for name, value in expected_display.items()):
                raise ValueError("Decision display differs from committed lease authority")
            if _parse_timestamp(previous_lease_expires_at, "heartbeat") <= _parse_timestamp(now, "heartbeat"):
                raise ValueError("Decision committed lease expired before heartbeat")
        except (
            HTTPException, KeyError, RecursionError, sqlite3.Error, TypeError,
            UnicodeError, ValueError, ValidationError,
        ) as exc:
            raise _invalid_receipt("heartbeat") from exc
        review.prepare_fresh_work()
        expected_execution_storage = dict(pre_execution)
        expected_execution_storage.update({
            "status": "running",
            "started_at": pre_execution["started_at"] or now,
            "lease_expires_at": lease_expires_at,
        })
        expected_project_storage = dict(pre_project)
        expected_project_storage["decide_last_heartbeat_at"] = now
        execution = conn.execute(
            "UPDATE executions SET status = 'running', started_at = COALESCE(started_at, ?), "
            "lease_expires_at = ? WHERE execution_id = ? AND project_id = ? "
            "AND kind = 'decide' AND status IN ('claimed', 'running') "
            "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
            "AND revoked_at IS NULL AND lease_expires_at > ? AND lease_expires_at = ?",
            (
                now,
                lease_expires_at,
                execution_id,
                project_id,
                actor_id,
                project_epoch,
                generation,
                now,
                previous_lease_expires_at,
            ),
        )
        display = conn.execute(
            "UPDATE projects SET decide_last_heartbeat_at = ? WHERE id = ? "
            "AND project_epoch = ? AND decide_generation = ? AND decide_worker = ?",
            (now, project_id, project_epoch, generation, body.worker),
        )
        if execution.rowcount != 1 or display.rowcount != 1:
            raise HTTPException(409, "Decision identity is not current")
        row = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        project_row = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        if (
            row is None or project_row is None
            or dict(row) != expected_execution_storage
            or dict(project_row) != expected_project_storage
        ):
            raise _invalid_receipt("heartbeat")
        metadata = {
            **_metadata_from_execution(row, lease_expires_at=lease_expires_at),
            "previous_lease_expires_at": previous_lease_expires_at,
        }
        project = project_meta_from_row(project_row)
        response_body = project.model_dump(mode="json")
        receipt_digest = receipt_authority_digest(
            scope_key=f"project:{project_id}", project_id=project_id,
            actor_id=actor_id, submission_key=submission_key,
            request_hash=request_hash, method="POST", path=path,
            execution_id=execution_id, status_code=200,
            response_body=response_body, response_meta=metadata, created_at=now,
        )
        chain_member = {
            "version": 1, "receipt_sha256": receipt_digest,
            "submission_key": submission_key, "request_hash": request_hash,
            "path": path, "created_at": now,
            "previous_lease_expires_at": previous_lease_expires_at,
            "lease_expires_at": lease_expires_at,
            "response_sha256": hashlib.sha256(canonical_json_bytes(response_body)).hexdigest(),
            "prior_chain_sha256": committed_execution["_latest_chain_digest"],
        }
        chain_digest = heartbeat_member_digest(chain_member)
        tip_json = encode_decision_heartbeat_tip(HeartbeatChainTip(
            chain_sha256=chain_digest, created_at=now, lease_expires_at=lease_expires_at,
        ))
        stored_tip = conn.execute(
            "UPDATE executions SET decision_heartbeat_tip_json = ? WHERE execution_id = ? "
            "AND decision_heartbeat_tip_json IS ? AND lease_expires_at = ?",
            (tip_json, execution_id, pre_execution["decision_heartbeat_tip_json"], lease_expires_at),
        )
        if stored_tip.rowcount != 1:
            raise _invalid_receipt("heartbeat")
        expected_execution_storage["decision_heartbeat_tip_json"] = tip_json
        try:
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
                response_body=response_body,
                response_meta=metadata,
                created_at=now,
            )
        except (ReceiptStorageError, sqlite3.Error, TypeError, ValueError) as exc:
            raise _invalid_receipt("heartbeat") from exc
        try:
            stored = load_receipt(
                conn, scope_key=f"project:{project_id}", actor_id=actor_id,
                submission_key=submission_key, request_hash=request_hash,
                strict_stored_json=True, json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
            if stored is None:
                raise ValueError("just-written Heartbeat receipt disappeared")
            replay_project, replay_metadata = _validate_decision_replay(
                conn, receipt=stored, command="heartbeat", project_id=project_id,
                actor_id=actor_id, submission_key=submission_key,
                request_hash=request_hash, path=path, execution_id=execution_id,
                worker=body.worker,
            )
            final_execution = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
            ).fetchone()
            final_project = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            final_event_shape = conn.execute(
                "SELECT COUNT(*) AS count, MAX(event_seq) AS tip FROM events WHERE project_id = ?",
                (project_id,),
            ).fetchone()
            if (
                final_execution is None or final_project is None
                or dict(final_execution) != expected_execution_storage
                or dict(final_project) != expected_project_storage
                or _load_project_fence(conn, project_id) != pre_fence
                or tuple(final_event_shape) != tuple(pre_event_shape)
                or not _strict_equal(replay_project.model_dump(mode="json"), project.model_dump(mode="json"))
                or not _strict_equal(replay_metadata, metadata)
            ):
                raise ValueError("just-written Heartbeat commitment differs from issued state")
        except (
            HTTPException, IdempotencyConflict, KeyError, RecursionError, ReceiptStorageError,
            sqlite3.Error, TypeError, UnicodeError, ValueError, ValidationError,
        ) as exc:
            raise _invalid_receipt("heartbeat") from exc
        return DecisionCommandResult(project=project, metadata=metadata, replayed=False)


def release_decision(
    *,
    project_id: str,
    execution_id: str,
    body: HeartbeatRequest,
    project_epoch: int,
    generation: int,
    actor_id: str,
    submission_key: str,
) -> DecisionCommandResult:
    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    request_hash = _decision_command_hash(
        method="POST",
        path=path,
        body=body,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
    )
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        require_owned_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
        except IdempotencyConflict as exc:
            raise _idempotency_conflict(exc) from exc
        except (
            json.JSONDecodeError, RecursionError, sqlite3.Error, TypeError,
            UnicodeError, ValueError,
        ) as exc:
            raise _invalid_receipt("release") from exc
        if receipt is not None:
            project, metadata = _validate_decision_replay(
                conn,
                receipt=receipt,
                command="release",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
                execution_id=execution_id,
                worker=body.worker,
            )
            return DecisionCommandResult(project=project, metadata=metadata, replayed=True)

        now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
        current = require_active_decision(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            worker=body.worker,
            now=now,
        )
        pre_execution = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        pre_project = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        if pre_execution is None or pre_project is None:
            raise _invalid_receipt("release")
        try:
            claim_event, claim_payload = _claim_event(conn, pre_execution, "release")
            _validate_fresh_claim_commitment(conn, pre_execution, claim_event, claim_payload)
            committed_execution = dict(pre_execution)
            committed_execution.update({
                "_claim_created_at": claim_event["created_at"],
                "_issued_lease_expires_at": claim_payload["lease_expires_at"],
                "_claim_trigger": claim_payload["trigger"],
            })
            _validate_current_decision_lease(conn, committed_execution, dict(pre_project))
            expected_display = {
                "decide_worker": pre_execution["worker"],
                "decide_trigger": claim_payload["trigger"],
                "decide_started_at": claim_event["created_at"],
                "decide_last_heartbeat_at": committed_execution["_committed_heartbeat_at"],
            }
            if (
                pre_execution["lease_expires_at"] != current["lease_expires_at"]
                or any(pre_project[name] != value for name, value in expected_display.items())
            ):
                raise ValueError("Decision release authority differs from committed lease")
        except (
            HTTPException, KeyError, RecursionError, sqlite3.Error, TypeError,
            UnicodeError, ValueError, ValidationError,
        ) as exc:
            raise _invalid_receipt("release") from exc
        expected_execution_storage = dict(pre_execution)
        expected_execution_storage.update({
            "status": "cancelled", "finished_at": now, "revoked_at": now,
            "reason": "dispatcher_release",
        })
        expected_project_storage = dict(pre_project)
        expected_project_storage.update({
            "decide_worker": None, "decide_trigger": None,
            "decide_started_at": None, "decide_last_heartbeat_at": None,
            "event_seq": pre_project["event_seq"] + 1,
        })
        terminal = _execute_graph_write(
            conn,
            "UPDATE executions SET status = 'cancelled', finished_at = ?, revoked_at = ?, "
            "reason = 'dispatcher_release' WHERE execution_id = ? AND project_id = ? "
            "AND kind = 'decide' AND owner_actor = ? AND project_epoch = ? AND generation = ? "
            "AND status IN ('claimed', 'running') AND revoked_at IS NULL",
            (
                now,
                now,
                execution_id,
                project_id,
                actor_id,
                project_epoch,
                generation,
            ),
        )
        display = _execute_graph_write(
            conn,
            "UPDATE projects SET decide_worker = NULL, decide_trigger = NULL, "
            "decide_started_at = NULL, decide_last_heartbeat_at = NULL "
            "WHERE id = ? AND project_epoch = ? AND decide_generation = ? AND decide_worker = ?",
            (project_id, project_epoch, generation, body.worker),
        )
        if terminal.rowcount != 1 or display.rowcount != 1:
            raise HTTPException(409, "Decision identity is not current")
        _record_decision_event(
            conn,
            project_id=project_id,
            event_type="decision.released",
            execution_id=execution_id,
            actor_id=actor_id,
            created_at=now,
            payload={"reason": "dispatcher_release"},
        )
        metadata = _metadata_from_execution(current)
        project = project_meta_from_row(
            conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        )
        try:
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
                response_body=project.model_dump(mode="json"),
                response_meta=metadata,
                created_at=now,
                json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
            stored = load_receipt(
                conn, scope_key=f"project:{project_id}", actor_id=actor_id,
                submission_key=submission_key, request_hash=request_hash,
                strict_stored_json=True, json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
            if stored is None:
                raise ValueError("just-written Release receipt disappeared")
            replay_project, replay_metadata = _validate_decision_replay(
                conn, receipt=stored, command="release", project_id=project_id,
                actor_id=actor_id, submission_key=submission_key,
                request_hash=request_hash, path=path, execution_id=execution_id,
                worker=body.worker,
            )
            final_execution = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
            ).fetchone()
            final_project = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            release_events = conn.execute(
                "SELECT event_seq, type, execution_id, actor_id, created_at, payload_json "
                "FROM events WHERE project_id = ? AND event_seq > ? ORDER BY event_seq",
                (project_id, pre_project["event_seq"]),
            ).fetchall()
            if (
                final_execution is None or final_project is None
                or dict(final_execution) != expected_execution_storage
                or dict(final_project) != expected_project_storage
                or len(release_events) != 1
                or dict(release_events[0]) != {
                    "event_seq": pre_project["event_seq"] + 1,
                    "type": "decision.released",
                    "execution_id": execution_id,
                    "actor_id": actor_id,
                    "created_at": now,
                    "payload_json": json.dumps(
                        {"reason": "dispatcher_release"}, separators=(",", ":")
                    ),
                }
                or not _strict_equal(replay_project.model_dump(mode="json"), project.model_dump(mode="json"))
                or not _strict_equal(replay_metadata, metadata)
            ):
                raise ValueError("just-written Release commitment differs from issued state")
        except (
            HTTPException, IdempotencyConflict, KeyError, RecursionError,
            ReceiptStorageError, sqlite3.Error, TypeError, UnicodeError,
            ValueError, ValidationError,
        ) as exc:
            raise _invalid_receipt("release") from exc
        return DecisionCommandResult(project=project, metadata=metadata, replayed=False)


def _decision_basis_from_execution(row: sqlite3.Row) -> dict[str, Any]:
    try:
        return {
            "snapshot_sha256": row["input_snapshot_sha256"],
            "knowledge_revision": int(row["input_knowledge_revision"]),
            "planning_revision": int(row["input_planning_revision"]),
            "event_seq": int(row["input_event_seq"]),
        }
    except (TypeError, ValueError) as exc:
        raise HTTPException(409, "Decision input is invalid") from exc


def _created_map_metadata(created: dict[str, str]) -> dict[str, Any]:
    return {
        "total_count": len(created),
        "sample": [
            {
                "client_key_sha256": hashlib.sha256(key.encode("utf-8")).hexdigest(),
                "id": created[key],
            }
            for key in sorted(created)[:_CREATED_MAP_SAMPLE_LIMIT]
        ],
    }


def _plan_event_payload(
    *,
    execution_id: str,
    outcome: str,
    result_kind: str,
    basis: dict[str, Any],
    created_steps: dict[str, str],
    created_goals: dict[str, str],
    request_hash: str,
    submission_key_sha256: str,
    response_sha256: str,
    model_conflict_batch: ModelConflictBatchManifest | None = None,
) -> dict[str, Any]:
    payload = {
        "execution_id": execution_id,
        "outcome": outcome,
        "result_kind": result_kind,
        "input_basis": basis,
        "request_hash": request_hash,
        "submission_key_sha256": submission_key_sha256,
        "response_sha256": response_sha256,
        "created_steps": _created_map_metadata(created_steps),
        "created_goals": _created_map_metadata(created_goals),
    }
    if model_conflict_batch is not None:
        payload["model_conflict_batch"] = model_conflict_batch.model_dump(mode="json")
    return payload


def _parse_stored_snapshot(row: sqlite3.Row | dict[str, Any]) -> ProjectDetail:
    snapshot_json = row["input_snapshot_json"]
    snapshot_sha256 = row["input_snapshot_sha256"]
    if not isinstance(snapshot_json, str) or not isinstance(snapshot_sha256, str):
        raise HTTPException(409, "Decision snapshot is unavailable")
    try:
        content, _tip = decode_execution_heartbeat_storage(
            snapshot_json, allow_legacy_snapshot=True,
            decision_heartbeat_tip_json=(
                row["decision_heartbeat_tip_json"] if "decision_heartbeat_tip_json" in row.keys() else None
            ),
        )
    except (RecursionError, TypeError, UnicodeError, ValueError) as exc:
        raise HTTPException(409, "Decision snapshot is invalid") from exc
    if content is None or hashlib.sha256(content).hexdigest() != snapshot_sha256:
        raise HTTPException(409, "Decision snapshot digest is invalid")
    try:
        snapshot = ProjectDetail.model_validate_json(content, strict=True)
        if canonical_json_bytes(snapshot.model_dump(mode="json", by_alias=True)) != content:
            raise HTTPException(409, "Decision snapshot bytes are not canonical")
    except (RecursionError, ValidationError, rfc8785.CanonicalizationError) as exc:
        raise HTTPException(409, "Decision snapshot is invalid") from exc
    return snapshot


def validate_plan_delta(
    snapshot: ProjectDetail,
    delta: PlanDeltaRequest,
    *,
    quarantined_step_ids: set[str] | None = None,
) -> str:
    """Validate graph authority against the snapshot and current Step quarantine state."""
    quarantined_step_ids = set(snapshot.reconciliation_required_step_ids) | (quarantined_step_ids or set())
    facts = {fact.id for fact in snapshot.facts}
    goals = {goal.id: goal for goal in snapshot.goals}
    steps = {step.id: step for step in snapshot.steps}

    for proposed in delta.steps:
        missing = [fact_id for fact_id in proposed.from_ if fact_id not in facts]
        if missing:
            raise HTTPException(409, f"Step source Fact {missing[0]} is not in the Decision snapshot")
        for fact_id in proposed.test_condition_fact_ids or ():
            if fact_id not in facts:
                raise HTTPException(409, f"Step condition Fact {fact_id} is not in the Decision snapshot")
        if proposed.goal_id is not None:
            goal = goals.get(proposed.goal_id)
            if goal is None or goal.status != "active":
                raise HTTPException(409, f"Step target Goal {proposed.goal_id} is not active in the Decision snapshot")

    for update in delta.step_updates:
        step = steps.get(update.id)
        if (
            step is None
            or step.to is not None
            or step.concluded_at is not None
            or step.abandoned
            or step.worker is not None
            or update.id in quarantined_step_ids
        ):
            raise HTTPException(409, f"Step {update.id} is not snapshot-open and unclaimed")
        if update.priority is not None and update.priority == step.priority:
            raise HTTPException(409, f"Step {update.id} priority is unchanged")

    deleted_goal_ids: set[str] = set()
    for change in delta.sub_goals:
        if isinstance(change, PlanSubGoalCreate):
            parent = goals.get(change.parent_goal_id)
            if parent is None or parent.status != "active":
                raise HTTPException(409, f"Parent Goal {change.parent_goal_id} is not active in the Decision snapshot")
        else:
            goal = goals.get(change.id)
            if goal is None or goal.status != "active" or goal.parent_goal_id is None:
                raise HTTPException(409, f"Goal {change.id} is not an active snapshot sub-goal")
            if any(candidate.parent_goal_id == change.id for candidate in snapshot.goals):
                raise HTTPException(409, f"Goal {change.id} has a snapshot child")
            if any(step.goal_id == change.id for step in snapshot.steps):
                raise HTTPException(409, f"Goal {change.id} has a snapshot Step reference")
            deleted_goal_ids.add(change.id)

    for proposed in delta.steps:
        if proposed.goal_id in deleted_goal_ids:
            raise HTTPException(409, "A new Step cannot target a Goal deleted by the same delta")
    for change in delta.sub_goals:
        if isinstance(change, PlanSubGoalCreate) and change.parent_goal_id in deleted_goal_ids:
            raise HTTPException(409, "A new sub-goal cannot target a Goal deleted by the same delta")

    if delta.completion is not None:
        goal = goals.get(delta.completion.goal_id)
        if goal is None or goal.status != "active":
            raise HTTPException(409, "Completion Goal is not active in the Decision snapshot")
        missing = [fact_id for fact_id in delta.completion.from_ if fact_id not in facts]
        if missing:
            raise HTTPException(409, f"Completion Fact {missing[0]} is not in the Decision snapshot")
        return "completion"

    useful_steps = {
        step.id
        for step in snapshot_execute_frontier(snapshot, include_in_progress=True)
        if step.id not in quarantined_step_ids
    }
    for update in delta.step_updates:
        if update.action == "abandon":
            useful_steps.discard(update.id)
    useful_count = len(useful_steps) + len(delta.steps)

    if delta.no_op is not None:
        if delta.no_op.kind == "work_remains":
            if useful_count == 0:
                raise HTTPException(409, "work_remains requires an existing useful open Step")
            return "work_remains"
        return "terminal_limitation"

    if useful_count == 0:
        raise HTTPException(409, "Plan mutations must preserve or create a useful frontier")
    return "mutations"


def _validate_live_execute_claim(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    frozen: Step,
    live: sqlite3.Row,
    live_project_epoch: int,
    live_knowledge_revision: int,
    live_planning_revision: int,
    live_event_seq: int,
    basis_knowledge_revision: int,
    basis_planning_revision: int,
    basis_event_seq: int,
    claimed_after_basis: bool,
    allowed_statuses: frozenset[str] = frozenset({"claimed", "running"}),
    expected_revoked_at: str | None = None,
    expected_terminal_at: str | None = None,
) -> bool:
    """Return true only for a bounded, fully bound active Execute claim."""
    execution_id = live["active_execution_id"]
    worker = live["worker"]
    if (
        type(execution_id) is not str or not execution_id
        or type(worker) is not str or not worker
        or type(live["generation"]) is not int
        or (expected_revoked_at is not None and expected_terminal_at is not None)
    ):
        return False
    execution_columns = (
        ("execution_id", 256), ("project_id", 256), ("kind", 16),
        ("step_id", 256), ("worker", _MAX_SNAPSHOT_BYTES), ("owner_actor", 256),
        ("project_epoch", 16), ("generation", 16), ("status", 16),
        ("revoked_at", 20), ("lease_expires_at", 20),
        ("input_snapshot_json", 9 * 1024 * 1024),
    )
    rows = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*execution_columns)} FROM executions "
        "WHERE execution_id = ? AND project_id = ? AND kind = 'execute' AND step_id = ? LIMIT 2",
        (execution_id, project_id, step_id),
    ).fetchall()
    if len(rows) != 1:
        return False
    stored_execution = rows[0]
    try:
        execution = {
            name: _apply_replay_text(stored_execution, name)
            for name in ("execution_id", "project_id", "kind", "step_id", "worker", "owner_actor", "status", "lease_expires_at")
        }
        execution["revoked_at"] = _apply_replay_text(stored_execution, "revoked_at", nullable=True)
        execution["input_snapshot_json"] = _apply_replay_text(
            stored_execution, "input_snapshot_json", nullable=True,
        )
        execution["project_epoch"] = _apply_replay_integer(stored_execution, "project_epoch")
        execution["generation"] = _apply_replay_integer(stored_execution, "generation")
    except (TypeError, UnicodeError, ValueError):
        return False
    if not _strict_equal(execution, {
        "execution_id": execution_id, "project_id": project_id, "kind": "execute",
        "step_id": step_id, "worker": worker, "owner_actor": execution["owner_actor"],
        "project_epoch": execution["project_epoch"], "generation": live["generation"],
        "status": execution["status"], "revoked_at": expected_revoked_at,
        "lease_expires_at": execution["lease_expires_at"],
        "input_snapshot_json": execution["input_snapshot_json"],
    }) or execution["status"] not in allowed_statuses or (
        execution["project_epoch"] != live_project_epoch
        and expected_revoked_at is None
        and expected_terminal_at is None
    ) or execution["project_epoch"] > live_project_epoch:
        return False

    event_columns = (
        ("project_id", 256), ("event_seq", 16), ("type", 64),
        ("execution_id", 256), ("actor_id", 256), ("created_at", 20),
        ("payload_json", _MAX_EXECUTE_EVENT_PAYLOAD_BYTES),
    )
    events = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*event_columns)} FROM events "
        "WHERE project_id = ? AND execution_id = ? AND type = 'execution.claimed' "
        "ORDER BY event_seq LIMIT 2",
        (project_id, execution_id),
    ).fetchall()
    if len(events) != 1:
        return False
    stored_event = events[0]
    try:
        event = {
            name: _apply_replay_text(stored_event, name)
            for name in ("project_id", "type", "execution_id", "actor_id", "created_at", "payload_json")
        }
        event["event_seq"] = _apply_replay_integer(stored_event, "event_seq")
        payload = strict_json_loads(event.pop("payload_json"))
    except (RecursionError, TypeError, UnicodeError, ValueError, json.JSONDecodeError):
        return False
    claim_event_seq = event["event_seq"]
    commitment_cutover = conn.execute(
        "SELECT authority_commitment_cutover_event_seq FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    if (
        commitment_cutover is None
        or type(commitment_cutover["authority_commitment_cutover_event_seq"]) is not int
        or not 0 <= commitment_cutover[
            "authority_commitment_cutover_event_seq"
        ] <= live_event_seq
        or claim_event_seq > live_event_seq
        or (claimed_after_basis and claim_event_seq <= basis_event_seq)
        or (not claimed_after_basis and claim_event_seq > basis_event_seq)
        or event["actor_id"] != execution["owner_actor"]
        or type(payload) is not dict
        or payload.get("step_id") != step_id
        or payload.get("worker") != worker
        or set(payload) not in ({"step_id", "worker"}, {"step_id", "worker", "authority_sha256"})
        or (
            claim_event_seq
            > commitment_cutover["authority_commitment_cutover_event_seq"]
            and set(payload) != {"step_id", "worker", "authority_sha256"}
        )
        or (
            "authority_sha256" in payload
            and type(payload.get("authority_sha256")) is not str
        )
    ):
        return False

    receipt_paths = (
        f"/projects/{project_id}/steps/{step_id}/claim",
        f"/projects/{project_id}/intents/{step_id}/claim",
    )
    receipt_columns = (
        ("scope_key", 512), ("project_id", 256), ("actor_id", 256),
        ("submission_key", 512), ("request_hash", 64), ("method", 16),
        ("path", 4096), ("execution_id", 256), ("status_code", 3),
        ("response_body_json", _MAX_AUTHORITY_RECEIPT_JSON_BYTES),
        ("response_meta_json", _MAX_AUTHORITY_RECEIPT_JSON_BYTES),
        ("created_at", 20),
    )
    receipts = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*receipt_columns)} FROM receipts "
        "WHERE execution_id = ? AND path IN (?, ?) ORDER BY rowid LIMIT 2",
        (execution_id, *receipt_paths),
    ).fetchall()
    if len(receipts) != 1:
        return False
    stored_receipt = receipts[0]
    try:
        receipt = {
            name: _apply_replay_text(stored_receipt, name)
            for name in (
                "scope_key", "project_id", "actor_id", "submission_key", "request_hash",
                "method", "path", "execution_id", "response_body_json",
                "response_meta_json", "created_at",
            )
        }
        receipt["status_code"] = _apply_replay_integer(stored_receipt, "status_code")
        body = strict_json_loads(receipt.pop("response_body_json"))
        meta = strict_json_loads(receipt.pop("response_meta_json"))
        exact_body = Step.model_validate(body, strict=True).model_dump(mode="json", by_alias=True)
        if not execute_claim_request_hash_matches(
            receipt["request_hash"], path=receipt["path"], worker=worker,
            project_epoch=execution["project_epoch"],
        ):
            return False
    except (
        RecursionError, TypeError, UnicodeError, ValueError, ValidationError,
        json.JSONDecodeError, rfc8785.CanonicalizationError,
    ):
        return False
    immutable_claim_body = {
        name: body.get(name)
        for name in ("id", "from", "to", "description", "creator", "created_at")
    }
    expected_immutable_claim_body = {
        name: frozen.model_dump(mode="json", by_alias=True).get(name)
        for name in ("id", "from", "to", "description", "creator", "created_at")
    }
    claim_receipt_digest = receipt_authority_digest(
        scope_key=receipt["scope_key"], project_id=receipt["project_id"],
        actor_id=receipt["actor_id"], submission_key=receipt["submission_key"],
        request_hash=receipt["request_hash"], method=receipt["method"],
        path=receipt["path"], execution_id=receipt["execution_id"],
        status_code=receipt["status_code"], response_body=body,
        response_meta=meta, created_at=receipt["created_at"],
    )
    if (
        not _strict_equal(receipt, {
            "scope_key": f"project:{project_id}", "project_id": project_id,
            "actor_id": execution["owner_actor"], "submission_key": receipt["submission_key"],
            "request_hash": receipt["request_hash"], "method": "POST", "path": receipt["path"],
            "execution_id": execution_id, "status_code": 200,
            "created_at": event["created_at"],
        })
        or type(receipt["submission_key"]) is not str or not receipt["submission_key"]
        or type(meta) is not dict
        or set(meta) != {
            "knowledge_revision", "planning_revision", "event_seq", "execution_id",
            "project_epoch", "generation", "lease_expires_at",
        }
        or type(meta["knowledge_revision"]) is not int
        or type(meta["planning_revision"]) is not int
        or type(meta["event_seq"]) is not int
        or not 0 <= meta["knowledge_revision"] <= _IJSON_MAX_INTEGER
        or not 0 <= meta["planning_revision"] <= _IJSON_MAX_INTEGER
        or not 0 <= meta["event_seq"] <= _IJSON_MAX_INTEGER
        or meta["knowledge_revision"] > live_knowledge_revision
        or meta["planning_revision"] > live_planning_revision
        or (
            claim_event_seq <= basis_event_seq
            and (
                meta["knowledge_revision"] > basis_knowledge_revision
                or meta["planning_revision"] > basis_planning_revision
            )
        )
        or (
            claim_event_seq > basis_event_seq
            and (
                meta["knowledge_revision"] < basis_knowledge_revision
                or meta["planning_revision"] < basis_planning_revision
            )
        )
        or meta["event_seq"] != claim_event_seq
        or meta["execution_id"] != execution_id
        or meta["project_epoch"] != execution["project_epoch"]
        or meta["generation"] != live["generation"]
        or type(meta["lease_expires_at"]) is not str
        or _parse_timestamp(meta["lease_expires_at"], "apply")
            <= _parse_timestamp(event["created_at"], "apply")
        or (
            "authority_sha256" in payload
            and payload["authority_sha256"] != claim_receipt_digest
        )
        or not _strict_equal(body, exact_body)
        or not _strict_equal(immutable_claim_body, expected_immutable_claim_body)
        or body.get("worker") != worker
        or body.get("last_heartbeat_at") != event["created_at"]
    ):
        return False

    claim_root = heartbeat_member_digest({
        "version": 1,
        "claim_event_sha256": hashlib.sha256(canonical_json_bytes({
            "event_seq": claim_event_seq,
            "actor_id": event["actor_id"],
            "created_at": event["created_at"],
            "payload": payload,
        })).hexdigest(),
        "claim_receipt_sha256": claim_receipt_digest,
    })
    try:
        # The route and Apply deliberately share the same exact chain reader so
        # Step/Intent aliases, copied receipts, and branches have one verdict.
        from cairn.server.routers.steps import _execute_chain_tip
        _tip, committed_lease, committed_heartbeat, members = _execute_chain_tip(
            conn, project_id=project_id, execution_id=execution_id,
            claim_root=claim_root, claim_lease_expires_at=meta["lease_expires_at"],
            worker=worker, project_epoch=execution["project_epoch"],
            generation=live["generation"],
            execution_storage=execution["input_snapshot_json"],
        )
        for member in members:
            heartbeat_meta = member["response_meta"]
            if (
                heartbeat_meta["knowledge_revision"] > live_knowledge_revision
                or heartbeat_meta["planning_revision"] > live_planning_revision
                or heartbeat_meta["event_seq"] > live_event_seq
                or (
                    (expected_revoked_at or expected_terminal_at) is not None
                    and _parse_timestamp(member["created_at"], "apply")
                        > _parse_timestamp(
                            expected_revoked_at or expected_terminal_at,
                            "apply",
                        )
                )
            ):
                return False
    except (
        HTTPException, KeyError, RecursionError, TypeError, UnicodeError,
        ValueError, ValidationError, rfc8785.CanonicalizationError,
    ):
        return False
    return (
        execution["lease_expires_at"] == committed_lease
        and (
            expected_revoked_at is not None
            or expected_terminal_at is not None
            or live["last_heartbeat_at"] == (committed_heartbeat or event["created_at"])
        )
    )


def _is_sha256(value: Any) -> bool:
    return (
        type(value) is str
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _status_transition_payload_kind(
    payload: Any,
    *,
    target_status: str,
    expected_stopped_epoch: int,
    commitment_required: bool,
) -> str | None:
    previous_status = "active" if target_status == "stopped" else "stopped"
    legacy_manual = {"previous_status": previous_status}
    if not commitment_required and _strict_equal(payload, legacy_manual):
        return "manual"
    if type(payload) is not dict:
        return None

    commitment_keys = {
        "status_submission_key_sha256", "status_receipt_sha256",
    }
    if target_status == "stopped":
        legacy_policy_keys = {
            "previous_status", "interruption_policy", "stopped_epoch",
            "status_request_hash",
        }
    else:
        legacy_policy_keys = {
            "previous_status", "stopped_epoch", "auto_retry_count",
            "status_request_hash",
        }
    if (
        not commitment_required
        and set(payload) in (
            legacy_policy_keys,
            legacy_policy_keys | commitment_keys,
        )
        and payload.get("previous_status") == previous_status
        and payload.get("stopped_epoch") == expected_stopped_epoch
        and type(payload.get("stopped_epoch")) is int
        and _is_sha256(payload.get("status_request_hash"))
        and (
            target_status != "stopped"
            or payload.get("interruption_policy") == "operator_retry_on_resume"
        )
        and (
            target_status != "active"
            or (
                type(payload.get("auto_retry_count")) is int
                and 0 <= payload["auto_retry_count"] <= _IJSON_MAX_INTEGER
            )
        )
        and (
            set(payload) == legacy_policy_keys
            or all(_is_sha256(payload.get(field)) for field in commitment_keys)
        )
    ):
        return "operator_retry_on_resume"

    kind = payload.get("transition_kind")
    if type(kind) is not str or kind not in {"manual", "operator_retry_on_resume"}:
        return None
    expected_keys = {
        "previous_status", "transition_kind", "stopped_epoch",
        "status_request_hash", *commitment_keys,
    }
    if kind == "operator_retry_on_resume":
        expected_keys.add("interruption_policy")
        if target_status == "active":
            expected_keys.update({"auto_retry_count", "retry_authority_sha256"})
    if (
        set(payload) != expected_keys
        or payload.get("previous_status") != previous_status
        or type(payload.get("stopped_epoch")) is not int
        or payload["stopped_epoch"] != expected_stopped_epoch
        or not all(
            _is_sha256(payload.get(field))
            for field in {"status_request_hash", *commitment_keys}
        )
        or (
            kind == "operator_retry_on_resume"
            and payload.get("interruption_policy") != "operator_retry_on_resume"
        )
        or (
            target_status == "active"
            and kind == "operator_retry_on_resume"
            and (
                type(payload.get("auto_retry_count")) is not int
                or not 0 <= payload["auto_retry_count"] <= _IJSON_MAX_INTEGER
                or not _is_sha256(payload.get("retry_authority_sha256"))
            )
        )
    ):
        return None
    return kind


def _validate_project_status_transition_receipt(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    event: dict[str, Any],
    payload: dict[str, Any],
    target_status: str,
    expected_previous_epoch: int,
    receipt: StoredReceipt | None = None,
    expected_kind: str | None = None,
) -> bool:
    cutover = conn.execute(
        "SELECT authority_commitment_cutover_event_seq, "
        "authority_commitment_cutover_status, "
        "authority_commitment_cutover_project_epoch FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    event_seq = event.get("event_seq")
    if (
        target_status not in {"active", "stopped"}
        or type(expected_previous_epoch) is not int
        or expected_previous_epoch < 0
        or cutover is None
        or type(cutover["authority_commitment_cutover_event_seq"]) is not int
        or not 0 <= cutover["authority_commitment_cutover_event_seq"] <= _IJSON_MAX_INTEGER
        or type(event_seq) is not int
        or not 1 <= event_seq <= _IJSON_MAX_INTEGER
        or event.get("type") != (
            "project.stopped" if target_status == "stopped" else "project.resumed"
        )
        or event.get("execution_id") is not None
        or type(event.get("actor_id")) is not str
        or not event["actor_id"]
        or type(event.get("created_at")) is not str
    ):
        return False
    try:
        event_at = _parse_timestamp(event["created_at"], "apply")
    except (HTTPException, TypeError, ValueError):
        return False

    commitment_required = (
        event_seq > cutover["authority_commitment_cutover_event_seq"]
    )
    expected_stopped_epoch = (
        expected_previous_epoch + 1
        if target_status == "stopped"
        else expected_previous_epoch
    )
    kind = _status_transition_payload_kind(
        payload,
        target_status=target_status,
        expected_stopped_epoch=expected_stopped_epoch,
        commitment_required=commitment_required,
    )
    if kind is None:
        return False

    previous_transition_seq = 0
    prior_stop_event: dict[str, Any] | None = None
    if target_status == "active":
        prior_rows = conn.execute(
            "SELECT event_seq, type, "
            f"{_STATUS_EVENT_TIMESTAMP_PROJECTION} "
            "FROM events WHERE project_id = ? AND event_seq < ? "
            "AND type IN ('project.stopped', 'project.resumed', 'project.reopened') "
            "ORDER BY event_seq DESC LIMIT 2",
            (project_id, event_seq),
        ).fetchall()
        if prior_rows and prior_rows[0]["type"] == "project.stopped":
            prior = _decode_bounded_status_event(prior_rows[0])
            try:
                prior_payload = strict_json_loads(prior.pop("payload_json"))
            except (
                RecursionError, TypeError, UnicodeError, ValueError,
                json.JSONDecodeError,
            ):
                return False
            if expected_previous_epoch < 1 or not _validate_project_status_transition_receipt(
                conn,
                project_id=project_id,
                event=prior,
                payload=prior_payload,
                target_status="stopped",
                expected_previous_epoch=expected_previous_epoch - 1,
            ):
                return False
            prior_required = (
                prior["event_seq"]
                > cutover["authority_commitment_cutover_event_seq"]
            )
            prior_kind = _status_transition_payload_kind(
                prior_payload,
                target_status="stopped",
                expected_stopped_epoch=expected_previous_epoch,
                commitment_required=prior_required,
            )
            if prior_kind != kind:
                return False
            previous_transition_seq = prior["event_seq"]
            prior_stop_event = prior
        else:
            cutover_event_seq = cutover[
                "authority_commitment_cutover_event_seq"
            ]
            post_cutover = conn.execute(
                "SELECT COUNT(*) AS event_count FROM events WHERE project_id = ? "
                "AND event_seq > ? AND event_seq < ?",
                (project_id, cutover_event_seq, event_seq),
            ).fetchone()
            post_cutover_transition = conn.execute(
                "SELECT 1 FROM events WHERE project_id = ? AND event_seq > ? "
                "AND event_seq < ? AND type IN "
                "('project.stopped', 'project.resumed', 'project.reopened') LIMIT 1",
                (project_id, cutover_event_seq, event_seq),
            ).fetchone()
            if (
                kind != "manual"
                or expected_previous_epoch < 1
                or cutover["authority_commitment_cutover_status"] != "stopped"
                or type(cutover["authority_commitment_cutover_project_epoch"]) is not int
                or cutover["authority_commitment_cutover_project_epoch"]
                    != expected_previous_epoch
                or event_seq <= cutover_event_seq
                or post_cutover is None
                or type(post_cutover["event_count"]) is not int
                or post_cutover["event_count"] != event_seq - cutover_event_seq - 1
                or post_cutover_transition is not None
            ):
                return False
            previous_transition_seq = cutover_event_seq
    if expected_kind is not None and kind != expected_kind:
        return False

    path = f"/projects/{project_id}/status"
    body: dict[str, str] = {"status": target_status}
    if target_status == "stopped" and kind == "operator_retry_on_resume":
        body["interruption_policy"] = "operator_retry_on_resume"
    try:
        expected_hash = canonical_request_hash(
            method="PUT",
            path=path,
            body=body,
            identity=None,
            expected_planning_revision=None,
            expected_project_epoch=expected_previous_epoch,
        )
    except rfc8785.CanonicalizationError:
        return False
    if (
        "status_request_hash" in payload
        and payload["status_request_hash"] != expected_hash
    ):
        return False
    if commitment_required and payload.get("status_request_hash") != expected_hash:
        return False

    retry_events: list[tuple[dict[str, Any], dict[str, Any]]] = []
    if target_status == "active":
        reconciliations = conn.execute(
            "SELECT event_seq, type, "
            f"{_STATUS_EVENT_TIMESTAMP_PROJECTION} "
            "FROM events WHERE project_id = ? AND event_seq > ? AND event_seq < ? "
            "AND type = 'step.reconciled' ORDER BY event_seq",
            (project_id, previous_transition_seq, event_seq),
        ).fetchall()
        for reconciliation_row in reconciliations:
            reconciliation = _decode_bounded_status_event(reconciliation_row)
            try:
                member = strict_json_loads(reconciliation.pop("payload_json"))
            except (
                RecursionError, TypeError, UnicodeError, ValueError,
                json.JSONDecodeError,
            ):
                return False
            if type(member) is not dict:
                return False
            resume_bound = (
                member.get("source") == "operator_resume"
                or "resume_request_hash" in member
                or "resume_submission_key_sha256" in member
            )
            if not resume_bound:
                continue
            if member.get("source") != "operator_resume":
                return False
            if (
                member.get("interruption_policy") != "operator_retry_on_resume"
                or member.get("stopped_epoch") != expected_previous_epoch
                or member.get("resume_request_hash") != expected_hash
            ):
                return False
            retry_execution_id = member.get("execution_id")
            if (
                reconciliation.get("type") != "step.reconciled"
                or type(reconciliation.get("event_seq")) is not int
                or not previous_transition_seq < reconciliation["event_seq"] < event_seq
                or type(reconciliation.get("actor_id")) is not str
                or not reconciliation["actor_id"]
                or type(reconciliation.get("created_at")) is not str
                or type(retry_execution_id) is not str
                or not retry_execution_id.strip()
                or len(retry_execution_id) > 256
                or reconciliation.get("execution_id") != retry_execution_id
            ):
                return False
            try:
                _parse_timestamp(reconciliation["created_at"], "apply")
            except (HTTPException, TypeError, ValueError):
                return False
            if commitment_required:
                expected_retry_keys = {
                    "disposition", "source", "interruption_policy", "step_id",
                    "execution_id", "historical_project_epoch",
                    "historical_generation", "generation", "stopped_epoch",
                    "knowledge_revision", "planning_revision",
                    "resume_request_hash", "resume_submission_key_sha256",
                }
                historical_generation = member.get("historical_generation")
                historical_rows = conn.execute(
                    "SELECT kind, step_id, project_epoch, generation, status, reason, "
                    "finished_at, revoked_at, cleanup_confirmed FROM executions "
                    "WHERE project_id = ? AND execution_id = ? LIMIT 2",
                    (project_id, retry_execution_id),
                ).fetchall()
                historical = historical_rows[0] if len(historical_rows) == 1 else None
                if (
                    set(member) != expected_retry_keys
                    or member.get("disposition") != "retry_safe"
                    or type(member.get("step_id")) is not str
                    or not member["step_id"]
                    or reconciliation.get("created_at") != event["created_at"]
                    or type(member.get("historical_project_epoch")) is not int
                    or member["historical_project_epoch"] != expected_previous_epoch - 1
                    or type(historical_generation) is not int
                    or not 1 <= historical_generation <= _IJSON_MAX_INTEGER - 2
                    or type(member.get("generation")) is not int
                    or member["generation"] != historical_generation + 2
                    or any(
                        type(member.get(field)) is not int
                        or not 0 <= member[field] <= _IJSON_MAX_INTEGER
                        for field in ("knowledge_revision", "planning_revision")
                    )
                    or not _is_sha256(member.get("resume_submission_key_sha256"))
                    or prior_stop_event is None
                    or historical is None
                    or historical["kind"] != "execute"
                    or historical["step_id"] != member["step_id"]
                    or historical["project_epoch"] != member["historical_project_epoch"]
                    or historical["generation"] != historical_generation
                    or historical["status"] != "cancelled"
                    or historical["reason"] != "project_stopped"
                    or historical["finished_at"] != prior_stop_event["created_at"]
                    or historical["revoked_at"] != prior_stop_event["created_at"]
                    or historical["cleanup_confirmed"] != 1
                ):
                    return False
            retry_events.append((reconciliation, member))
        retry_count = len(retry_events)
        if kind == "manual" and retry_count != 0:
            return False
        if (
            kind == "operator_retry_on_resume"
            and payload.get("auto_retry_count") != retry_count
        ):
            return False
        if commitment_required and [
            retry_event["event_seq"] for retry_event, _member in retry_events
        ] != list(range(event_seq - retry_count, event_seq)):
            return False
        if commitment_required and kind == "operator_retry_on_resume":
            retry_authority = [
                {
                    "event_seq": retry_event["event_seq"],
                    "execution_id": retry_event["execution_id"],
                    "actor_id": retry_event["actor_id"],
                    "created_at": retry_event["created_at"],
                    "payload": member,
                }
                for retry_event, member in retry_events
            ]
            if payload.get("retry_authority_sha256") != (
                _status_retry_authority_digest(retry_authority)
            ):
                return False

    if receipt is None and "status_request_hash" not in payload:
        return not commitment_required

    columns = (
        ("scope_key", 512), ("project_id", 256), ("actor_id", 256),
        ("submission_key", 512), ("request_hash", 64), ("method", 16),
        ("path", 4096), ("execution_id", 256), ("status_code", 3),
        ("response_body_json", _MAX_AUTHORITY_RECEIPT_JSON_BYTES),
        ("response_meta_json", _MAX_AUTHORITY_RECEIPT_JSON_BYTES),
        ("created_at", 20),
    )
    stored_rows = [] if receipt is not None else conn.execute(
        f"SELECT {_apply_replay_storage_columns(*columns)} FROM receipts "
        "WHERE project_id = ? AND path = ? AND request_hash = ? "
        "ORDER BY rowid LIMIT 3",
        (project_id, path, expected_hash),
    ).fetchall()
    candidates: list[tuple[dict[str, Any], Any, Any]] = []
    if receipt is not None:
        candidates.append((
            {
                "scope_key": receipt.scope_key,
                "project_id": receipt.project_id,
                "actor_id": receipt.actor_id,
                "submission_key": receipt.submission_key,
                "request_hash": receipt.request_hash,
                "method": receipt.method,
                "path": receipt.path,
                "execution_id": receipt.execution_id,
                "status_code": receipt.status_code,
                "created_at": receipt.created_at,
            },
            receipt.response_body,
            receipt.response_meta,
        ))
    for stored in stored_rows:
        try:
            candidate = {
                name: _apply_replay_text(
                    stored,
                    name,
                    nullable=name == "execution_id",
                )
                for name in (
                    "scope_key", "project_id", "actor_id", "submission_key",
                    "request_hash", "method", "path", "execution_id",
                    "response_body_json", "response_meta_json", "created_at",
                )
            }
            candidate["status_code"] = _apply_replay_integer(
                stored, "status_code",
            )
            response_body = strict_json_loads(
                candidate.pop("response_body_json"),
            )
            response_meta = strict_json_loads(
                candidate.pop("response_meta_json"),
            )
            candidates.append((candidate, response_body, response_meta))
        except (
            RecursionError, TypeError, UnicodeError, ValueError,
            json.JSONDecodeError,
        ):
            continue

    matches = 0
    for candidate, response_body, response_meta in candidates:
        try:
            result = ProjectMeta.model_validate(response_body, strict=True)
            receipt_sha256 = receipt_authority_digest(
                **candidate,
                response_body=response_body,
                response_meta=response_meta,
            )
            receipt_at = _parse_timestamp(candidate["created_at"], "apply")
        except (
            HTTPException, RecursionError, TypeError, UnicodeError, ValueError,
            ValidationError, rfc8785.CanonicalizationError,
        ):
            continue
        expected_epoch = expected_previous_epoch + 1
        if (
            not _strict_equal(candidate, {
                "scope_key": f"project:{project_id}",
                "project_id": project_id,
                "actor_id": event["actor_id"],
                "submission_key": candidate["submission_key"],
                "request_hash": expected_hash,
                "method": "PUT",
                "path": path,
                "execution_id": None,
                "created_at": candidate["created_at"],
                "status_code": 200,
            })
            or type(candidate["submission_key"]) is not str
            or not candidate["submission_key"]
            or not _strict_equal(response_body, result.model_dump(mode="json"))
            or result.id != project_id
            or result.status != target_status
            or result.project_epoch != expected_epoch
            or type(response_meta) is not dict
            or set(response_meta) != {
                "project_epoch", "knowledge_revision", "planning_revision", "event_seq",
            }
            or any(
                type(response_meta.get(field)) is not int
                or not 0 <= response_meta[field] <= _IJSON_MAX_INTEGER
                for field in response_meta
            )
            or response_meta["project_epoch"] != expected_epoch
            or response_meta["event_seq"] != event_seq
            or (
                receipt_at != event_at
                if commitment_required
                else receipt_at < event_at
            )
            or (
                commitment_required
                and target_status == "active"
                and any(
                    retry_event["actor_id"] != candidate["actor_id"]
                    or retry_event["created_at"] != candidate["created_at"]
                    or member["knowledge_revision"]
                        != response_meta["knowledge_revision"]
                    or member["planning_revision"]
                        != response_meta["planning_revision"]
                    or member["resume_submission_key_sha256"] != hashlib.sha256(
                        candidate["submission_key"].encode("utf-8")
                    ).hexdigest()
                    for retry_event, member in retry_events
                )
            )
            or (
                "status_submission_key_sha256" in payload
                and hashlib.sha256(
                    candidate["submission_key"].encode("utf-8")
                ).hexdigest() != payload["status_submission_key_sha256"]
            )
            or (
                "status_receipt_sha256" in payload
                and receipt_sha256 != payload["status_receipt_sha256"]
            )
        ):
            continue
        matches += 1
    return matches == 1


def _validate_execute_project_stop_cancellation(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_project_epoch: int,
    claim_event_seq: int,
    terminal_event_seq: int,
    terminal_actor_id: str,
    terminal_created_at: str,
    live_event_seq: int,
) -> bool:
    """Bind an Execute cancellation to the exact Project Stop that caused it."""
    transitions = conn.execute(
        "SELECT event_seq, type, execution_id, actor_id, created_at, payload_json "
        "FROM events WHERE project_id = ? AND event_seq > ? AND event_seq <= ? "
        "AND type IN ('project.stopped', 'project.resumed', 'project.reopened') "
        "ORDER BY event_seq LIMIT 2",
        (project_id, terminal_event_seq, live_event_seq),
    ).fetchall()
    if not transitions:
        return False
    stopped = transitions[0]
    try:
        payload = strict_json_loads(stopped["payload_json"])
    except (RecursionError, TypeError, ValueError, json.JSONDecodeError):
        return False
    if (
        type(stopped["event_seq"]) is not int
        or type(stopped["actor_id"]) is not str
        or type(stopped["created_at"]) is not str
    ):
        return False
    return (
        claim_event_seq < terminal_event_seq < stopped["event_seq"] <= live_event_seq
        and stopped["type"] == "project.stopped"
        and stopped["execution_id"] is None
        and stopped["actor_id"] == terminal_actor_id
        and stopped["created_at"] == terminal_created_at
        and _validate_project_status_transition_receipt(
            conn,
            project_id=project_id,
            event=dict(stopped),
            payload=payload,
            target_status="stopped",
            expected_previous_epoch=execution_project_epoch,
        )
    )


def _has_completion_member_event_pair(
    conn: sqlite3.Connection, *, project_id: str, execution_id: str,
    cancellation_type: str, cancellation_seq: int, batch_start_seq: int,
) -> bool:
    rows = conn.execute(
        "SELECT type, execution_id, CASE WHEN typeof(event_seq)='integer' THEN event_seq END AS seq "
        "FROM events WHERE project_id = ? AND execution_id IN (?, CAST(? AS BLOB)) "
        "AND CAST(type AS TEXT) IN ('execution.claimed', 'decision.claimed', "
        "'execution.cancelled', 'decision.cancelled', 'execution.expired', 'decision.expired', "
        "'decision.released', 'decision.applied', 'decision.incomplete', 'step.finished') "
        "ORDER BY event_seq LIMIT 3",
        (project_id, execution_id, execution_id),
    ).fetchall()
    claim_type = "decision.claimed" if cancellation_type == "decision.cancelled" else "execution.claimed"
    return (
        len(rows) == 2
        and rows[0]["type"] == claim_type and rows[0]["execution_id"] == execution_id
        and rows[0]["seq"] is not None and 0 < rows[0]["seq"] < batch_start_seq
        and rows[1]["type"] == cancellation_type and rows[1]["execution_id"] == execution_id
        and rows[1]["seq"] == cancellation_seq
    )


def _valid_goal_completion_payload(payload: object) -> bool:
    if (
        type(payload) is not dict
        or set(payload) != {"action", "goal_id", "source_facts"}
        or payload["action"] != "complete"
        or type(payload["goal_id"]) is not str or not payload["goal_id"].strip()
    ):
        return False
    sources = payload["source_facts"]
    if type(sources) is not dict or set(sources) != {"total_count", "sample"}:
        return False
    count, sample = sources["total_count"], sources["sample"]
    return (
        type(count) is int and 1 <= count <= _IJSON_MAX_INTEGER
        and type(sample) is list and len(sample) == min(count, PLANNING_EVENT_ID_SAMPLE_LIMIT)
        and all(type(fact_id) is str and fact_id and fact_id == fact_id.strip() for fact_id in sample)
        and sample == sorted(set(sample))
    )


def _validate_execute_lifecycle_drift(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    frozen: Step,
    live: sqlite3.Row,
    live_project_epoch: int,
    live_knowledge_revision: int,
    live_planning_revision: int,
    live_event_seq: int,
    basis_knowledge_revision: int,
    basis_planning_revision: int,
    basis_event_seq: int,
    expected_execution_id: str | None = None,
) -> bool:
    """Recognize an exact post-freeze Execute claim followed by release/expiry."""
    event_columns = (
        ("execution_id", 256), ("event_seq", 16), ("actor_id", 256),
        ("created_at", 20), ("payload_json", _MAX_EXECUTE_EVENT_PAYLOAD_BYTES),
    )
    claims = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*event_columns)} FROM ("
        "SELECT ev.execution_id, ev.event_seq, ev.actor_id, ev.created_at, ev.payload_json "
        "FROM events ev JOIN executions ex "
        "ON ex.execution_id = ev.execution_id AND ex.project_id = ev.project_id "
        "WHERE ev.project_id = ? AND ex.step_id = ? AND ex.kind = 'execute' "
        "AND ev.type = 'execution.claimed' AND ev.event_seq <= ? "
        "AND (? IS NULL OR ev.execution_id = ?) "
        "ORDER BY ev.event_seq DESC LIMIT 1)",
        (
            project_id,
            step_id,
            live_event_seq,
            expected_execution_id,
            expected_execution_id,
        ),
    ).fetchall()
    if len(claims) != 1:
        return False
    try:
        claim = {
            name: _apply_replay_text(claims[0], name)
            for name in ("execution_id", "actor_id", "created_at", "payload_json")
        }
        claim["event_seq"] = _apply_replay_integer(claims[0], "event_seq")
        claim_payload = strict_json_loads(claim.pop("payload_json"))
    except (RecursionError, TypeError, UnicodeError, ValueError, json.JSONDecodeError):
        return False
    execution_id = claim["execution_id"]
    execution_columns = (
        ("worker", _MAX_SNAPSHOT_BYTES), ("project_epoch", 16),
        ("generation", 16), ("status", 16), ("finished_at", 20),
        ("revoked_at", 20), ("reason", 64),
        ("lease_expires_at", 20), ("cleanup_confirmed", 2),
    )
    executions = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*execution_columns)} FROM executions "
        "WHERE execution_id = ? AND project_id = ? AND step_id = ? LIMIT 2",
        (execution_id, project_id, step_id),
    ).fetchall()
    if len(executions) != 1:
        return False
    try:
        stored = executions[0]
        worker = _apply_replay_text(stored, "worker")
        execution_project_epoch = _apply_replay_integer(stored, "project_epoch")
        generation = _apply_replay_integer(stored, "generation")
        status = _apply_replay_text(stored, "status")
        finished_at = _apply_replay_text(stored, "finished_at")
        revoked_at = _apply_replay_text(stored, "revoked_at")
        reason = _apply_replay_text(stored, "reason")
        lease_expires_at = _apply_replay_text(stored, "lease_expires_at")
        cleanup_confirmed = _apply_replay_integer(stored, "cleanup_confirmed")
    except (TypeError, UnicodeError, ValueError):
        return False
    if (
        status not in {"cancelled", "expired"}
        or finished_at != revoked_at
        or (
            status == "cancelled"
            and reason not in {"dispatcher_release", "project_completed", "project_stopped"}
        )
        or (status == "expired" and reason != "lease_expired")
        or cleanup_confirmed not in {0, 1}
        or not 0 <= execution_project_epoch <= live_project_epoch
        or type(claim_payload) is not dict
        or claim_payload.get("step_id") != step_id
        or claim_payload.get("worker") != worker
        or set(claim_payload) not in (
            {"step_id", "worker"}, {"step_id", "worker", "authority_sha256"},
        )
        or live["worker"] is not None
        or live["active_execution_id"] is not None
        or live["last_heartbeat_at"] is not None
        or type(live["generation"]) is not int
        or live["generation"] != generation + 1
        or live["reconciliation_required"] != 1
    ):
        return False
    claimed_live = dict(live)
    claimed_live.update({
        "worker": worker, "active_execution_id": execution_id,
        "generation": generation, "last_heartbeat_at": claim["created_at"],
    })
    if not _validate_live_execute_claim(
        conn,
        project_id=project_id,
        step_id=step_id,
        frozen=frozen,
        live=claimed_live,
        live_project_epoch=live_project_epoch,
        live_knowledge_revision=live_knowledge_revision,
        live_planning_revision=live_planning_revision,
        live_event_seq=live_event_seq,
        basis_knowledge_revision=basis_knowledge_revision,
        basis_planning_revision=basis_planning_revision,
        basis_event_seq=basis_event_seq,
        claimed_after_basis=claim["event_seq"] > basis_event_seq,
        allowed_statuses=frozenset({status}),
        expected_revoked_at=revoked_at,
    ):
        return False
    terminal_type = "execution.cancelled" if status == "cancelled" else "execution.expired"
    terminal_columns = (
        ("event_seq", 16), ("actor_id", 256), ("created_at", 20),
        ("payload_json", _MAX_EXECUTE_EVENT_PAYLOAD_BYTES),
    )
    terminal_rows = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*terminal_columns)} FROM events "
        "WHERE project_id = ? AND execution_id = ? AND type = ? ORDER BY event_seq LIMIT 2",
        (project_id, execution_id, terminal_type),
    ).fetchall()
    if len(terminal_rows) != 1:
        return False
    try:
        terminal = {
            name: _apply_replay_text(terminal_rows[0], name)
            for name in ("actor_id", "created_at", "payload_json")
        }
        terminal["event_seq"] = _apply_replay_integer(terminal_rows[0], "event_seq")
        terminal_payload = strict_json_loads(terminal.pop("payload_json"))
    except (RecursionError, TypeError, UnicodeError, ValueError, json.JSONDecodeError):
        return False
    release_commitment_valid = True
    release_paths = (
        f"/projects/{project_id}/steps/{step_id}/release",
        f"/projects/{project_id}/intents/{step_id}/release",
    )
    release_receipts = conn.execute(
        "SELECT * FROM receipts WHERE execution_id = ? AND path IN (?, ?) ORDER BY rowid",
        (execution_id, *release_paths),
    ).fetchall()
    if status == "cancelled" and reason == "dispatcher_release":
        release_commitment_valid = len(release_receipts) == 1
        if release_commitment_valid:
            try:
                stored_release = release_receipts[0]
                release_receipt = load_receipt(
                    conn,
                    scope_key=stored_release["scope_key"],
                    actor_id=stored_release["actor_id"],
                    submission_key=stored_release["submission_key"],
                    request_hash=stored_release["request_hash"],
                    strict_stored_json=True,
                )
                if release_receipt is None:
                    raise ValueError("release receipt is missing")
                from cairn.server.routers.steps import validate_execute_release_commitment
                validate_execute_release_commitment(
                    conn,
                    receipt=release_receipt,
                    project_id=project_id,
                    step_id=step_id,
                    execution_id=execution_id,
                    actor_id=claim["actor_id"],
                    worker=worker,
                    project_epoch=execution_project_epoch,
                    generation=generation,
                    frozen_step=frozen,
                    basis_knowledge_revision=basis_knowledge_revision,
                    basis_planning_revision=basis_planning_revision,
                    basis_event_seq=basis_event_seq,
                    max_knowledge_revision=live_knowledge_revision,
                    max_planning_revision=live_planning_revision,
                    max_event_seq=live_event_seq,
                )
            except (
                HTTPException, IdempotencyConflict, KeyError, RecursionError,
                ReceiptStorageError, TypeError, UnicodeError, ValueError,
                ValidationError, json.JSONDecodeError,
                rfc8785.CanonicalizationError,
            ):
                release_commitment_valid = False
    elif release_receipts:
        release_commitment_valid = False
    stop_commitment_valid = (
        reason != "project_stopped"
        or _validate_execute_project_stop_cancellation(
            conn,
            project_id=project_id,
            execution_project_epoch=execution_project_epoch,
            claim_event_seq=claim["event_seq"],
            terminal_event_seq=terminal["event_seq"],
            terminal_actor_id=terminal["actor_id"],
            terminal_created_at=terminal["created_at"],
            live_event_seq=live_event_seq,
        )
    )
    if reason == "project_completed":
        completion_columns = (
            ("event_seq", 16), ("type", 64), ("execution_id", 256), ("actor_id", 256),
            ("created_at", 20), ("payload_json", MAX_PLANNING_EVENT_PAYLOAD_BYTES),
        )
        following_events = conn.execute(
            f"SELECT {_apply_replay_storage_columns(*completion_columns)} FROM events "
            "WHERE project_id = ? AND event_seq > ? AND event_seq <= ? ORDER BY event_seq",
            (project_id, terminal["event_seq"], live_event_seq),
        )
        # Complete records its Goal immediately after the contiguous cancellation
        # batch. Do not skip a missing or malformed event to find another completion.
        expected_seq = terminal["event_seq"] + 1
        seen_execution_ids = {execution_id}
        if not _has_completion_member_event_pair(
            conn, project_id=project_id, execution_id=execution_id, cancellation_type=terminal_type,
            cancellation_seq=terminal["event_seq"], batch_start_seq=terminal["event_seq"],
        ):
            return False
        try:
            for event in following_events:
                if (
                    _apply_replay_integer(event, "event_seq") != expected_seq
                    or _apply_replay_text(event, "actor_id") != terminal["actor_id"]
                    or _apply_replay_text(event, "created_at") != finished_at
                ):
                    return False
                event_type = _apply_replay_text(event, "type")
                event_execution_id = _apply_replay_text(event, "execution_id", nullable=True)
                if event_type not in {"execution.cancelled", "decision.cancelled"}:
                    break
                member = strict_json_loads(_apply_replay_text(event, "payload_json"))
                if not event_execution_id or event_execution_id in seen_execution_ids:
                    return False
                kind = "decide" if event_type == "decision.cancelled" else "execute"
                member_step = None
                expected_payload = {"reason": "project_completed"}
                if kind == "execute":
                    member_step = member.get("step_id") if type(member) is dict else None
                    if type(member_step) is not str or not member_step:
                        return False
                    expected_payload["step_id"] = member_step
                if member != expected_payload or conn.execute(
                    "SELECT 1 FROM executions WHERE project_id = ? AND execution_id = ? "
                    "AND kind = ? AND step_id IS ? AND status = 'cancelled' AND reason = 'project_completed' "
                    "AND finished_at = ? AND revoked_at = ?",
                    (project_id, event_execution_id, kind, member_step, finished_at, finished_at),
                ).fetchone() is None:
                    return False
                if not _has_completion_member_event_pair(
                    conn, project_id=project_id, execution_id=event_execution_id, cancellation_type=event_type,
                    cancellation_seq=expected_seq, batch_start_seq=terminal["event_seq"],
                ):
                    return False
                seen_execution_ids.add(event_execution_id)
                expected_seq += 1
            else:
                return False
            if event_type != "goal.completed" or event_execution_id is not None:
                return False
            completed_payload = strict_json_loads(_apply_replay_text(event, "payload_json"))
        except (RecursionError, TypeError, UnicodeError, ValueError, json.JSONDecodeError):
            return False
        if (
            not claim["event_seq"] < terminal["event_seq"] < expected_seq <= live_event_seq
            or live_project_epoch <= execution_project_epoch
            or not _valid_goal_completion_payload(completed_payload)
        ):
            return False
    terminal_payload_valid = (
        type(terminal_payload) is dict
        and terminal_payload.get("step_id") == step_id
        and terminal_payload.get("reason") == reason
        and (
            set(terminal_payload) == {"step_id", "reason"}
            or (
                reason == "dispatcher_release"
                and set(terminal_payload) == {
                    "step_id", "reason", "authority_sha256",
                    "knowledge_revision", "planning_revision",
                }
            )
        )
    )
    return (
        release_commitment_valid
        and stop_commitment_valid
        and claim["event_seq"] < terminal["event_seq"] <= live_event_seq
        and terminal["created_at"] == finished_at
        and (
            status != "expired"
            or _parse_timestamp(terminal["created_at"], "apply")
            >= _parse_timestamp(lease_expires_at, "apply")
        )
        and (
            reason in {"project_completed", "project_stopped"}
            or terminal["actor_id"] == (
                claim["actor_id"] if status == "cancelled" else "system:lease-expiry"
            )
        )
        and terminal_payload_valid
    )


def _validate_finished_execute_successor(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    frozen: Step,
    live: sqlite3.Row,
    reconciliation_event_seq: int,
    reconciled_generation: int,
    live_project_epoch: int,
    live_knowledge_revision: int,
    live_planning_revision: int,
    live_event_seq: int,
    basis_knowledge_revision: int,
    basis_planning_revision: int,
    basis_event_seq: int,
) -> bool:
    if (
        live["to_fact_id"] is None
        or live["concluded_at"] is None
        or live["abandoned"] != 0
        or live["reconciliation_required"] != 0
        or type(live["worker"]) is not str
        or not live["worker"]
        or live["active_execution_id"] is not None
        or live["last_heartbeat_at"] != live["concluded_at"]
        or live["generation"] != reconciled_generation + 1
    ):
        return False
    finish_rows = conn.execute(
        "SELECT event_seq, execution_id, actor_id, created_at, payload_json "
        "FROM events WHERE project_id = ? AND type = 'step.finished' "
        "AND event_seq > ? AND event_seq <= ? ORDER BY event_seq",
        (project_id, reconciliation_event_seq, live_event_seq),
    ).fetchall()
    finish_matches: list[tuple[sqlite3.Row, dict[str, Any]]] = []
    for finish_event in finish_rows:
        try:
            payload = strict_json_loads(finish_event["payload_json"])
        except (RecursionError, TypeError, ValueError, json.JSONDecodeError):
            return False
        if (
            type(payload) is dict
            and payload.get("step_id") == step_id
            and payload.get("fact_id") == live["to_fact_id"]
        ):
            finish_matches.append((finish_event, payload))
    if len(finish_matches) != 1:
        return False
    finish_event, finish_payload = finish_matches[0]
    execution_id = finish_event["execution_id"]
    if type(execution_id) is not str or not execution_id:
        return False
    successor_rows = conn.execute(
        "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
        "AND step_id = ? AND kind = 'execute' LIMIT 2",
        (execution_id, project_id, step_id),
    ).fetchall()
    claim_rows = conn.execute(
        "SELECT event_seq, created_at FROM events WHERE project_id = ? "
        "AND execution_id = ? AND type = 'execution.claimed' "
        "ORDER BY event_seq LIMIT 2",
        (project_id, execution_id),
    ).fetchall()
    if len(successor_rows) != 1 or len(claim_rows) != 1:
        return False
    successor = successor_rows[0]
    claim = claim_rows[0]
    if (
        type(claim["event_seq"]) is not int
        or type(claim["created_at"]) is not str
        or not reconciliation_event_seq < claim["event_seq"] < finish_event["event_seq"]
        or successor["worker"] != live["worker"]
        or successor["generation"] != reconciled_generation + 1
        or successor["status"] != "succeeded"
        or successor["finished_at"] != live["concluded_at"]
        or successor["revoked_at"] is not None
        or finish_event["actor_id"] != successor["owner_actor"]
        or finish_event["created_at"] != live["concluded_at"]
    ):
        return False
    claimed_live = dict(live)
    claimed_live.update({
        "to_fact_id": None,
        "concluded_at": None,
        "worker": successor["worker"],
        "active_execution_id": execution_id,
        "last_heartbeat_at": claim["created_at"],
        "generation": successor["generation"],
        "reconciliation_required": 0,
    })
    if not _validate_live_execute_claim(
        conn,
        project_id=project_id,
        step_id=step_id,
        frozen=frozen,
        live=claimed_live,
        live_project_epoch=live_project_epoch,
        live_knowledge_revision=live_knowledge_revision,
        live_planning_revision=live_planning_revision,
        live_event_seq=live_event_seq,
        basis_knowledge_revision=basis_knowledge_revision,
        basis_planning_revision=basis_planning_revision,
        basis_event_seq=basis_event_seq,
        claimed_after_basis=True,
        allowed_statuses=frozenset({"succeeded"}),
        expected_terminal_at=live["concluded_at"],
    ):
        return False

    finish_path = f"/projects/{project_id}/steps/{step_id}/finish"
    conclude_paths = (
        f"/projects/{project_id}/steps/{step_id}/conclude",
        f"/projects/{project_id}/intents/{step_id}/conclude",
    )
    receipt_rows = conn.execute(
        "SELECT * FROM receipts WHERE execution_id = ? AND path IN (?, ?, ?) "
        "ORDER BY rowid LIMIT 2",
        (execution_id, finish_path, *conclude_paths),
    ).fetchall()
    if len(receipt_rows) != 1:
        return False
    stored_receipt = receipt_rows[0]
    try:
        if stored_receipt["path"] == finish_path:
            submitted = FinishStepRequest(outcome_fact_id=live["to_fact_id"])
            expected_request_hash = canonical_request_hash(
                method="POST",
                path=finish_path,
                body=submitted.model_dump(mode="json"),
                identity={
                    "execution_id": execution_id,
                    "project_epoch": successor["project_epoch"],
                    "generation": successor["generation"],
                },
                expected_planning_revision=None,
            )
            if (
                type(finish_payload.get("request_hash")) is not str
                or type(finish_payload.get("submission_key_sha256")) is not str
                or stored_receipt["request_hash"] != expected_request_hash
                or finish_payload["request_hash"] != expected_request_hash
                or type(stored_receipt["submission_key"]) is not str
                or hashlib.sha256(
                    stored_receipt["submission_key"].encode("utf-8")
                ).hexdigest() != finish_payload["submission_key_sha256"]
            ):
                return False
            receipt = load_receipt(
                conn,
                scope_key=stored_receipt["scope_key"],
                actor_id=stored_receipt["actor_id"],
                submission_key=stored_receipt["submission_key"],
                request_hash=expected_request_hash,
                strict_stored_json=True,
            )
            if receipt is None:
                return False
            from cairn.server.executions import _validate_finish_replay
            replay = _validate_finish_replay(
                conn,
                receipt=receipt,
                execution=successor,
                submitted=submitted,
                project_id=project_id,
                step_id=step_id,
                actor_id=successor["owner_actor"],
                submission_key=stored_receipt["submission_key"],
                request_hash=expected_request_hash,
                path=finish_path,
            )
            return replay.replayed and replay.value.id == step_id

        conclude_path = stored_receipt["path"]
        if conclude_path not in conclude_paths:
            return False
        expected_request_hash = stored_receipt["request_hash"]
        if type(expected_request_hash) is not str or not expected_request_hash:
            return False
        receipt = load_receipt(
            conn,
            scope_key=stored_receipt["scope_key"],
            actor_id=stored_receipt["actor_id"],
            submission_key=stored_receipt["submission_key"],
            request_hash=expected_request_hash,
            strict_stored_json=True,
        )
        if receipt is None:
            return False
        from cairn.server.routers.steps import validate_execute_conclude_commitment
        result = validate_execute_conclude_commitment(
            conn,
            receipt=receipt,
            execution=successor,
            submitted=None,
            project_id=project_id,
            step_id=step_id,
            actor_id=successor["owner_actor"],
            submission_key=stored_receipt["submission_key"],
            request_hash=expected_request_hash,
            path=conclude_path,
            max_knowledge_revision=live_knowledge_revision,
            max_planning_revision=live_planning_revision,
            max_event_seq=live_event_seq,
            allow_unreconstructible_legacy_finding_fact_id_for_historical_apply=True,
        )
        return (
            result.fact is not None
            and result.fact.id == live["to_fact_id"]
            and result.step is not None
            and result.step.id == step_id
        )
    except (
        HTTPException, IdempotencyConflict, KeyError, RecursionError,
        ReceiptStorageError, TypeError, UnicodeError, ValueError,
        ValidationError, json.JSONDecodeError, rfc8785.CanonicalizationError,
    ):
        return False


@dataclass(frozen=True, slots=True)
class _BasisFencedExecute:
    execution_id: str
    generation: int
    claim_event_seq: int
    terminal_event_seq: int


def _basis_fenced_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    basis_event_seq: int,
) -> _BasisFencedExecute | None:
    claims = conn.execute(
        "SELECT ex.execution_id, ex.generation, ex.status, claim.event_seq "
        "AS claim_event_seq FROM events claim JOIN executions ex "
        "ON ex.project_id = claim.project_id AND ex.execution_id = claim.execution_id "
        "WHERE claim.project_id = ? AND claim.type = 'execution.claimed' "
        "AND claim.event_seq <= ? AND ex.kind = 'execute' AND ex.step_id = ? "
        "ORDER BY claim.event_seq DESC LIMIT 2",
        (project_id, basis_event_seq, step_id),
    ).fetchall()
    if not claims:
        return None
    claim = claims[0]
    execution_id = claim["execution_id"]
    generation = claim["generation"]
    claim_event_seq = claim["claim_event_seq"]
    if (
        type(execution_id) is not str
        or not execution_id
        or type(generation) is not int
        or not 1 <= generation <= _IJSON_MAX_INTEGER
        or type(claim_event_seq) is not int
        or not 1 <= claim_event_seq <= basis_event_seq
        or claim["status"] not in {"cancelled", "expired"}
    ):
        return None
    duplicate_claim = conn.execute(
        "SELECT COUNT(*) FROM events WHERE project_id = ? AND execution_id = ? "
        "AND type = 'execution.claimed' AND event_seq <= ?",
        (project_id, execution_id, basis_event_seq),
    ).fetchone()
    terminal_rows = conn.execute(
        "SELECT event_seq, type FROM events WHERE project_id = ? "
        "AND execution_id = ? AND type IN ('execution.cancelled', 'execution.expired') "
        "AND event_seq <= ? ORDER BY event_seq LIMIT 2",
        (project_id, execution_id, basis_event_seq),
    ).fetchall()
    expected_terminal_type = (
        "execution.cancelled" if claim["status"] == "cancelled" else "execution.expired"
    )
    if (
        duplicate_claim is None
        or duplicate_claim[0] != 1
        or len(terminal_rows) != 1
        or terminal_rows[0]["type"] != expected_terminal_type
        or type(terminal_rows[0]["event_seq"]) is not int
        or not claim_event_seq < terminal_rows[0]["event_seq"] <= basis_event_seq
        or conn.execute(
            "SELECT 1 FROM facts WHERE project_id = ? AND producer_execution_id = ? "
            "LIMIT 1",
            (project_id, execution_id),
        ).fetchone() is not None
    ):
        return None
    return _BasisFencedExecute(
        execution_id=execution_id,
        generation=generation,
        claim_event_seq=claim_event_seq,
        terminal_event_seq=terminal_rows[0]["event_seq"],
    )


def _validate_frozen_reconciliation_transition(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    frozen: Step,
    live: sqlite3.Row,
    live_project_epoch: int,
    live_knowledge_revision: int,
    live_planning_revision: int,
    live_event_seq: int,
    basis_knowledge_revision: int,
    basis_planning_revision: int,
    basis_event_seq: int,
    reconciliation_event_seq: int | None = None,
    expected_execution_id: str | None = None,
) -> bool:
    """Recognize exact post-freeze retry-safe quarantine dispositions in order."""
    if frozen.abandoned:
        return False
    anchor = None
    if reconciliation_event_seq is None:
        anchor = _basis_fenced_execute(
            conn,
            project_id=project_id,
            step_id=step_id,
            basis_event_seq=basis_event_seq,
        )
        if anchor is None:
            return False
    event_rows = conn.execute(
        "SELECT event_seq, execution_id, actor_id, created_at, payload_json "
        "FROM events WHERE project_id = ? AND type = 'step.reconciled' "
        "AND event_seq > ? AND event_seq <= ? "
        "AND (? IS NULL OR event_seq = ?) ORDER BY event_seq",
        (
            project_id,
            basis_event_seq,
            live_event_seq,
            reconciliation_event_seq,
            reconciliation_event_seq,
        ),
    ).fetchall()
    matches: list[tuple[sqlite3.Row, dict[str, Any]]] = []
    for event in event_rows:
        try:
            payload = strict_json_loads(event["payload_json"])
        except (RecursionError, TypeError, ValueError, json.JSONDecodeError):
            return False
        execution_steps = conn.execute(
            "SELECT step_id FROM executions WHERE project_id = ? "
            "AND execution_id = ? AND kind = 'execute' LIMIT 2",
            (project_id, event["execution_id"]),
        ).fetchall()
        payload_matches = type(payload) is dict and payload.get("step_id") == step_id
        execution_matches = (
            len(execution_steps) == 1
            and execution_steps[0]["step_id"] == step_id
        )
        if payload_matches or execution_matches:
            if type(payload) is not dict:
                return False
            matches.append((event, payload))
    if reconciliation_event_seq is None:
        if not matches or anchor is None:
            return False
        if (
            matches[0][1].get("execution_id") != anchor.execution_id
            or matches[0][1].get("generation") != anchor.generation + 2
        ):
            return False
    if reconciliation_event_seq is None and len(matches) > 1:
        previous_event_seq: int | None = None
        previous_reconciled_generation: int | None = None
        for cycle_event, cycle_payload in matches:
            cycle_execution_id = cycle_payload.get("execution_id")
            cycle_generation = cycle_payload.get("generation")
            if (
                type(cycle_event["event_seq"]) is not int
                or type(cycle_execution_id) is not str
                or not cycle_execution_id
                or type(cycle_generation) is not int
            ):
                return False
            cycle_execution_rows = conn.execute(
                "SELECT generation FROM executions WHERE execution_id = ? "
                "AND project_id = ? AND step_id = ? AND kind = 'execute' LIMIT 2",
                (cycle_execution_id, project_id, step_id),
            ).fetchall()
            same_generation_rows: list[sqlite3.Row] = []
            if (
                len(cycle_execution_rows) == 1
                and type(cycle_execution_rows[0]["generation"]) is int
            ):
                same_generation_rows = conn.execute(
                    "SELECT execution_id FROM executions WHERE project_id = ? "
                    "AND step_id = ? AND kind = 'execute' AND generation = ? LIMIT 2",
                    (project_id, step_id, cycle_execution_rows[0]["generation"]),
                ).fetchall()
            cycle_claim_rows = conn.execute(
                "SELECT event_seq FROM events WHERE project_id = ? "
                "AND execution_id = ? AND type = 'execution.claimed' "
                "ORDER BY event_seq LIMIT 2",
                (project_id, cycle_execution_id),
            ).fetchall()
            if (
                len(cycle_execution_rows) != 1
                or type(cycle_execution_rows[0]["generation"]) is not int
                or len(same_generation_rows) != 1
                or same_generation_rows[0]["execution_id"] != cycle_execution_id
                or len(cycle_claim_rows) != 1
                or type(cycle_claim_rows[0]["event_seq"]) is not int
                or cycle_claim_rows[0]["event_seq"] >= cycle_event["event_seq"]
                or (
                    previous_event_seq is not None
                    and cycle_claim_rows[0]["event_seq"] <= previous_event_seq
                )
                or (
                    previous_reconciled_generation is not None
                    and cycle_execution_rows[0]["generation"]
                        != previous_reconciled_generation + 1
                )
                or cycle_generation != cycle_execution_rows[0]["generation"] + 2
            ):
                return False
            cycle_live = dict(live)
            cycle_live.update({
                "to_fact_id": None,
                "concluded_at": None,
                "abandoned": 0,
                "worker": None,
                "active_execution_id": None,
                "last_heartbeat_at": None,
                "generation": cycle_generation,
                "reconciliation_required": 0,
            })
            if not _validate_frozen_reconciliation_transition(
                conn,
                project_id=project_id,
                step_id=step_id,
                frozen=frozen,
                live=cycle_live,
                live_project_epoch=live_project_epoch,
                live_knowledge_revision=live_knowledge_revision,
                live_planning_revision=live_planning_revision,
                live_event_seq=live_event_seq,
                basis_knowledge_revision=basis_knowledge_revision,
                basis_planning_revision=basis_planning_revision,
                basis_event_seq=basis_event_seq,
                reconciliation_event_seq=cycle_event["event_seq"],
                expected_execution_id=cycle_execution_id,
            ):
                return False
            previous_event_seq = cycle_event["event_seq"]
            previous_reconciled_generation = cycle_generation
        return _validate_frozen_reconciliation_transition(
            conn,
            project_id=project_id,
            step_id=step_id,
            frozen=frozen,
            live=live,
            live_project_epoch=live_project_epoch,
            live_knowledge_revision=live_knowledge_revision,
            live_planning_revision=live_planning_revision,
            live_event_seq=live_event_seq,
            basis_knowledge_revision=basis_knowledge_revision,
            basis_planning_revision=basis_planning_revision,
            basis_event_seq=basis_event_seq,
            reconciliation_event_seq=matches[-1][0]["event_seq"],
            expected_execution_id=matches[-1][1]["execution_id"],
        )
    if len(matches) != 1:
        return False
    event, payload = matches[0]
    execution_id = payload.get("execution_id")
    if (
        type(event["event_seq"]) is not int
        or type(event["created_at"]) is not str
        or type(event["actor_id"]) is not str
        or type(execution_id) is not str
        or not execution_id
        or (expected_execution_id is not None and execution_id != expected_execution_id)
        or event["execution_id"] != execution_id
        or payload.get("step_id") != step_id
        or payload.get("disposition") != "retry_safe"
        or type(payload.get("generation")) is not int
    ):
        return False
    execution_rows = conn.execute(
        "SELECT project_epoch, generation, status FROM executions "
        "WHERE execution_id = ? AND project_id = ? AND step_id = ? "
        "AND kind = 'execute' LIMIT 2",
        (execution_id, project_id, step_id),
    ).fetchall()
    if len(execution_rows) != 1:
        return False
    execution = execution_rows[0]
    if (
        type(execution["project_epoch"]) is not int
        or type(execution["generation"]) is not int
        or execution["status"] not in {"cancelled", "expired"}
        or execution["generation"] + 2 != payload["generation"]
        or not 0 <= execution["project_epoch"] <= live_project_epoch
        or conn.execute(
            "SELECT 1 FROM facts WHERE project_id = ? "
            "AND producer_execution_id = ? LIMIT 1",
            (project_id, execution_id),
        ).fetchone() is not None
    ):
        return False

    hash_fields: tuple[str, ...]
    if payload.get("source") == "operator_resume":
        expected_keys = {
            "disposition", "execution_id", "generation", "historical_generation",
            "historical_project_epoch", "interruption_policy", "knowledge_revision",
            "planning_revision", "resume_request_hash",
            "resume_submission_key_sha256", "source", "step_id", "stopped_epoch",
        }
        hash_fields = ("resume_request_hash", "resume_submission_key_sha256")
        envelope_sound = (
            set(payload) == expected_keys
            and payload.get("interruption_policy") == "operator_retry_on_resume"
            and payload.get("historical_generation") == execution["generation"]
            and payload.get("historical_project_epoch") == execution["project_epoch"]
            and type(payload.get("stopped_epoch")) is int
            and execution["project_epoch"] <= payload["stopped_epoch"] <= live_project_epoch
            and (
                event["actor_id"] == "service:dispatcher"
                or (
                    event["actor_id"].startswith("user:")
                    and len(event["actor_id"]) > len("user:")
                )
            )
        )
    else:
        expected_keys = {
            "disposition", "event_seq", "execution_id", "generation",
            "knowledge_revision", "note_sha256", "planning_revision", "project_epoch",
            "request_hash", "step_id", "submission_key_sha256",
        }
        hash_fields = ("note_sha256", "request_hash", "submission_key_sha256")
        envelope_sound = (
            set(payload) == expected_keys
            and payload.get("event_seq") == event["event_seq"]
            and type(payload.get("project_epoch")) is int
            and execution["project_epoch"] <= payload["project_epoch"] <= live_project_epoch
            and (
                event["actor_id"] == "service:dispatcher"
                or (
                    event["actor_id"].startswith("user:")
                    and len(event["actor_id"]) > len("user:")
                )
            )
        )
    if (
        not envelope_sound
        or type(payload.get("knowledge_revision")) is not int
        or type(payload.get("planning_revision")) is not int
        or not basis_knowledge_revision <= payload["knowledge_revision"] <= live_knowledge_revision
        or not basis_planning_revision <= payload["planning_revision"] <= live_planning_revision
        or any(
            type(payload.get(field)) is not str
            or len(payload[field]) != 64
            or any(character not in "0123456789abcdef" for character in payload[field])
            for field in hash_fields
        )
    ):
        return False

    auto_resume = payload.get("source") == "operator_resume"
    receipt_paths = (
        (f"/projects/{project_id}/status",)
        if auto_resume else (
            f"/projects/{project_id}/steps/{step_id}/reconcile",
            f"/projects/{project_id}/steps/{step_id}/retry-approval",
        )
    )
    placeholders = ",".join("?" for _ in receipt_paths)
    receipt_rows = conn.execute(
        "SELECT actor_id, submission_key, request_hash FROM receipts "
        f"WHERE project_id = ? AND path IN ({placeholders}) ORDER BY rowid",
        (project_id, *receipt_paths),
    ).fetchall()
    expected_request_hash = (
        payload["resume_request_hash"] if auto_resume else payload["request_hash"]
    )
    expected_submission_sha256 = (
        payload["resume_submission_key_sha256"]
        if auto_resume else payload["submission_key_sha256"]
    )
    receipt_candidates = [
        row for row in receipt_rows
        if type(row["actor_id"]) is str
        and row["actor_id"] == event["actor_id"]
        and type(row["submission_key"]) is str
        and hashlib.sha256(row["submission_key"].encode("utf-8")).hexdigest()
            == expected_submission_sha256
        and type(row["request_hash"]) is str
        and row["request_hash"] == expected_request_hash
    ]
    if len(receipt_candidates) != 1:
        return False
    candidate = receipt_candidates[0]
    try:
        receipt = load_receipt(
            conn,
            scope_key=f"project:{project_id}",
            actor_id=event["actor_id"],
            submission_key=candidate["submission_key"],
            request_hash=expected_request_hash,
            strict_stored_json=True,
        )
        if receipt is None:
            return False
        if auto_resume:
            receipt_result = ProjectMeta.model_validate(receipt.response_body, strict=True)
            expected_method = "PUT"
            expected_execution_id = None
            metadata_keys = {
                "project_epoch", "knowledge_revision", "planning_revision", "event_seq",
            }
            receipt_sound = (
                _strict_equal(
                    receipt.response_body,
                    receipt_result.model_dump(mode="json"),
                )
                and type(receipt.response_meta) is dict
                and set(receipt.response_meta) == metadata_keys
                and all(
                    type(receipt.response_meta.get(key)) is int
                    for key in metadata_keys
                )
                and receipt_result.id == project_id
                and receipt_result.status == "active"
                and receipt_result.project_epoch == payload["stopped_epoch"] + 1
                and receipt.response_meta["project_epoch"] == receipt_result.project_epoch
                and receipt.response_meta["knowledge_revision"]
                    == payload["knowledge_revision"]
                and receipt.response_meta["planning_revision"]
                    == payload["planning_revision"]
                and receipt.response_meta["event_seq"] >= event["event_seq"]
                and _parse_timestamp(receipt.created_at, "apply")
                    >= _parse_timestamp(event["created_at"], "apply")
            )
        else:
            receipt_result = ReconcileStepResponse.model_validate(
                receipt.response_body, strict=True,
            )
            expected_method = "POST"
            expected_execution_id = execution_id
            metadata_keys = {
                "execution_id", "historical_project_epoch", "historical_generation",
                "project_epoch", "generation", "knowledge_revision",
                "planning_revision", "event_seq",
            }
            receipt_sound = (
                _strict_equal(
                    receipt.response_body,
                    receipt_result.model_dump(mode="json"),
                )
                and type(receipt.response_meta) is dict
                and set(receipt.response_meta) == metadata_keys
                and all(
                    type(receipt.response_meta.get(key)) is int
                    for key in metadata_keys - {"execution_id"}
                )
                and receipt.response_meta.get("execution_id") == execution_id
                and receipt_result.project_id == project_id
                and receipt_result.step_id == step_id
                and receipt_result.execution_id == execution_id
                and receipt_result.disposition == "retry_safe"
                and receipt_result.generation == payload["generation"]
                and receipt_result.event_seq == event["event_seq"]
                and receipt.response_meta["historical_project_epoch"]
                    == execution["project_epoch"]
                and receipt.response_meta["historical_generation"]
                    == execution["generation"]
                and receipt.response_meta["project_epoch"] == payload["project_epoch"]
                and receipt.response_meta["generation"] == payload["generation"]
                and receipt.response_meta["knowledge_revision"]
                    == payload["knowledge_revision"]
                and receipt.response_meta["planning_revision"]
                    == payload["planning_revision"]
                and receipt.response_meta["event_seq"] == event["event_seq"]
                and receipt.created_at == event["created_at"]
                and _parse_timestamp(receipt.created_at, "apply")
                    == _parse_timestamp(event["created_at"], "apply")
            )
        receipt_sound = (
            receipt_sound
            and receipt.scope_key == f"project:{project_id}"
            and receipt.project_id == project_id
            and receipt.actor_id == event["actor_id"]
            and receipt.submission_key == candidate["submission_key"]
            and receipt.request_hash == expected_request_hash
            and receipt.method == expected_method
            and receipt.path in receipt_paths
            and receipt.execution_id == expected_execution_id
            and type(receipt.status_code) is int
            and receipt.status_code == 200
        )
    except (
        HTTPException, IdempotencyConflict, KeyError, RecursionError,
        ReceiptStorageError, TypeError, UnicodeError, ValueError, ValidationError,
        json.JSONDecodeError,
    ):
        receipt_sound = False
    if not receipt_sound:
        return False

    terminal_type = (
        "execution.cancelled" if execution["status"] == "cancelled"
        else "execution.expired"
    )
    terminal_rows = conn.execute(
        "SELECT event_seq, created_at FROM events WHERE project_id = ? "
        "AND execution_id = ? AND type = ? ORDER BY event_seq LIMIT 2",
        (project_id, execution_id, terminal_type),
    ).fetchall()
    try:
        follows_terminal = (
            len(terminal_rows) == 1
            and type(terminal_rows[0]["event_seq"]) is int
            and type(terminal_rows[0]["created_at"]) is str
            and event["event_seq"] > terminal_rows[0]["event_seq"]
            and _parse_timestamp(event["created_at"], "apply")
                >= _parse_timestamp(terminal_rows[0]["created_at"], "apply")
        )
    except (HTTPException, TypeError, ValueError):
        follows_terminal = False
    pre_reconciliation_live = dict(live)
    pre_reconciliation_live.update({
        "to_fact_id": None,
        "concluded_at": None,
        "abandoned": 0,
        "worker": None,
        "active_execution_id": None,
        "last_heartbeat_at": None,
        "generation": execution["generation"] + 1,
        "reconciliation_required": 1,
    })
    original_lifecycle_sound = _validate_execute_lifecycle_drift(
        conn,
        project_id=project_id,
        step_id=step_id,
        frozen=frozen,
        live=pre_reconciliation_live,
        live_project_epoch=live_project_epoch,
        live_knowledge_revision=live_knowledge_revision,
        live_planning_revision=live_planning_revision,
        live_event_seq=live_event_seq,
        basis_knowledge_revision=basis_knowledge_revision,
        basis_planning_revision=basis_planning_revision,
        basis_event_seq=basis_event_seq,
        expected_execution_id=execution_id,
    )
    if not follows_terminal or not original_lifecycle_sound:
        return False

    reconciled_generation = payload["generation"]
    stable_open_shape = (
        live["to_fact_id"] is None
        and live["concluded_at"] is None
        and live["abandoned"] == 0
        and type(live["generation"]) is int
    )
    exact_reconciled_state = (
        stable_open_shape
        and live["generation"] == reconciled_generation
        and live["reconciliation_required"] == 0
        and live["worker"] is None
        and live["active_execution_id"] is None
        and live["last_heartbeat_at"] is None
    )
    active_successor = (
        stable_open_shape
        and live["generation"] == reconciled_generation + 1
        and live["reconciliation_required"] == 0
        and _validate_live_execute_claim(
            conn,
            project_id=project_id,
            step_id=step_id,
            frozen=frozen,
            live=live,
            live_project_epoch=live_project_epoch,
            live_knowledge_revision=live_knowledge_revision,
            live_planning_revision=live_planning_revision,
            live_event_seq=live_event_seq,
            basis_knowledge_revision=basis_knowledge_revision,
            basis_planning_revision=basis_planning_revision,
            basis_event_seq=basis_event_seq,
            claimed_after_basis=True,
        )
    )
    released_successor = (
        stable_open_shape
        and live["generation"] == reconciled_generation + 2
        and live["reconciliation_required"] == 1
        and live["worker"] is None
        and live["active_execution_id"] is None
        and live["last_heartbeat_at"] is None
        and _validate_execute_lifecycle_drift(
            conn,
            project_id=project_id,
            step_id=step_id,
            frozen=frozen,
            live=live,
            live_project_epoch=live_project_epoch,
            live_knowledge_revision=live_knowledge_revision,
            live_planning_revision=live_planning_revision,
            live_event_seq=live_event_seq,
            basis_knowledge_revision=basis_knowledge_revision,
            basis_planning_revision=basis_planning_revision,
            basis_event_seq=basis_event_seq,
        )
    )

    finished_successor = _validate_finished_execute_successor(
        conn,
        project_id=project_id,
        step_id=step_id,
        frozen=frozen,
        live=live,
        reconciliation_event_seq=event["event_seq"],
        reconciled_generation=reconciled_generation,
        live_project_epoch=live_project_epoch,
        live_knowledge_revision=live_knowledge_revision,
        live_planning_revision=live_planning_revision,
        live_event_seq=live_event_seq,
        basis_knowledge_revision=basis_knowledge_revision,
        basis_planning_revision=basis_planning_revision,
        basis_event_seq=basis_event_seq,
    )
    return (
        exact_reconciled_state
        or active_successor
        or released_successor
        or finished_successor
    )


def _validate_live_plan_references(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    snapshot: ProjectDetail,
    delta: PlanDeltaRequest,
    basis_knowledge_revision: int,
    basis_planning_revision: int,
    basis_event_seq: int,
    live_project_epoch: int,
    live_knowledge_revision: int,
    live_planning_revision: int,
    live_event_seq: int,
    quarantined_step_ids: set[str],
    applied: bool = False,
) -> str | None:
    """Validate frozen graph storage and return a deferred stale verdict."""
    facts = {fact.id for fact in snapshot.facts}
    goals = {goal.id: goal for goal in snapshot.goals}
    steps = {step.id: step for step in snapshot.steps}
    referenced_facts = {
        fact_id for proposed in delta.steps
        for fact_id in (*proposed.from_, *(proposed.test_condition_fact_ids or ()))
    }
    if delta.completion is not None:
        referenced_facts.update(delta.completion.from_)
    for fact_id in referenced_facts:
        rows = conn.execute(
            "SELECT id FROM facts WHERE project_id = ? AND id = ? LIMIT 2",
            (project_id, fact_id),
        ).fetchall()
        if fact_id not in facts or len(rows) != 1 or type(rows[0]["id"]) is not str:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Fact reference is unavailable")

    referenced_goals: set[str] = {
        proposed.goal_id for proposed in delta.steps if proposed.goal_id is not None
    }
    referenced_goals.update(
        change.parent_goal_id
        for change in delta.sub_goals
        if isinstance(change, PlanSubGoalCreate)
    )
    referenced_goals.update(
        change.id for change in delta.sub_goals if isinstance(change, PlanSubGoalDelete)
    )
    if delta.completion is not None:
        referenced_goals.add(delta.completion.goal_id)
    deleted_ids = {
        change.id for change in delta.sub_goals if isinstance(change, PlanSubGoalDelete)
    }
    goal_stale_messages: list[str] = []
    for goal_id in referenced_goals:
        rows = conn.execute(
            "SELECT id, status, parent_goal_id FROM goals "
            "WHERE project_id = ? AND id = ? LIMIT 2",
            (project_id, goal_id),
        ).fetchall()
        frozen = goals.get(goal_id)
        if applied and goal_id in deleted_ids:
            if frozen is None or rows:
                raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A deleted frozen Goal survived unexpectedly")
            continue
        expected_status = (
            "completed"
            if applied and delta.completion is not None and goal_id == delta.completion.goal_id
            else "active"
        )
        if frozen is None:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Goal reference is unavailable")
        if not applied and live_planning_revision > basis_planning_revision and (
            len(rows) == 0 or (len(rows) == 1 and rows[0]["status"] == "completed")
        ):
            event_type = "goal.deleted" if not rows else "goal.completed"
            expected_action = "delete" if not rows else "complete"
            lifecycle_rows = conn.execute(
                "SELECT payload_json FROM events WHERE project_id = ? AND event_seq > ? "
                "AND event_seq <= ? AND type = ? ORDER BY event_seq",
                (project_id, basis_event_seq, live_event_seq, event_type),
            ).fetchall()
            matched = 0
            for lifecycle_row in lifecycle_rows:
                try:
                    lifecycle_payload = strict_json_loads(lifecycle_row["payload_json"])
                except (RecursionError, TypeError, ValueError, json.JSONDecodeError):
                    continue
                matched += int(
                    type(lifecycle_payload) is dict
                    and lifecycle_payload.get("action") == expected_action
                    and lifecycle_payload.get("goal_id") == goal_id
                )
            if matched == 1:
                goal_stale_messages.append("A frozen Goal changed through a committed lifecycle event")
                continue
        if (
            len(rows) != 1
            or type(rows[0]["id"]) is not str
            or type(rows[0]["status"]) is not str
            or rows[0]["status"] != expected_status
            or (goal_id in deleted_ids and rows[0]["parent_goal_id"] is None)
        ):
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Goal reference is unavailable")

    abandoned_targets = {
        update.id for update in delta.step_updates if update.action == "abandon"
    }
    frozen_quarantined_step_ids = set(snapshot.reconciliation_required_step_ids)
    relied_step_ids = {
        step.id
        for step in snapshot_execute_frontier(snapshot, include_in_progress=True)
        if step.id not in abandoned_targets
    }
    # Quarantined Steps cannot authorize the Decision result, but their live
    # transition still has to be explained by committed Execute and retry-
    # disposition history before any stale fence is returned.
    checked_step_ids = (
        relied_step_ids
        | {update.id for update in delta.step_updates}
        | frozen_quarantined_step_ids
    )
    updates_by_id = {update.id: update for update in delta.step_updates}
    update_ids = set(updates_by_id)
    stale_messages: list[str] = list(goal_stale_messages)
    for step_id in sorted(checked_step_ids):
        frozen = steps.get(step_id)
        rows = conn.execute(
            "SELECT id, description, goal_id, priority, creator, created_at, to_fact_id, "
            "concluded_at, abandoned, worker, last_heartbeat_at, generation, "
            "active_execution_id, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ? LIMIT 2",
            (project_id, step_id),
        ).fetchall()
        if frozen is None or len(rows) != 1:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Step reference is unavailable")
        live = rows[0]
        live_sources = conn.execute(
            "SELECT fact_id FROM step_sources WHERE project_id = ? AND step_id = ? ORDER BY fact_id",
            (project_id, step_id),
        ).fetchall()
        source_ids = [source["fact_id"] for source in live_sources]
        sources_sound = (
            all(type(source_id) is str for source_id in source_ids)
            and source_ids == sorted(frozen.from_)
            and all(
                conn.execute(
                    "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
                    (project_id, source_id),
                ).fetchone() is not None
                for source_id in source_ids
            )
        )
        target_sound = (
            frozen.goal_id is None
            or conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND id = ?",
                (project_id, frozen.goal_id),
            ).fetchone() is not None
        )
        update = updates_by_id.get(step_id)
        planning_event_kind: str | None = None
        priority_event_seen = False
        retry_decline_payload: dict[str, Any] | None = None
        retry_decline_event: sqlite3.Row | None = None
        if live_planning_revision > basis_planning_revision:
            planning_rows = conn.execute(
                "SELECT event_seq, execution_id, actor_id, created_at, type, payload_json "
                "FROM events WHERE project_id = ? "
                "AND event_seq > ? AND event_seq <= ? "
                "AND type IN ('step.updated', 'step.finished', 'step.retry_declined') "
                "ORDER BY event_seq",
                (project_id, basis_event_seq, live_event_seq),
            ).fetchall()
            for planning_event in planning_rows:
                try:
                    planning_payload = strict_json_loads(planning_event["payload_json"])
                except (RecursionError, TypeError, ValueError, json.JSONDecodeError):
                    continue
                if type(planning_payload) is not dict or planning_payload.get("step_id") != step_id:
                    continue
                if planning_event["type"] == "step.updated":
                    if (
                        planning_payload.get("action") == "update"
                        and planning_payload.get("changed_fields") == ["priority"]
                    ):
                        priority_event_seen = True
                        planning_event_kind = "priority"
                    continue
                if planning_event["type"] == "step.retry_declined":
                    if (
                        set(planning_payload) == {
                            "action", "changed_fields", "execution_id", "generation",
                            "project_epoch", "step_id",
                        }
                        and planning_payload.get("action") == "decline_retry"
                        and planning_payload.get("changed_fields")
                            == ["abandoned", "reconciliation_required"]
                        and type(planning_payload.get("execution_id")) is str
                        and type(planning_payload.get("generation")) is int
                        and type(planning_payload.get("project_epoch")) is int
                        and type(planning_event["event_seq"]) is int
                        and planning_event["execution_id"] is None
                        and type(planning_event["actor_id"]) is str
                        and planning_event["actor_id"].startswith("user:")
                        and len(planning_event["actor_id"]) > len("user:")
                        and type(planning_event["created_at"]) is str
                    ):
                        planning_event_kind = "retry_declined"
                        retry_decline_payload = planning_payload
                        retry_decline_event = planning_event
                        break
                    continue
                if (
                    type(planning_payload.get("fact_id")) is str
                    and live["to_fact_id"] == planning_payload["fact_id"]
                    and live["concluded_at"] is not None
                ):
                    planning_event_kind = "finished"
                    break
        if planning_event_kind in {"finished", "retry_declined"}:
            unaffected_sound = (
                sources_sound and target_sound
                and live["description"] == frozen.description
                and live["goal_id"] == frozen.goal_id
                and live["creator"] == frozen.creator
                and live["created_at"] == frozen.created_at
                and type(live["priority"]) is int
                and type(live["abandoned"]) is int
                and type(live["reconciliation_required"]) is int
            )
            if planning_event_kind == "finished":
                unaffected_sound = (
                    unaffected_sound
                    and (priority_event_seen or live["priority"] == frozen.priority)
                    and live["to_fact_id"] is not None
                    and live["concluded_at"] is not None
                    and live["abandoned"] == 0
                    and live["reconciliation_required"] == 0
                )
                if step_id in frozen_quarantined_step_ids:
                    unaffected_sound = (
                        unaffected_sound
                        and _validate_frozen_reconciliation_transition(
                            conn,
                            project_id=project_id,
                            step_id=step_id,
                            frozen=frozen,
                            live=live,
                            live_project_epoch=live_project_epoch,
                            live_knowledge_revision=live_knowledge_revision,
                            live_planning_revision=live_planning_revision,
                            live_event_seq=live_event_seq,
                            basis_knowledge_revision=basis_knowledge_revision,
                            basis_planning_revision=basis_planning_revision,
                            basis_event_seq=basis_event_seq,
                        )
                    )
            else:
                assert retry_decline_payload is not None
                assert retry_decline_event is not None
                execution_rows = conn.execute(
                    "SELECT project_epoch, generation, status FROM executions "
                    "WHERE execution_id = ? AND project_id = ? AND step_id = ? "
                    "AND kind = 'execute' LIMIT 2",
                    (
                        retry_decline_payload["execution_id"],
                        project_id,
                        step_id,
                    ),
                ).fetchall()
                produced_fact = conn.execute(
                    "SELECT 1 FROM facts WHERE project_id = ? "
                    "AND producer_execution_id = ? LIMIT 1",
                    (project_id, retry_decline_payload["execution_id"]),
                ).fetchone()
                terminal_rows: list[sqlite3.Row] = []
                if len(execution_rows) == 1 and execution_rows[0]["status"] in {
                    "cancelled", "expired",
                }:
                    terminal_type = (
                        "execution.cancelled"
                        if execution_rows[0]["status"] == "cancelled"
                        else "execution.expired"
                    )
                    terminal_rows = conn.execute(
                        "SELECT event_seq, created_at FROM events WHERE project_id = ? "
                        "AND execution_id = ? AND type = ? ORDER BY event_seq LIMIT 2",
                        (
                            project_id,
                            retry_decline_payload["execution_id"],
                            terminal_type,
                        ),
                    ).fetchall()
                try:
                    decline_follows_terminal = (
                        len(terminal_rows) == 1
                        and type(terminal_rows[0]["event_seq"]) is int
                        and type(terminal_rows[0]["created_at"]) is str
                        and retry_decline_event["event_seq"] > terminal_rows[0]["event_seq"]
                        and _parse_timestamp(retry_decline_event["created_at"], "apply")
                            >= _parse_timestamp(terminal_rows[0]["created_at"], "apply")
                    )
                except (HTTPException, TypeError, ValueError):
                    decline_follows_terminal = False
                pre_decline_live = dict(live)
                pre_decline_live.update({
                    "abandoned": 0,
                    "reconciliation_required": 1,
                })
                lifecycle_sound = _validate_execute_lifecycle_drift(
                    conn,
                    project_id=project_id,
                    step_id=step_id,
                    frozen=frozen,
                    live=pre_decline_live,
                    live_project_epoch=live_project_epoch,
                    live_knowledge_revision=live_knowledge_revision,
                    live_planning_revision=live_planning_revision,
                    live_event_seq=live_event_seq,
                    basis_knowledge_revision=basis_knowledge_revision,
                    basis_planning_revision=basis_planning_revision,
                    basis_event_seq=basis_event_seq,
                    expected_execution_id=retry_decline_payload["execution_id"],
                )
                decline_claim_rows = conn.execute(
                    "SELECT event_seq FROM events WHERE project_id = ? "
                    "AND execution_id = ? AND type = 'execution.claimed' "
                    "ORDER BY event_seq LIMIT 2",
                    (project_id, retry_decline_payload["execution_id"]),
                ).fetchall()
                successor_claim = (
                    step_id in frozen_quarantined_step_ids
                    and len(decline_claim_rows) == 1
                    and type(decline_claim_rows[0]["event_seq"]) is int
                    and decline_claim_rows[0]["event_seq"] > basis_event_seq
                )
                reconciliation_sound = (
                    not successor_claim
                    or (
                        step_id in frozen_quarantined_step_ids
                        and _validate_frozen_reconciliation_transition(
                            conn,
                            project_id=project_id,
                            step_id=step_id,
                            frozen=frozen,
                            live=pre_decline_live,
                            live_project_epoch=live_project_epoch,
                            live_knowledge_revision=live_knowledge_revision,
                            live_planning_revision=live_planning_revision,
                            live_event_seq=live_event_seq,
                            basis_knowledge_revision=basis_knowledge_revision,
                            basis_planning_revision=basis_planning_revision,
                            basis_event_seq=basis_event_seq,
                        )
                    )
                )
                unaffected_sound = (
                    unaffected_sound
                    and len(execution_rows) == 1
                    and execution_rows[0]["project_epoch"]
                        == retry_decline_payload["project_epoch"]
                    and execution_rows[0]["generation"]
                        == retry_decline_payload["generation"]
                    and execution_rows[0]["status"] in {"cancelled", "expired"}
                    and produced_fact is None
                    and decline_follows_terminal
                    and lifecycle_sound
                    and reconciliation_sound
                    and (priority_event_seen or live["priority"] == frozen.priority)
                    and live["to_fact_id"] is None
                    and live["concluded_at"] is None
                    and live["abandoned"] == 1
                    and live["reconciliation_required"] == 0
                    and live["worker"] is None
                    and live["active_execution_id"] is None
                    and live["last_heartbeat_at"] is None
                    and live["generation"] == retry_decline_payload["generation"] + 1
                )
            if not unaffected_sound:
                raise _apply_error(
                    409, "INVALID_PROJECT_HISTORY",
                    "Committed planning events do not explain all frozen Step drift",
                )
            stale_messages.append("A frozen Step changed through committed planning events")
            continue
        if priority_event_seen:
            stale_messages.append("A frozen Step changed through a committed planning event")
        if (
            step_id in frozen_quarantined_step_ids
            and sources_sound
            and target_sound
            and live["description"] == frozen.description
            and live["goal_id"] == frozen.goal_id
            and live["creator"] == frozen.creator
            and live["created_at"] == frozen.created_at
            and type(live["priority"]) is int
            and (priority_event_seen or live["priority"] == frozen.priority)
            and _validate_frozen_reconciliation_transition(
                conn,
                project_id=project_id,
                step_id=step_id,
                frozen=frozen,
                live=live,
                live_project_epoch=live_project_epoch,
                live_knowledge_revision=live_knowledge_revision,
                live_planning_revision=live_planning_revision,
                live_event_seq=live_event_seq,
                basis_knowledge_revision=basis_knowledge_revision,
                basis_planning_revision=basis_planning_revision,
                basis_event_seq=basis_event_seq,
            )
        ):
            stale_messages.append("A frozen Step was reconciled through a committed event")
            continue
        lifecycle_drift = _validate_execute_lifecycle_drift(
            conn,
            project_id=project_id,
            step_id=step_id,
            frozen=frozen,
            live=live,
            live_project_epoch=live_project_epoch,
            live_knowledge_revision=live_knowledge_revision,
            live_planning_revision=live_planning_revision,
            live_event_seq=live_event_seq,
            basis_knowledge_revision=basis_knowledge_revision,
            basis_planning_revision=basis_planning_revision,
            basis_event_seq=basis_event_seq,
        )
        if lifecycle_drift:
            if step_id in frozen_quarantined_step_ids:
                latest_claim = conn.execute(
                    "SELECT ev.event_seq FROM events ev JOIN executions ex "
                    "ON ex.project_id = ev.project_id "
                    "AND ex.execution_id = ev.execution_id "
                    "WHERE ev.project_id = ? AND ex.step_id = ? "
                    "AND ex.kind = 'execute' AND ev.type = 'execution.claimed' "
                    "AND ev.event_seq <= ? ORDER BY ev.event_seq DESC LIMIT 1",
                    (project_id, step_id, live_event_seq),
                ).fetchone()
                if (
                    latest_claim is not None
                    and type(latest_claim["event_seq"]) is int
                    and latest_claim["event_seq"] > basis_event_seq
                ):
                    raise _apply_error(
                        409,
                        "INVALID_PROJECT_HISTORY",
                        "Successor Execute lifecycle lacks intact reconciliation history",
                    )
            stable_frozen_shape = (
                sources_sound and target_sound
                and live["description"] == frozen.description
                and live["goal_id"] == frozen.goal_id
                and (priority_event_seen or live["priority"] == frozen.priority)
                and live["creator"] == frozen.creator
                and live["created_at"] == frozen.created_at
                and live["to_fact_id"] is None
                and live["concluded_at"] is None
                and live["abandoned"] == int(frozen.abandoned)
            )
            if not stable_frozen_shape:
                raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Execute lifecycle drift changed the frozen Step")
            useful_replacement = bool(delta.steps) or any(
                candidate.id != step_id
                and candidate.to is None
                and candidate.concluded_at is None
                and not candidate.abandoned
                and candidate.id not in quarantined_step_ids
                for candidate in snapshot.steps
            )
            depends_on_replacement = (
                delta.no_op is not None and delta.no_op.kind == "work_remains"
            )
            if update is not None or (depends_on_replacement and not useful_replacement):
                stale_messages.append("A depended-on frozen Step completed an Execute lifecycle")
            continue
        if step_id in frozen_quarantined_step_ids:
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Frozen quarantine lacks intact Execute or disposition history",
            )
        expected_priority = (
            update.priority
            if applied and update is not None and update.priority is not None
            else live["priority"] if priority_event_seen
            else frozen.priority
        )
        expected_abandoned = int(
            applied and update is not None and update.action == "abandon"
        )
        unchanged = (
            sources_sound
            and target_sound
            and type(live["id"]) is str
            and live["description"] == frozen.description
            and live["goal_id"] == frozen.goal_id
            and live["creator"] == frozen.creator
            and live["created_at"] == frozen.created_at
            and type(live["priority"]) is int
            and live["priority"] == expected_priority
            and live["to_fact_id"] is None
            and live["concluded_at"] is None
            and type(live["abandoned"]) is int
            and live["abandoned"] == expected_abandoned
            and type(live["reconciliation_required"]) is int
            and live["reconciliation_required"]
                == int(step_id in frozen_quarantined_step_ids)
        )
        if not unchanged:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Step changed unexpectedly")
        active_strict_rows = conn.execute(
            "SELECT execution_id FROM executions WHERE project_id = ? AND step_id = ? "
            "AND kind = 'execute' AND status IN ('claimed', 'running') "
            "AND revoked_at IS NULL LIMIT 2",
            (project_id, step_id),
        ).fetchall()
        if len(active_strict_rows) > 1:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Step has ambiguous Execute authority")
        if active_strict_rows and (
            live["active_execution_id"] != active_strict_rows[0]["execution_id"]
            or live["worker"] is None
        ):
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A strict Execute claim lost its Step display")
        if live["worker"] is None:
            if live["active_execution_id"] is not None or live["last_heartbeat_at"] is not None:
                raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Step has a partial execution tuple")
            if frozen.worker is not None:
                try:
                    frozen_heartbeat = _parse_timestamp(frozen.last_heartbeat_at, "apply")
                    timeout = get_step_timeout(conn)
                    expired = (
                        datetime.now(timezone.utc) - frozen_heartbeat
                    ).total_seconds() > timeout
                except (HTTPException, TypeError, ValueError):
                    expired = False
                compatibility_expiry = (
                    expired
                    and live["generation"] == 0
                    and frozen.last_heartbeat_at is not None
                )
                if not compatibility_expiry:
                    raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen running Step lost its execution")
            continue
        if live["active_execution_id"] is None:
            compatibility_unchanged = (
                frozen.worker is not None
                and live["worker"] == frozen.worker
                and live["last_heartbeat_at"] == frozen.last_heartbeat_at
            )
            strict_claim = conn.execute(
                "SELECT 1 FROM executions e JOIN events ev "
                "ON ev.project_id = e.project_id AND ev.execution_id = e.execution_id "
                "AND ev.type = 'execution.claimed' "
                "WHERE e.project_id = ? AND e.step_id = ? AND e.kind = 'execute' "
                "AND e.worker = ? AND e.generation = ? "
                "AND e.status IN ('claimed', 'running') AND e.revoked_at IS NULL "
                "AND ev.event_seq <= ? LIMIT 1",
                (project_id, step_id, live["worker"], live["generation"], live_event_seq),
            ).fetchone()
            if compatibility_unchanged and strict_claim is None:
                continue
            if strict_claim is not None:
                raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A strict Execute claim lost its Step pointer")
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Step gained an uncommitted worker")
        real_claim = _validate_live_execute_claim(
            conn,
            project_id=project_id,
            step_id=step_id,
            frozen=frozen,
            live=live,
            live_project_epoch=live_project_epoch,
            live_knowledge_revision=live_knowledge_revision,
            live_planning_revision=live_planning_revision,
            live_event_seq=live_event_seq,
            basis_knowledge_revision=basis_knowledge_revision,
            basis_planning_revision=basis_planning_revision,
            basis_event_seq=basis_event_seq,
            claimed_after_basis=frozen.worker is None,
        )
        if not real_claim or (frozen.worker is not None and live["worker"] != frozen.worker):
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Step execution tuple is incoherent")
        if step_id in update_ids and frozen.worker is None:
            stale_messages.append("A frozen Step was claimed after the Decision snapshot")
    return stale_messages[0] if stale_messages else None


def _load_scoped_counter_state(
    conn: sqlite3.Connection, project_id: str,
) -> dict[str, int]:
    rows = conn.execute(
        "SELECT kind, typeof(kind) AS kind_type, value, typeof(value) AS value_type "
        "FROM scoped_counters WHERE project_id = ? ORDER BY kind",
        (project_id,),
    ).fetchall()
    state: dict[str, int] = {}
    for row in rows:
        if (
            row["kind_type"] != "text" or type(row["kind"]) is not str
            or not row["kind"] or row["kind"] in state
            or row["value_type"] != "integer" or type(row["value"]) is not int
            or not 0 <= row["value"] <= _IJSON_MAX_INTEGER
        ):
            raise ValueError("scoped counter storage is invalid")
        state[row["kind"]] = row["value"]
    return state


def _allocate_graph_id(
    allocator: Any, conn: sqlite3.Connection, project_id: str,
) -> str:
    try:
        return allocator(conn, project_id)
    except (AssertionError, OverflowError, TypeError, ValueError, sqlite3.Error) as exc:
        raise _apply_error(
            409, "GRAPH_WRITE_BLOCKED", "Project graph storage rejected ID allocation"
        ) from exc


def _execute_graph_write(
    conn: sqlite3.Connection,
    statement: str,
    parameters: tuple[Any, ...] | list[Any],
) -> sqlite3.Cursor:
    try:
        return conn.execute(statement, parameters)
    except sqlite3.Error as exc:
        raise _apply_error(
            409, "GRAPH_WRITE_BLOCKED", "Project graph storage rejected the PlanDelta"
        ) from exc


def _executemany_graph_write(
    conn: sqlite3.Connection,
    statement: str,
    parameters: list[tuple[Any, ...]],
) -> sqlite3.Cursor:
    try:
        return conn.executemany(statement, parameters)
    except sqlite3.Error as exc:
        raise _apply_error(
            409, "GRAPH_WRITE_BLOCKED", "Project graph storage rejected the PlanDelta"
        ) from exc


@dataclass(frozen=True, slots=True)
class _StepTestIdentity:
    # All lookups use a single project. Goal and premise IDs capture the tested scope.
    goal_id: str | None
    sources: tuple[str, ...]
    test_key: str
    method: str | None
    conditions: tuple[str, ...]


def _step_sources(conn: sqlite3.Connection, project_id: str, step_id: str) -> tuple[str, ...]:
    return tuple(row[0] for row in conn.execute(
        "SELECT fact_id FROM step_sources WHERE project_id = ? AND step_id = ? ORDER BY fact_id",
        (project_id, step_id),
    ))


def _test_conditions(row: sqlite3.Row) -> tuple[str, ...]:
    ids = strict_json_loads(row["test_condition_fact_ids"])
    if not isinstance(ids, list) or any(not isinstance(fact_id, str) for fact_id in ids):
        raise ValueError("stored test condition IDs are invalid")
    return tuple(sorted(ids))


def _test_already_admitted(
    conn: sqlite3.Connection, project_id: str, test: _StepTestIdentity, relations: RelationSequenceState,
) -> bool:
    # An equivalent quarantined Step still owns this attempt until reconciliation;
    # preventing a clone does not make that Step runnable or authorize work_remains.
    for step in conn.execute(
        "SELECT s.id, s.test_condition_fact_ids FROM steps s "
        "WHERE s.project_id = ? AND s.goal_id IS ? AND s.test_key = ? AND s.test_method IS ? "
        f"AND {OPEN_EXECUTE_STEP_SQL}",
        (project_id, test.goal_id, test.test_key, test.method),
    ):
        if _test_conditions(step) == test.conditions and _step_sources(conn, project_id, step["id"]) == test.sources:
            return True

    unsettled_attempts = 0
    # Match what the worker recorded as tested, not what the proposal intended.
    for result in conn.execute(
        "SELECT s.id AS step_id, f.id AS fact_id, f.test_result, f.kind, f.test_condition_fact_ids "
        "FROM facts f JOIN steps s ON s.project_id = f.project_id AND s.id = f.producer_step_id "
        "AND s.to_fact_id = f.id AND s.concluded_at IS NOT NULL AND s.abandoned = 0 "
        "AND s.reconciliation_required = 0 AND s.active_execution_id IS NULL "
        "JOIN executions e ON e.execution_id = f.producer_execution_id AND e.project_id = s.project_id "
        "AND e.step_id = s.id AND e.generation = s.generation AND e.finished_at = s.concluded_at "
        "AND e.kind = 'execute' AND e.status = 'succeeded' AND e.revoked_at IS NULL "
        "WHERE f.project_id = ? AND s.goal_id IS ? AND f.test_key = ? AND f.test_method IS ? "
        "AND f.test_result IS NOT NULL",
        (project_id, test.goal_id, test.test_key, test.method),
    ):
        fact_id = result["fact_id"]
        test_result = result["test_result"]
        if (
            fact_id in relations.superseded_fact_ids
            or result["kind"] != fact_kind_for_test_result(test_result)
            or _test_conditions(result) != test.conditions
            or _step_sources(conn, project_id, result["step_id"]) != test.sources
        ):
            continue
        fact_sources = tuple(row[0] for row in conn.execute(
            "SELECT source_fact_id FROM fact_sources WHERE project_id = ? AND fact_id = ? ORDER BY source_fact_id",
            (project_id, fact_id),
        ))
        if fact_sources != test.sources:
            continue
        if test_result in {"supported", "not_observed"}:
            if fact_id not in relations.confirmed_fact_ids:
                return True
        elif test_result not in {"inconclusive", "execution_error"}:
            continue
        unsettled_attempts += 1
        if unsettled_attempts == 2:  # Permit only one retry with unchanged inputs.
            return True
    return False


def _partition_step_creates(
    conn: sqlite3.Connection,
    project_id: str,
    steps: list[PlanStepCreate],
    *,
    relations: RelationSequenceState,
) -> tuple[list[PlanStepCreate], list[str]]:
    proposals = [(step, (step.goal_id, step.description, tuple(sorted(step.from_)))) for step in steps]
    # Reserve typed wording up front so an untyped equivalent cannot bypass test dedup.
    seen_text = {text_key for step, text_key in proposals if step.test_key is not None}
    seen_tests: set[_StepTestIdentity] = set()
    steps_to_create: list[PlanStepCreate] = []
    skipped_keys: list[str] = []
    for proposed, text_key in proposals:
        goal_id, description, sources = text_key
        if proposed.test_key is None:
            duplicate = text_key in seen_text or any(
                _step_sources(conn, project_id, step["id"]) == sources for step in conn.execute(
                    "SELECT s.id FROM steps s WHERE s.project_id = ? AND s.goal_id IS ? AND s.description = ? "
                    f"AND {OPEN_EXECUTE_STEP_SQL}",
                    (project_id, goal_id, description),
                )
            )
            seen_text.add(text_key)
        else:
            assert proposed.test_condition_fact_ids is not None
            test = _StepTestIdentity(
                goal_id, sources, proposed.test_key, proposed.test_method,
                tuple(sorted(proposed.test_condition_fact_ids)),
            )
            duplicate = test in seen_tests or _test_already_admitted(conn, project_id, test, relations)
            seen_tests.add(test)
        if duplicate:
            skipped_keys.append(proposed.client_key)
        else:
            steps_to_create.append(proposed)
    return steps_to_create, skipped_keys


def _verify_applied_graph_mutations(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    snapshot: ProjectDetail,
    delta: PlanDeltaRequest,
    steps_to_create: list[PlanStepCreate],
    created_steps: dict[str, str],
    created_goals: dict[str, str],
    worker: str,
    applied_at: str,
    expected_step_generations: dict[str, int],
) -> None:
    """Verify every requested graph value and link survived storage triggers exactly."""
    frozen_steps = {step.id: step for step in snapshot.steps}
    for proposed in steps_to_create:
        step_id = created_steps.get(proposed.client_key)
        rows = conn.execute(
            "SELECT * FROM steps WHERE project_id = ? AND id = ? LIMIT 2",
            (project_id, step_id),
        ).fetchall()
        if len(rows) != 1:
            raise ValueError("created Step disappeared")
        row = rows[0]
        expected = {
            "id": step_id, "project_id": project_id, "to_fact_id": None,
            "description": proposed.description, "goal_id": proposed.goal_id,
            "priority": proposed.priority, "creator": worker, "worker": None,
            "last_heartbeat_at": None, "created_at": applied_at,
            "concluded_at": None, "abandoned": 0, "generation": 0,
            "active_execution_id": None, "reconciliation_required": 0,
            "test_key": proposed.test_key,
            "test_question": proposed.test_question,
            "test_method": proposed.test_method,
            "test_condition_fact_ids": (
                json.dumps(proposed.test_condition_fact_ids, separators=(",", ":"))
                if proposed.test_condition_fact_ids is not None else None
            ),
        }
        if any(row[name] != value or type(row[name]) is not type(value) for name, value in expected.items()):
            raise ValueError("created Step differs from PlanDelta")
        sources = [
            source["fact_id"] for source in conn.execute(
                "SELECT fact_id FROM step_sources WHERE project_id = ? AND step_id = ? ORDER BY fact_id",
                (project_id, step_id),
            ).fetchall()
        ]
        if sources != sorted(proposed.from_):
            raise ValueError("created Step sources differ from PlanDelta")
        if proposed.goal_id is not None and conn.execute(
            "SELECT 1 FROM goals WHERE project_id = ? AND id = ?",
            (project_id, proposed.goal_id),
        ).fetchone() is None:
            raise ValueError("created Step target is dangling")
        if any(conn.execute(
            "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
            (project_id, fact_id),
        ).fetchone() is None for fact_id in sources):
            raise ValueError("created Step source is dangling")

    for update in delta.step_updates:
        frozen = frozen_steps[update.id]
        rows = conn.execute(
            "SELECT * FROM steps WHERE project_id = ? AND id = ? LIMIT 2",
            (project_id, update.id),
        ).fetchall()
        if len(rows) != 1:
            raise ValueError("updated Step disappeared")
        row = rows[0]
        expected_priority = update.priority if update.priority is not None else frozen.priority
        expected_abandoned = 1 if update.action == "abandon" else 0
        expected = {
            "description": frozen.description, "goal_id": frozen.goal_id,
            "priority": expected_priority, "creator": frozen.creator,
            "worker": None, "last_heartbeat_at": None,
            "to_fact_id": None, "concluded_at": None,
            "abandoned": expected_abandoned, "created_at": frozen.created_at,
            "generation": expected_step_generations[update.id],
            "active_execution_id": None, "reconciliation_required": 0,
        }
        if any(row[name] != value or type(row[name]) is not type(value) for name, value in expected.items()):
            raise ValueError("updated Step differs from PlanDelta")
        sources = [source["fact_id"] for source in conn.execute(
            "SELECT fact_id FROM step_sources WHERE project_id = ? AND step_id = ? ORDER BY fact_id",
            (project_id, update.id),
        ).fetchall()]
        if sources != sorted(frozen.from_):
            raise ValueError("updated Step sources changed")
        if frozen.goal_id is not None and conn.execute(
            "SELECT 1 FROM goals WHERE project_id = ? AND id = ?",
            (project_id, frozen.goal_id),
        ).fetchone() is None:
            raise ValueError("updated Step target is dangling")

    for change in delta.sub_goals:
        if isinstance(change, PlanSubGoalCreate):
            goal_id = created_goals.get(change.client_key)
            rows = conn.execute(
                "SELECT * FROM goals WHERE project_id = ? AND id = ? LIMIT 2",
                (project_id, goal_id),
            ).fetchall()
            if len(rows) != 1:
                raise ValueError("created Goal disappeared")
            row = rows[0]
            expected = {
                "id": goal_id, "project_id": project_id,
                "description": change.description,
                "parent_goal_id": change.parent_goal_id, "status": "active",
                "priority": change.priority, "created_at": applied_at,
                "completed_at": None, "completion_description": None,
                "completed_by": None,
            }
            if any(row[name] != value or type(row[name]) is not type(value) for name, value in expected.items()):
                raise ValueError("created Goal differs from PlanDelta")
            if conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND id = ?",
                (project_id, change.parent_goal_id),
            ).fetchone() is None:
                raise ValueError("created Goal parent is dangling")
            if conn.execute(
                "SELECT 1 FROM goal_sources WHERE project_id = ? AND goal_id = ?",
                (project_id, goal_id),
            ).fetchone() is not None:
                raise ValueError("created Goal gained an unrequested source")
        elif conn.execute(
            "SELECT 1 FROM goals WHERE project_id = ? AND id = ?",
            (project_id, change.id),
        ).fetchone() is not None:
            raise ValueError("deleted Goal survived PlanDelta")

    if delta.completion is not None:
        rows = conn.execute(
            "SELECT * FROM goals WHERE project_id = ? AND id = ? LIMIT 2",
            (project_id, delta.completion.goal_id),
        ).fetchall()
        if len(rows) != 1:
            raise ValueError("completed Goal disappeared")
        frozen = next(goal for goal in snapshot.goals if goal.id == delta.completion.goal_id)
        row = rows[0]
        expected = {
            "description": frozen.description, "parent_goal_id": frozen.parent_goal_id,
            "status": "completed", "priority": frozen.priority,
            "created_at": frozen.created_at, "completed_at": applied_at,
            "completion_description": delta.completion.description,
            "completed_by": worker,
        }
        if any(row[name] != value or type(row[name]) is not type(value) for name, value in expected.items()):
            raise ValueError("completed Goal differs from PlanDelta")
        sources = [source["fact_id"] for source in conn.execute(
            "SELECT fact_id FROM goal_sources WHERE project_id = ? AND goal_id = ? ORDER BY fact_id",
            (project_id, delta.completion.goal_id),
        ).fetchall()]
        if sources != sorted(delta.completion.from_):
            raise ValueError("completed Goal sources differ from PlanDelta")
        if frozen.parent_goal_id is not None and conn.execute(
            "SELECT 1 FROM goals WHERE project_id = ? AND id = ?",
            (project_id, frozen.parent_goal_id),
        ).fetchone() is None:
            raise ValueError("completed Goal parent is dangling")
        if any(conn.execute(
            "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
            (project_id, fact_id),
        ).fetchone() is None for fact_id in sources):
            raise ValueError("completed Goal source is dangling")


def _load_apply_execution(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
) -> dict[str, Any]:
    try:
        row = _load_apply_replay_execution(
            conn, project_id=project_id, execution_id=execution_id
        )
    except (
        KeyError,
        RecursionError,
        sqlite3.Error,
        TypeError,
        UnicodeError,
        ValueError,
    ) as exc:
        raise _apply_error(
            409,
            "UNRESOLVED_DECISION_AUTHORITY",
            "Decision execution authority is invalid",
        ) from exc
    try:
        claim_event, claim_payload = _claim_event(conn, row, "apply")
        _validate_fresh_claim_commitment(conn, row, claim_event, claim_payload)
        row["_claim_created_at"] = claim_event["created_at"]
        row["_issued_lease_expires_at"] = claim_payload["lease_expires_at"]
        row["_claim_trigger"] = claim_payload["trigger"]
    except (
        HTTPException, KeyError, RecursionError, sqlite3.Error, TypeError,
        UnicodeError, ValueError, json.JSONDecodeError,
    ) as exc:
        raise _apply_error(
            409,
            "UNRESOLVED_DECISION_AUTHORITY",
            "Decision claim commitment is invalid",
        ) from exc
    if (
        row["execution_id"] != execution_id
        or row["project_id"] != project_id
        or row["kind"] != "decide"
        or row["owner_actor"] != actor_id
        or row["project_epoch"] != project_epoch
        or row["generation"] != generation
    ):
        raise _apply_error(409, "STALE_DECISION_FENCE", "Decision identity is stale")
    return row


def _validate_terminal_decision_lifecycle(
    conn: sqlite3.Connection,
    execution: dict[str, Any],
    display: dict[str, str | None],
    fence: _ProjectFence,
) -> None:
    reason = execution["reason"]
    expected = {
        "dispatcher_release": ("decision.released", execution["owner_actor"]),
        "lease_expired": ("decision.expired", "system:lease-expiry"),
        "project_completed": ("decision.cancelled", None),
        "project_stopped": ("execution.cancelled", None),
    }.get(reason)
    if expected is None:
        raise ValueError("unknown terminal Decision reason")
    event_type, expected_actor = expected
    columns = (
        ("project_id", 256), ("event_seq", 16), ("type", 64),
        ("execution_id", 256), ("actor_id", 256), ("created_at", 20),
        ("payload_json", _MAX_DECISION_EVENT_PAYLOAD_BYTES),
    )
    rows = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*columns)} FROM events "
        "WHERE project_id = ? AND execution_id = ? AND type = ? "
        "ORDER BY event_seq LIMIT 2",
        (execution["project_id"], execution["execution_id"], event_type),
    ).fetchall()
    if len(rows) != 1:
        raise ValueError("terminal Decision event is missing or ambiguous")
    stored = rows[0]
    event = {
        name: _apply_replay_text(stored, name)
        for name in (
            "project_id", "type", "execution_id", "actor_id", "created_at",
            "payload_json",
        )
    }
    event["event_seq"] = _apply_replay_sqlite_integer(stored, "event_seq")
    payload = strict_json_loads(event.pop("payload_json"))
    if (
        event["project_id"] != execution["project_id"]
        or event["execution_id"] != execution["execution_id"]
        or event["created_at"] != execution["finished_at"]
        or event["event_seq"] > fence.event_seq
        or event["event_seq"] <= execution["input_event_seq"]
        or _parse_timestamp(event["created_at"], "apply")
            < _parse_timestamp(execution["_committed_heartbeat_at"], "apply")
        or (expected_actor is not None and event["actor_id"] != expected_actor)
        or not _strict_equal(payload, {"reason": reason})
        or (
            reason == "lease_expired"
            and _parse_timestamp(event["created_at"], "apply")
            < _parse_timestamp(execution["lease_expires_at"], "apply")
        )
    ):
        raise ValueError("terminal Decision event differs from execution")
    lifecycle_event_seq = event["event_seq"]
    immediate_epoch_advance = 0
    immediate_status = "active"
    stopped_with_retry_policy = False
    if reason in {"project_completed", "project_stopped"}:
        immediate_epoch_advance = 1
        immediate_status = "completed" if reason == "project_completed" else "stopped"
        lifecycle_type = "goal.completed" if reason == "project_completed" else "project.stopped"
        lifecycle_rows = conn.execute(
            f"SELECT {_apply_replay_storage_columns(*columns)} FROM events "
            "WHERE project_id = ? AND type = ? AND event_seq > ? "
            "ORDER BY event_seq LIMIT 1",
            (execution["project_id"], lifecycle_type, event["event_seq"]),
        ).fetchall()
        if len(lifecycle_rows) != 1:
            raise ValueError("Project lifecycle event is missing or ambiguous")
        lifecycle = {
            name: _apply_replay_text(
                lifecycle_rows[0], name, nullable=name == "execution_id"
            )
            for name in (
                "project_id", "type", "execution_id", "actor_id", "created_at",
                "payload_json",
            )
        }
        lifecycle["event_seq"] = _apply_replay_sqlite_integer(
            lifecycle_rows[0], "event_seq"
        )
        lifecycle_payload = strict_json_loads(lifecycle.pop("payload_json"))
        if (
            lifecycle["execution_id"] is not None
            or lifecycle["actor_id"] != event["actor_id"]
            or lifecycle["created_at"] != event["created_at"]
            or lifecycle["event_seq"] > fence.event_seq
            or type(lifecycle_payload) is not dict
            or (
                reason == "project_stopped"
                and not _validate_project_status_transition_receipt(
                    conn,
                    project_id=execution["project_id"],
                    event=lifecycle,
                    payload=lifecycle_payload,
                    target_status="stopped",
                    expected_previous_epoch=execution["project_epoch"],
                )
            )
            or (
                reason == "project_completed"
                and lifecycle_payload.get("action") != "complete"
            )
        ):
            raise ValueError("Project lifecycle event differs from Decision cancellation")
        lifecycle_event_seq = lifecycle["event_seq"]
        stopped_with_retry_policy = (
            reason == "project_stopped"
            and (
                lifecycle_payload.get("transition_kind")
                    == "operator_retry_on_resume"
                or lifecycle_payload.get("interruption_policy")
                    == "operator_retry_on_resume"
            )
        )

    # Validate later epoch movement from immutable lifecycle events instead of
    # requiring the Project to remain in the terminal transition's immediate
    # status.  This keeps old authority stale across completion/reopen and
    # stop/resume cycles while still rejecting unexplained epoch movement.
    later_rows = conn.execute(
        "SELECT event_seq, type, execution_id, actor_id, created_at, payload_json "
        "FROM events WHERE project_id = ? AND event_seq > ? "
        "AND type IN ('goal.completed', 'project.reopened', 'project.stopped', 'project.resumed') "
        "ORDER BY event_seq",
        (execution["project_id"], lifecycle_event_seq),
    ).fetchall()
    status = immediate_status
    epoch = execution["project_epoch"] + immediate_epoch_advance
    for index, later in enumerate(later_rows):
        later_event = dict(later)
        later_payload = strict_json_loads(later_event.pop("payload_json"))
        event_type = later["type"]
        if (
            type(later["event_seq"]) is not int
            or type(later["actor_id"]) is not str
            or type(later["created_at"]) is not str
            or later["execution_id"] is not None
        ):
            raise ValueError("Project lifecycle event is malformed")
        if event_type == "goal.completed":
            next_type = (
                later_rows[index + 1]["type"] if index + 1 < len(later_rows) else None
            )
            completed_project = (
                next_type == "project.reopened"
                or (next_type is None and display["status"] == "completed")
            )
            if completed_project:
                if status != "active" or type(later_payload) is not dict or later_payload.get("action") != "complete":
                    raise ValueError("Project completion history is incoherent")
                status = "completed"
                stopped_with_retry_policy = False
                epoch += 1
            continue
        if event_type == "project.reopened":
            if status != "completed" or type(later_payload) is not dict or later_payload.get("action") != "reopen":
                raise ValueError("Project reopen history is incoherent")
            status = "active"
            stopped_with_retry_policy = False
        elif event_type == "project.stopped":
            policy_stop = (
                type(later_payload) is dict
                and (
                    later_payload.get("transition_kind")
                        == "operator_retry_on_resume"
                    or later_payload.get("interruption_policy")
                        == "operator_retry_on_resume"
                )
            )
            if (
                status != "active"
                or not _validate_project_status_transition_receipt(
                    conn,
                    project_id=execution["project_id"],
                    event=later_event,
                    payload=later_payload,
                    target_status="stopped",
                    expected_previous_epoch=epoch,
                )
            ):
                raise ValueError("Project stop history is incoherent")
            status = "stopped"
            stopped_with_retry_policy = policy_stop
        else:
            policy_resume = (
                type(later_payload) is dict
                and (
                    later_payload.get("transition_kind")
                        == "operator_retry_on_resume"
                    or "auto_retry_count" in later_payload
                )
            )
            if (
                status != "stopped"
                or policy_resume != stopped_with_retry_policy
                or not _validate_project_status_transition_receipt(
                    conn,
                    project_id=execution["project_id"],
                    event=later_event,
                    payload=later_payload,
                    target_status="active",
                    expected_previous_epoch=epoch,
                )
            ):
                raise ValueError("Project resume history is incoherent")
            status = "active"
            stopped_with_retry_policy = False
        epoch += 1
    if fence.project_epoch != epoch or display["status"] != status:
        raise ValueError("Project epoch/status differs from durable lifecycle history")


def _validate_live_execution_authority(
    conn: sqlite3.Connection,
    execution: dict[str, Any],
    display: dict[str, str | None],
    fence: _ProjectFence,
) -> None:
    """Reject impossible authority state before classifying legitimate staleness."""
    try:
        issued_at = _parse_timestamp(execution["_claim_created_at"], "apply")
        issued_lease = _parse_timestamp(execution["_issued_lease_expires_at"], "apply")
        stored_lease = _parse_timestamp(execution["lease_expires_at"], "apply")
        for name in ("finished_at", "revoked_at"):
            if execution[name] is not None:
                _parse_timestamp(execution[name], "apply")
    except (HTTPException, KeyError, TypeError, ValueError) as exc:
        raise _apply_error(
            409, "INVALID_PROJECT_HISTORY", "Decision authority timestamps are inconsistent"
        ) from exc
    if issued_lease <= issued_at:
        raise _apply_error(
            409, "INVALID_PROJECT_HISTORY", "Decision claim lease is not forward"
        )
    try:
        _validate_current_decision_lease(conn, execution, display)
    except (HTTPException, KeyError, RecursionError, sqlite3.Error, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise _apply_error(
            409, "INVALID_PROJECT_HISTORY", "Decision lease lacks an exact current commitment"
        ) from exc
    active = execution["status"] in {"claimed", "running"}
    if active:
        if any(execution[name] is not None for name in ("finished_at", "revoked_at", "reason", "outcome")):
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Active Decision execution is terminalized")
    elif execution["status"] in {"cancelled", "expired"}:
        expected_reasons = (
            {"lease_expired"}
            if execution["status"] == "expired"
            else {"dispatcher_release", "project_completed", "project_stopped"}
        )
        if (
            execution["finished_at"] is None
            or execution["revoked_at"] is None
            or execution["finished_at"] != execution["revoked_at"]
            or execution["reason"] not in expected_reasons
            or execution["outcome"] is not None
        ):
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Terminal Decision execution is incoherent")
        try:
            _validate_terminal_decision_lifecycle(conn, execution, display, fence)
        except (
            KeyError, RecursionError, sqlite3.Error, TypeError, UnicodeError,
            ValueError, json.JSONDecodeError,
        ) as exc:
            raise _apply_error(
                409, "INVALID_PROJECT_HISTORY",
                "Terminal Decision lifecycle lacks an exact durable commitment",
            ) from exc
    elif execution["status"] == "succeeded":
        if execution["finished_at"] is None or execution["reason"] is None or execution["outcome"] is None:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Succeeded Decision execution is incoherent")
    else:
        raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Decision execution lifecycle is incoherent")
    display_present = display["decide_worker"] is not None
    same_generation = fence.decide_generation == execution["generation"]
    same_epoch = fence.project_epoch == execution["project_epoch"]
    if active and same_generation and same_epoch:
        expected = {
            "decide_worker": execution["worker"],
            "decide_trigger": execution["_claim_trigger"],
            "decide_started_at": execution["_claim_created_at"],
            "decide_last_heartbeat_at": execution["_committed_heartbeat_at"],
        }
        if (
            display["status"] != "active"
            or display["protocol_mode"] != "strict_v1"
            or not display_present
            or any(display[name] != value for name, value in expected.items())
        ):
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Current Decision authority is incoherent")
    if (
        same_epoch
        and (display["status"] != "active" or display["protocol_mode"] != "strict_v1")
    ):
        raise _apply_error(
            409,
            "INVALID_PROJECT_HISTORY",
            "Project lifecycle changed without advancing its epoch",
        )
    # A released execution does not own the compatibility display.  A later
    # compatibility claim can legally reproduce the same worker, trigger, and
    # second-resolution timestamps, so terminal history must not infer display
    # ownership from those values.
    if active and (not same_generation or not same_epoch):
        raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Superseded Decision execution remains active")


def _invalid_apply_receipt() -> HTTPException:
    return _apply_error(409, "INVALID_APPLY_RECEIPT", "Decision apply receipt is invalid")


def _apply_replay_storage_column(name: str, maximum_bytes: int) -> str:
    return (
        f"typeof({name}) AS {name}_type, "
        f"CASE WHEN {name} IS NULL THEN NULL "
        f"WHEN length(CAST({name} AS BLOB)) <= {maximum_bytes} "
        f"THEN CAST({name} AS BLOB) ELSE 0 END AS {name}_bytes"
    )


def _apply_replay_storage_columns(*columns: tuple[str, int]) -> str:
    return ", ".join(
        _apply_replay_storage_column(name, maximum) for name, maximum in columns
    )


def _apply_replay_text(
    row: sqlite3.Row, name: str, *, nullable: bool = False
) -> str | None:
    storage_type = row[f"{name}_type"]
    if nullable and storage_type == "null":
        return None
    value = row[f"{name}_bytes"]
    if storage_type != "text" or type(value) is not bytes:
        raise ValueError(f"invalid replay text storage: {name}")
    return value.decode("utf-8")


def _apply_replay_sqlite_integer(row: sqlite3.Row, name: str) -> int:
    value = row[f"{name}_bytes"]
    if row[f"{name}_type"] != "integer" or type(value) is not bytes:
        raise ValueError(f"invalid replay integer storage: {name}")
    decoded = value.decode("ascii")
    parsed = int(decoded)
    if str(parsed) != decoded or not 0 <= parsed <= _SQLITE_MAX_INTEGER:
        raise ValueError(f"invalid replay integer storage: {name}")
    return parsed


def _apply_replay_integer(row: sqlite3.Row, name: str) -> int:
    value = row[f"{name}_bytes"]
    if row[f"{name}_type"] != "integer" or type(value) is not bytes:
        raise ValueError(f"invalid replay integer storage: {name}")
    decoded = value.decode("ascii")
    parsed = int(decoded)
    if str(parsed) != decoded or not 0 <= parsed <= 2**53 - 1:
        raise ValueError(f"invalid replay integer storage: {name}")
    return parsed


def _validate_fresh_apply_event_interval(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    start_event_seq: int,
    final_event_seq: int,
    expected: list[tuple[int, str, str]],
) -> None:
    columns = (
        ("event_seq", 16), ("type", 64), ("execution_id", 256),
        ("actor_id", 256), ("created_at", 20),
        ("payload_json", _MAX_EXECUTE_EVENT_PAYLOAD_BYTES),
    )
    rows = conn.execute(
        f"SELECT {_apply_replay_storage_columns(*columns)} FROM events "
        "WHERE project_id = ? AND event_seq > ? ORDER BY event_seq LIMIT ?",
        (project_id, start_event_seq, len(expected) + 2),
    ).fetchall()
    decoded: list[tuple[int, str, str]] = []
    for row in rows:
        decoded.append((
            _apply_replay_integer(row, "event_seq"),
            _apply_replay_text(row, "type"),
            _apply_replay_text(row, "execution_id"),
        ))
        for name in ("actor_id", "created_at", "payload_json"):
            _apply_replay_text(row, name)
    if decoded != expected or final_event_seq != start_event_seq + len(expected):
        raise ValueError("Apply event interval has extra, missing, or changed events")
    if any(event_seq > final_event_seq for event_seq, _, _ in decoded):
        raise ValueError("Apply event exists above the Project tip")


def _validate_apply_timestamp(value: str, name: str) -> None:
    try:
        value.encode("ascii")
        parsed = datetime.strptime(value, _TIMESTAMP_FORMAT)
    except (UnicodeEncodeError, ValueError) as exc:
        raise ValueError(f"invalid apply timestamp: {name}") from exc
    if parsed.strftime(_TIMESTAMP_FORMAT) != value:
        raise ValueError(f"invalid apply timestamp: {name}")


_APPLY_REPLAY_EXECUTION_COLUMNS = _apply_replay_storage_columns(
    ("execution_id", 256),
    ("project_id", 256),
    ("kind", len("execute")),
    ("worker", _MAX_DECISION_EVENT_PAYLOAD_BYTES),
    ("owner_actor", 256),
    ("project_epoch", 16),
    ("generation", 16),
    ("status", len("cancelled")),
    ("input_knowledge_revision", 16),
    ("input_planning_revision", 16),
    ("input_event_seq", 16),
    ("input_snapshot_json", 9 * 1024 * 1024),
    ("decision_heartbeat_tip_json", MAX_DECISION_HEARTBEAT_TIP_BYTES),
    ("input_snapshot_sha256", 64),
    ("lease_expires_at", 20),
    ("finished_at", 20),
    ("revoked_at", 20),
    ("reason", len("decision.incomplete")),
    ("outcome", len("incomplete")),
)
_APPLY_REPLAY_EVENT_COLUMNS = _apply_replay_storage_columns(
    ("project_id", 256),
    ("event_seq", 16),
    ("type", len("decision.continue_required")),
    ("execution_id", 256),
    ("actor_id", 256),
    ("created_at", 20),
    ("payload_json", _MAX_DECISION_EVENT_PAYLOAD_BYTES),
)
_APPLY_REPLAY_TERMINAL_EVENTS_QUERY = (
    f"SELECT {_APPLY_REPLAY_EVENT_COLUMNS} FROM events "
    "WHERE project_id = ? AND execution_id = ? AND execution_id IS NOT NULL "
    "AND type IN ('decision.applied', 'decision.incomplete') "
    "ORDER BY event_seq LIMIT 3"
)
_APPLY_REPLAY_CONTINUATION_EVENTS_QUERY = (
    f"SELECT {_APPLY_REPLAY_EVENT_COLUMNS} FROM events "
    "WHERE project_id = ? AND execution_id = ? AND execution_id IS NOT NULL "
    "AND type = 'decision.continue_required' ORDER BY event_seq LIMIT 2"
)


def _load_apply_replay_execution(
    conn: sqlite3.Connection, *, project_id: str, execution_id: str
) -> dict[str, Any]:
    rows = conn.execute(
        f"SELECT {_APPLY_REPLAY_EXECUTION_COLUMNS} FROM executions "
        "WHERE execution_id = ? LIMIT 2",
        (execution_id,),
    ).fetchall()
    if len(rows) != 1:
        raise ValueError("apply execution is missing or ambiguous")
    stored = rows[0]
    decoded: dict[str, Any] = {
        name: _apply_replay_text(stored, name)
        for name in (
            "execution_id", "project_id", "kind", "worker", "owner_actor", "status",
            "input_snapshot_json", "input_snapshot_sha256", "lease_expires_at",
        )
    }
    decoded.update({
        name: _apply_replay_text(stored, name, nullable=True)
        for name in ("finished_at", "revoked_at", "reason", "outcome", "decision_heartbeat_tip_json")
    })
    decoded.update({
        name: _apply_replay_integer(stored, name)
        for name in (
            "project_epoch", "generation", "input_knowledge_revision",
            "input_planning_revision", "input_event_seq",
        )
    })
    digest = decoded["input_snapshot_sha256"]
    if (
        len(digest) != 64
        or any(character not in "0123456789abcdef" for character in digest)
    ):
        raise ValueError("apply execution snapshot digest is invalid")
    _validate_apply_timestamp(decoded["lease_expires_at"], "lease_expires_at")
    if decoded["status"] not in {
        "claimed", "running", "succeeded", "failed", "rejected", "cancelled",
        "expired", "uncertain",
    }:
        raise ValueError("apply execution status is invalid")
    if not decoded["worker"] or not decoded["owner_actor"]:
        raise ValueError("apply execution display authority is invalid")
    return decoded


def _load_apply_replay_events(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    event_types: tuple[str, ...],
) -> list[dict[str, Any]]:
    if event_types == ("decision.applied", "decision.incomplete"):
        query = _APPLY_REPLAY_TERMINAL_EVENTS_QUERY
        maximum_rows = 2
    elif event_types == ("decision.continue_required",):
        query = _APPLY_REPLAY_CONTINUATION_EVENTS_QUERY
        maximum_rows = 1
    else:
        raise ValueError("unsupported replay event types")
    if has_event_storage_alias(
        conn,
        project_id=project_id,
        execution_id=execution_id,
        event_types=event_types,
    ):
        raise ValueError("apply event identity storage alias")
    rows = conn.execute(query, (project_id, execution_id)).fetchall()
    if len(rows) > maximum_rows:
        raise ValueError("apply execution has too many matching events")
    decoded: list[dict[str, Any]] = []
    for stored in rows:
        event = {
            name: _apply_replay_text(stored, name)
            for name in (
                "project_id", "type", "execution_id", "actor_id", "created_at",
                "payload_json",
            )
        }
        event["event_seq"] = _apply_replay_integer(stored, "event_seq")
        if (
            event["project_id"] != project_id
            or event["execution_id"] != execution_id
            or event["type"] not in event_types
        ):
            raise ValueError("apply event identity storage is invalid")
        _validate_apply_timestamp(event["created_at"], "created_at")
        decoded.append(event)
    return decoded


def _validate_plan_commit_wire_shape(value: Any) -> None:
    if type(value) is not dict or type(value.get("project")) is not dict:
        raise _invalid_apply_receipt()
    for key in (
        "knowledge_revision",
        "planning_revision",
        "event_seq",
        "acknowledged_knowledge_revision",
        "acknowledged_decision_event_seq",
    ):
        if type(value.get(key)) is not int:
            raise _invalid_apply_receipt()
    project = value["project"]
    if type(project.get("project_epoch")) is not int or type(project.get("bootstrap_enabled")) is not bool:
        raise _invalid_apply_receipt()
    for key in ("id", "title", "status", "created_at"):
        if type(project.get(key)) is not str:
            raise _invalid_apply_receipt()
    decide = project.get("decide")
    if decide is not None:
        if type(decide) is not dict or any(
            type(decide.get(key)) is not str
            for key in ("worker", "trigger", "started_at", "last_heartbeat_at")
        ):
            raise _invalid_apply_receipt()
    for key in ("execution_id", "outcome"):
        if type(value.get(key)) is not str:
            raise _invalid_apply_receipt()
    for key in ("created_steps", "created_goals"):
        mapping = value.get(key)
        if type(mapping) is not dict or any(
            type(client_key) is not str or type(identifier) is not str
            for client_key, identifier in mapping.items()
        ):
            raise _invalid_apply_receipt()


def _validate_apply_replay(
    conn: sqlite3.Connection,
    *,
    receipt: StoredReceipt,
    delta: PlanDeltaRequest,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
) -> tuple[PlanCommit, dict[str, Any]]:
    if (
        receipt.scope_key != f"project:{project_id}"
        or receipt.project_id != project_id
        or receipt.actor_id != actor_id
        or receipt.submission_key != submission_key
        or receipt.request_hash != request_hash
        or receipt.method != "POST"
        or receipt.path != path
        or receipt.execution_id != execution_id
        or type(receipt.status_code) is not int
        or receipt.status_code != 200
        or type(receipt.response_meta) is not dict
    ):
        raise _invalid_apply_receipt()
    try:
        from cairn.server.evidence import (
            _load_frozen_snapshot,
            _post_apply_revisions_match,
        )

        row = _load_apply_replay_execution(
            conn, project_id=project_id, execution_id=execution_id
        )
        if (
            row["execution_id"] != execution_id
            or row["project_id"] != project_id
            or row["kind"] != "decide"
            or row["owner_actor"] != actor_id
            or row["project_epoch"] != project_epoch
            or row["generation"] != generation
        ):
            raise ValueError("apply execution identity is invalid")
        snapshot = _load_frozen_snapshot(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            expected_sha256=row["input_snapshot_sha256"],
        )
    except (
        HTTPException,
        KeyError,
        RecursionError,
        sqlite3.Error,
        TypeError,
        UnicodeError,
        ValueError,
        ValidationError,
        rfc8785.CanonicalizationError,
    ) as exc:
        raise _invalid_apply_receipt() from exc
    metadata = receipt.response_meta
    try:
        _validate_plan_commit_wire_shape(receipt.response_body)
        commit = PlanCommit.model_validate(receipt.response_body, strict=True)
        commit_body = commit.model_dump(mode="json", by_alias=True)
        if not _strict_equal(receipt.response_body, commit_body):
            raise _invalid_apply_receipt()
        basis = _decision_basis_from_execution(row)
        immutable = _metadata_from_execution(row)
        response_sha256 = hashlib.sha256(canonical_json_bytes(commit_body)).hexdigest()
        if delta.basis.model_dump(mode="json") != basis:
            raise _invalid_apply_receipt()
        if (
            snapshot.project.id != project_id
            or snapshot.project.project_epoch != project_epoch
        ):
            raise _invalid_apply_receipt()
    except HTTPException:
        raise
    except (
        RecursionError,
        ValidationError,
        TypeError,
        ValueError,
        rfc8785.CanonicalizationError,
    ) as exc:
        raise _invalid_apply_receipt() from exc

    outcome = row["outcome"]
    if type(outcome) is not str or outcome not in {"planned", "incomplete"}:
        raise _invalid_apply_receipt()
    event_type = "decision.incomplete" if outcome == "incomplete" else "decision.applied"
    if (
        row["status"] != "succeeded"
        or row["revoked_at"] is not None
        or row["reason"] != event_type
        or row["finished_at"] != receipt.created_at
        or commit.execution_id != execution_id
        or commit.outcome != outcome
        or commit.project.id != project_id
        or commit.project.decide is not None
    ):
        raise _invalid_apply_receipt()

    skipped_keys = commit.skipped_duplicate_step_keys
    reported_step_keys = commit.created_steps.keys() | set(skipped_keys or [])
    if reported_step_keys != {step.client_key for step in delta.steps}:
        raise _invalid_apply_receipt()
    result_kind = metadata.get("result_kind")
    if delta.completion is not None:
        expected_result_kind = "completion"
    elif delta.no_op is not None:
        expected_result_kind = delta.no_op.kind
    elif delta.is_duplicate_only(skipped_keys):
        # Replay authenticates the recorded disposition, not today's frontier.
        expected_result_kind = "terminal_limitation" if outcome == "incomplete" else "work_remains"
    else:
        expected_result_kind = "mutations"
    if (
        type(result_kind) is not str
        or result_kind != expected_result_kind
        or result_kind not in {
            "mutations", "completion", "work_remains", "terminal_limitation"
        }
    ):
        raise _invalid_apply_receipt()
    applied_event_seq = metadata.get("applied_event_seq")
    continue_event_seq = metadata.get("continue_event_seq")
    completed_goal_id = metadata.get("completed_goal_id")
    expected_completed_goal_id = (
        delta.completion.goal_id if delta.completion is not None else None
    )
    if (
        type(applied_event_seq) is not int
        or applied_event_seq <= basis["event_seq"]
        or (continue_event_seq is not None and type(continue_event_seq) is not int)
        or (completed_goal_id is not None and type(completed_goal_id) is not str)
        or completed_goal_id != expected_completed_goal_id
        or (delta.completion is None and continue_event_seq is not None)
    ):
        raise _invalid_apply_receipt()
    if (outcome == "incomplete") != (result_kind == "terminal_limitation"):
        raise _invalid_apply_receipt()
    if (
        not _post_apply_revisions_match(
            basis_event_seq=basis["event_seq"],
            basis_knowledge_revision=basis["knowledge_revision"],
            basis_planning_revision=basis["planning_revision"],
            parent_event_seq=applied_event_seq,
            result_knowledge_revision=commit.knowledge_revision,
            result_planning_revision=commit.planning_revision,
            result_kind=result_kind,
        )
        or (result_kind != "mutations" and (commit.created_steps or commit.created_goals))
        or commit.acknowledged_knowledge_revision != basis["knowledge_revision"]
        or commit.acknowledged_decision_event_seq != basis["event_seq"]
    ):
        raise _invalid_apply_receipt()
    if result_kind == "completion":
        if commit.project.status == "completed":
            if (
                commit.project.project_epoch != project_epoch + 1
                or continue_event_seq is not None
            ):
                raise _invalid_apply_receipt()
        elif commit.project.status != "active" or commit.project.project_epoch != project_epoch:
            raise _invalid_apply_receipt()
    elif commit.project.status != "active" or commit.project.project_epoch != project_epoch:
        raise _invalid_apply_receipt()

    validated_metadata = {
        **immutable,
        "command": "apply",
        "outcome": outcome,
        "event_type": event_type,
        "result_kind": result_kind,
        "input_basis": basis,
        "applied_event_seq": applied_event_seq,
        "continue_event_seq": continue_event_seq,
        "completed_goal_id": completed_goal_id,
        "created_steps": commit.created_steps,
        "created_goals": commit.created_goals,
        "result_knowledge_revision": commit.knowledge_revision,
        "result_planning_revision": commit.planning_revision,
        "result_event_seq": commit.event_seq,
        "acknowledged_knowledge_revision": commit.acknowledged_knowledge_revision,
        "acknowledged_decision_event_seq": commit.acknowledged_decision_event_seq,
        "result_project": commit.project.model_dump(mode="json"),
        "response_sha256": response_sha256,
    }
    if skipped_keys is not None:
        validated_metadata["skipped_duplicate_step_keys"] = skipped_keys
    if delta.conflict_candidates:
        validated_metadata.update({
            "conflict_candidates": [
                proposal.model_dump(mode="json") for proposal in delta.conflict_candidates
            ],
            "candidate_model": delta.candidate_model.model_dump(mode="json"),
            "conflict_candidate_results": [
                result.model_dump(mode="json")
                for result in (commit.conflict_candidate_results or [])
            ],
        })
    elif commit.conflict_candidate_results is not None:
        raise _invalid_apply_receipt()
    if not _strict_equal(metadata, validated_metadata):
        raise _invalid_apply_receipt()

    try:
        applied_events = _load_apply_replay_events(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            event_types=("decision.applied", "decision.incomplete"),
        )
    except (RecursionError, sqlite3.Error, TypeError, UnicodeError, ValueError) as exc:
        raise _invalid_apply_receipt() from exc
    if len(applied_events) != 1:
        raise _invalid_apply_receipt()
    applied = applied_events[0]
    if (
        applied["type"] != event_type
        or applied["event_seq"] != applied_event_seq
        or applied["actor_id"] != actor_id
        or applied["created_at"] != receipt.created_at
    ):
        raise _invalid_apply_receipt()
    try:
        event_payload = strict_json_loads(applied["payload_json"])
        if type(event_payload) is not dict:
            raise ValueError("apply terminal payload must be a JSON object")
    except (RecursionError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise _invalid_apply_receipt() from exc
    model_conflict_batch = None
    if delta.conflict_candidates:
        from cairn.server.evidence import (
            _EvidenceRevisionAnchor,
            _load_evidence_commitments,
            _load_model_read_context,
            _load_relation_history,
            _validate_evidence_revision_anchor_at_basis,
            classify_model_candidates,
            validate_frozen_candidate_refs,
        )

        try:
            validate_frozen_candidate_refs(snapshot, delta.conflict_candidates)
            historical_prefix = _load_relation_history(
                conn,
                project_id,
                through_event_seq=applied_event_seq - 1,
                load_commitments=True,
                historical=True,
            )
            snapshot_views = (
                tuple(snapshot.evidence.relations)
                if snapshot.evidence is not None
                and snapshot.evidence.policy == "rabbit:evidence-current-use:v2"
                else ()
            )
            if historical_prefix.views != snapshot_views:
                raise ValueError("historical relation prefix changed from the snapshot")
            _validate_evidence_revision_anchor_at_basis(
                historical_prefix.commitment_prefix.revision_anchor,
                event_seq=basis["event_seq"],
                knowledge_revision=basis["knowledge_revision"],
                planning_revision=basis["planning_revision"],
            )
            classifications = classify_model_candidates(
                delta.conflict_candidates, historical_prefix.sequence
            )
        except (
            KeyError,
            RecursionError,
            sqlite3.Error,
            TypeError,
            UnicodeError,
            ValueError,
            ValidationError,
        ) as exc:
            raise _invalid_apply_receipt() from exc
        expected_results: list[ConflictCandidateCommitResult] = []
        next_child_seq = applied_event_seq + 1
        for classification in classifications:
            event_seq = classification.event_seq
            if classification.status == "recorded":
                event_seq = next_child_seq
                next_child_seq += 1
            if (
                type(event_seq) is not int
                or not 1 <= event_seq <= _IJSON_MAX_INTEGER
            ):
                raise _invalid_apply_receipt()
            try:
                expected_results.append(ConflictCandidateCommitResult(
                    fact_ids=classification.proposal.fact_ids,
                    status=classification.status,
                    event_seq=event_seq,
                ))
            except (TypeError, ValueError, ValidationError) as exc:
                raise _invalid_apply_receipt() from exc
        if commit.conflict_candidate_results != expected_results:
            raise _invalid_apply_receipt()
        new_count = sum(result.status == "recorded" for result in expected_results)
        if new_count:
            try:
                context = _load_model_read_context(
                    conn,
                    project_id,
                    through_event_seq=commit.event_seq,
                    historical=True,
                )
                batch = context.batches.get(applied_event_seq)
                parent = context.parents.get(applied_event_seq)
                if batch is None or parent is None:
                    raise ValueError("committed model batch is missing")
                if len(batch.children) != new_count:
                    raise ValueError("committed model batch size changed")
                if (
                    batch.manifest.knowledge_revision != commit.knowledge_revision
                    or batch.manifest.planning_revision != commit.planning_revision
                ):
                    raise ValueError("committed model batch revisions changed")
                expected_new_proposals = [
                    classification.proposal
                    for classification in classifications
                    if classification.status == "recorded"
                ]
                if any(
                    payload.fact_ids != proposal.fact_ids
                    or payload.evidence_ref != proposal.evidence_ref
                    or payload.reason != proposal.reason
                    for (_, payload), proposal in zip(
                        batch.children, expected_new_proposals, strict=True
                    )
                ):
                    raise ValueError("committed model proposal changed")
                if any(
                    payload.model_source != delta.candidate_model
                    for _, payload in batch.children
                ):
                    raise ValueError("committed model source changed")
                model_conflict_batch = batch.manifest
                last_child_seq = batch.children[-1][0]["event_seq"]
                committed_prefix = _load_evidence_commitments(
                    conn,
                    project_id,
                    through_event_seq=last_child_seq,
                    read_context=context,
                )
                apply_commitment = (
                    actor_id,
                    hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                )
                if (
                    committed_prefix.commitments
                    != historical_prefix.commitment_prefix.commitments
                    | {apply_commitment}
                    or committed_prefix.revision_anchor
                    != _EvidenceRevisionAnchor(
                        last_child_seq,
                        batch.manifest.knowledge_revision,
                        batch.manifest.planning_revision,
                    )
                ):
                    raise ValueError("committed model batch authority changed")
            except (
                KeyError,
                RecursionError,
                sqlite3.Error,
                TypeError,
                UnicodeError,
                ValueError,
                ValidationError,
            ) as exc:
                raise _invalid_apply_receipt() from exc
        elif "model_conflict_batch" in event_payload:
            raise _invalid_apply_receipt()

    try:
        stored_child_seqs = _model_child_event_seqs_for_execution(
            conn, project_id=project_id, execution_id=execution_id
        )
    except (RecursionError, sqlite3.Error, TypeError, UnicodeError, ValueError) as exc:
        raise _invalid_apply_receipt() from exc
    expected_child_seqs = (
        ()
        if model_conflict_batch is None
        else tuple(child.event_seq for child in model_conflict_batch.children)
    )
    if stored_child_seqs != expected_child_seqs:
        raise _invalid_apply_receipt()

    expected_payload = _plan_event_payload(
        execution_id=execution_id,
        outcome=outcome,
        result_kind=result_kind,
        basis=basis,
        created_steps=commit.created_steps,
        created_goals=commit.created_goals,
        request_hash=request_hash,
        submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
        response_sha256=response_sha256,
        model_conflict_batch=model_conflict_batch,
    )
    if not _strict_equal(event_payload, expected_payload):
        raise _invalid_apply_receipt()

    try:
        continuation = _load_apply_replay_events(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            event_types=("decision.continue_required",),
        )
    except (RecursionError, sqlite3.Error, TypeError, UnicodeError, ValueError) as exc:
        raise _invalid_apply_receipt() from exc
    child_count = (
        sum(
            result.status == "recorded"
            for result in (commit.conflict_candidate_results or [])
        )
        if delta.conflict_candidates
        else 0
    )
    expected_after_children = applied_event_seq + child_count
    expected_result_event_seq = (
        continue_event_seq if continue_event_seq is not None else expected_after_children
    )
    if continue_event_seq is not None and continue_event_seq != expected_after_children + 1:
        raise _invalid_apply_receipt()
    if commit.event_seq != expected_result_event_seq:
        raise _invalid_apply_receipt()
    if continue_event_seq is None:
        if continuation:
            raise _invalid_apply_receipt()
    elif (
        len(continuation) != 1
        or continuation[0]["event_seq"] != continue_event_seq
        or continuation[0]["actor_id"] != actor_id
        or continuation[0]["created_at"] != receipt.created_at
    ):
        raise _invalid_apply_receipt()
    else:
        try:
            continuation_payload = strict_json_loads(continuation[0]["payload_json"])
            if type(continuation_payload) is not dict:
                raise ValueError("continuation payload must be a JSON object")
        except (RecursionError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise _invalid_apply_receipt() from exc
        if not _strict_equal(
            continuation_payload,
            {
                "reason": "active_goals_without_frontier",
                "completed_goal_id": completed_goal_id,
            },
        ):
            raise _invalid_apply_receipt()
    return commit, validated_metadata


def _capacity_frozen_snapshot(
    detail: ProjectDetail, *, execution_id: str, generation: int, snapshot_sha256: str,
    knowledge_revision: int, planning_revision: int, event_seq: int,
) -> FrozenDecisionSnapshot:
    from cairn.dispatcher.decision_context import FrozenDecisionSnapshot, SnapshotRef

    return FrozenDecisionSnapshot(
        reference=SnapshotRef(
            project_id=detail.project.id, project_created_at=detail.project.created_at,
            execution_id=execution_id, project_epoch=detail.project.project_epoch, generation=generation,
            knowledge_revision=knowledge_revision, planning_revision=planning_revision,
            event_seq=event_seq, snapshot_sha256=snapshot_sha256,
        ),
        detail=detail, open_steps=decision_open_steps(detail),
    )


def _load_current_capacity_execution(
    conn: sqlite3.Connection, *, project_id: str, execution_id: str, actor_id: str,
    project_epoch: int, generation: int, fence: _ProjectFence,
) -> dict[str, Any]:
    execution = _load_apply_execution(
        conn, project_id=project_id, execution_id=execution_id, actor_id=actor_id,
        project_epoch=project_epoch, generation=generation,
    )
    display = _validate_live_project_authority_storage(conn, project_id)
    _validate_live_execution_authority(conn, execution, display, fence)
    require_active_decision(
        conn, project_id=project_id, execution_id=execution_id, project_epoch=project_epoch,
        generation=generation, owner_actor=actor_id, worker=execution["worker"], now=utcnow(),
    )
    return execution


def report_decision_capacity(
    *, project_id: str, execution_id: str, actor_id: str, project_epoch: int, generation: int,
    report: DecisionCapacityReport,
) -> None:
    """Recheck a negative-only report against the current execution's stored snapshot."""
    from cairn.dispatcher.decision_context import _require_unique_ids
    from cairn.server.evidence import _load_frozen_snapshot

    with review_write_transaction(project_id) as (conn, review):
        try:
            fence = _load_project_fence(conn, project_id)
            execution = _load_current_capacity_execution(
                conn, project_id=project_id, execution_id=execution_id, actor_id=actor_id,
                project_epoch=project_epoch, generation=generation, fence=fence,
            )
            if (
                report.snapshot_sha256 != execution["input_snapshot_sha256"]
                or fence.knowledge_revision != execution["input_knowledge_revision"]
                or fence.planning_revision != execution["input_planning_revision"]
                or fence.event_seq < execution["input_event_seq"]
            ):
                raise ValueError("stale capacity report fence")
            snapshot = _load_frozen_snapshot(
                conn, project_id=project_id, execution_id=execution_id, expected_sha256=report.snapshot_sha256,
            )
            instance = conn.execute("SELECT created_at, title FROM projects WHERE id = ?", (project_id,)).fetchone()
            if (
                instance is None or snapshot.project.id != project_id or snapshot.project.project_epoch != project_epoch
                or tuple(instance) != (snapshot.project.created_at, snapshot.project.title)
            ):
                raise ValueError("stale capacity report instance")
            for name in ("goals", "facts", "steps", "findings", "hints"):
                _require_unique_ids(getattr(snapshot, name), name)
            frozen = _capacity_frozen_snapshot(
                snapshot, execution_id=execution_id, generation=generation, snapshot_sha256=report.snapshot_sha256,
                knowledge_revision=execution["input_knowledge_revision"],
                planning_revision=execution["input_planning_revision"], event_seq=execution["input_event_seq"],
            )
            try:
                if report.measurement.component in ("context_index", "fact_originals_index"):
                    build_selected_decision_context(frozen, policy=report.measurement.policy)
                else:
                    measure_selected_decision_required_prefix(frozen, policy=report.measurement.policy)
            except DecisionContextBudgetError as exc:
                if exc.measurement is None or exc.measurement != report.measurement:
                    raise ValueError("capacity report differs from the measured refusal") from exc
            else:
                raise ValueError("stored snapshot does not reproduce the reported refusal")
            require_active_decision(
                conn, project_id=project_id, execution_id=execution_id, project_epoch=project_epoch,
                generation=generation, owner_actor=actor_id, worker=execution["worker"], now=utcnow(),
            )
            basis = CapacityBasis(
                **report.measurement.model_dump(), source="dispatcher", project_created_at=snapshot.project.created_at,
                snapshot_sha256=report.snapshot_sha256, execution_id=execution_id, generation=generation,
                input_snapshot_sha256=report.snapshot_sha256,
            )
        except (HTTPException, AssertionError, KeyError, RecursionError, sqlite3.Error, TypeError, ValueError) as exc:
            raise capacity_review_refusal() from exc
        review.refuse_capacity(basis)


class _ProspectiveCapacityRefusal(Exception):
    def __init__(self, basis: CapacityBasis, fence: _ProjectFence, retained_snapshot_sha256: str):
        self.basis = basis
        self.fence = fence
        self.retained_snapshot_sha256 = retained_snapshot_sha256


@contextmanager
def _apply_review_transaction(
    project_id: str, actor_id: str,
) -> Iterator[tuple[sqlite3.Connection, ProjectReviewAdmission]]:
    try:
        with review_write_transaction(project_id) as transaction:
            yield transaction
    except _ProspectiveCapacityRefusal as exc:
        from cairn.server.evidence import _load_frozen_snapshot

        # The Apply connection has rolled back and closed before we reacquire the writer lock.
        basis = exc.basis
        assert basis.execution_id is not None and basis.input_snapshot_sha256 is not None
        with review_write_transaction(project_id) as (conn, review):
            try:
                project = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
                fence = _load_project_fence(conn, project_id)
                if project is None or project["created_at"] != basis.project_created_at or fence != exc.fence:
                    raise ValueError("project changed before the capacity hold")
                execution = _load_current_capacity_execution(
                    conn, project_id=project_id, execution_id=basis.execution_id, actor_id=actor_id,
                    project_epoch=fence.project_epoch, generation=fence.decide_generation, fence=fence,
                )
                if execution["input_snapshot_sha256"] != basis.input_snapshot_sha256:
                    raise ValueError("Decision input changed before the capacity hold")
                _load_frozen_snapshot(
                    conn, project_id=project_id, execution_id=basis.execution_id, expected_sha256=basis.input_snapshot_sha256,
                )
                _, retained_sha256, _ = build_decision_snapshot(conn, project)
                if retained_sha256 != exc.retained_snapshot_sha256:
                    raise ValueError("retained projection changed before the capacity hold")
                require_active_decision(
                    conn, project_id=project_id, execution_id=basis.execution_id, project_epoch=fence.project_epoch,
                    generation=fence.decide_generation, owner_actor=actor_id, worker=execution["worker"], now=utcnow(),
                )
            except (HTTPException, KeyError, RecursionError, sqlite3.Error, TypeError, ValueError) as check_error:
                raise capacity_review_refusal() from check_error
            review.refuse_capacity(basis)
            raise capacity_review_refusal()


def apply_plan_delta(
    *,
    project_id: str,
    execution_id: str,
    body: PlanDeltaRequest,
    project_epoch: int,
    generation: int,
    actor_id: str,
    submission_key: str,
) -> PlanCommitResult:
    path = f"/projects/{project_id}/decisions/{execution_id}/apply"
    body_value = body.model_dump(mode="json", by_alias=True)
    try:
        canonical_body = canonical_json_bytes(body_value)
        if len(canonical_body) > _MAX_PLAN_BODY_BYTES:
            raise _apply_error(413, "PLAN_DELTA_TOO_LARGE", "PlanDelta request exceeds 1 MiB")
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=body_value,
            identity={
                "execution_id": execution_id,
                "project_epoch": project_epoch,
                "generation": generation,
                "snapshot_sha256": body.basis.snapshot_sha256,
                "knowledge_revision": body.basis.knowledge_revision,
                "event_seq": body.basis.event_seq,
            },
            expected_planning_revision=body.basis.planning_revision,
            expected_project_epoch=project_epoch,
        )
    except rfc8785.CanonicalizationError as exc:
        raise _apply_error(422, "INVALID_PLAN_DELTA", "Request cannot be canonicalized") from exc

    with _apply_review_transaction(project_id, actor_id) as (conn, review):
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
        except IdempotencyConflict as exc:
            raise _idempotency_conflict(exc) from exc
        except (
            json.JSONDecodeError,
            RecursionError,
            sqlite3.Error,
            TypeError,
            UnicodeError,
            ValueError,
        ) as exc:
            raise _invalid_apply_receipt() from exc
        if receipt is not None:
            commit, metadata = _validate_apply_replay(
                conn,
                receipt=receipt,
                delta=body,
                project_id=project_id,
                execution_id=execution_id,
                project_epoch=project_epoch,
                generation=generation,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
            )
            return PlanCommitResult(commit=commit, metadata=metadata, replayed=True)

        key_digest = hashlib.sha256(submission_key.encode("utf-8")).hexdigest()
        try:
            terminal_rows = _load_apply_replay_events(
                conn,
                project_id=project_id,
                execution_id=execution_id,
                event_types=("decision.applied", "decision.incomplete"),
            )
        except (
            RecursionError,
            sqlite3.Error,
            TypeError,
            UnicodeError,
            ValueError,
        ) as exc:
            raise _invalid_apply_receipt() from exc
        if terminal_rows:
            raise _invalid_apply_receipt()
        try:
            continuation_rows = _load_apply_replay_events(
                conn,
                project_id=project_id,
                execution_id=execution_id,
                event_types=("decision.continue_required",),
            )
        except (
            RecursionError,
            sqlite3.Error,
            TypeError,
            UnicodeError,
            ValueError,
        ) as exc:
            raise _invalid_apply_receipt() from exc
        if continuation_rows:
            raise _invalid_apply_receipt()
        try:
            existing_child_seqs = _model_child_event_seqs_for_execution(
                conn, project_id=project_id, execution_id=execution_id
            )
        except (
            RecursionError,
            sqlite3.Error,
            TypeError,
            UnicodeError,
            ValueError,
        ) as exc:
            raise _invalid_apply_receipt() from exc
        if existing_child_seqs:
            raise _invalid_apply_receipt()

        from cairn.server.evidence import (
            _RelationHistoryLimit,
            _load_frozen_snapshot,
            _load_relation_history,
            _post_apply_revisions_match,
            _relation_ref_exists,
            _validate_evidence_revision_anchor_at_basis,
            build_evidence_view,
            classify_model_candidates,
            model_candidate_envelope_sha256,
            validate_frozen_candidate_refs,
        )

        execution = _load_apply_execution(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            actor_id=actor_id,
        )
        basis = _decision_basis_from_execution(execution)
        try:
            snapshot = _load_frozen_snapshot(
                conn,
                project_id=project_id,
                execution_id=execution_id,
                expected_sha256=execution["input_snapshot_sha256"],
            )
        except (
            KeyError,
            RecursionError,
            sqlite3.Error,
            TypeError,
            UnicodeError,
            ValueError,
            ValidationError,
        ) as exc:
            raise _apply_error(
                409,
                "UNRESOLVED_DECISION_AUTHORITY",
                "Decision snapshot authority is invalid",
            ) from exc
        if snapshot.project.id != project_id or snapshot.project.project_epoch != project_epoch:
            raise _apply_error(
                409,
                "UNRESOLVED_DECISION_AUTHORITY",
                "Decision snapshot identity is invalid",
            )
        if body.basis.model_dump(mode="json") != basis:
            raise _apply_error(
                409,
                "STALE_DECISION_FENCE",
                "PlanDelta basis does not match the stored Decision input",
            )
        review.prepare_fresh_work()
        # Caller authority is determined solely from the frozen snapshot.  Do
        # this before reading mutable graph storage so an unknown submitted ID
        # cannot be misreported as Project corruption.
        try:
            frozen_result_kind = validate_plan_delta(
                snapshot,
                body,
                quarantined_step_ids=set(snapshot.reconciliation_required_step_ids),
            )
            if body.conflict_candidates:
                validate_frozen_candidate_refs(snapshot, body.conflict_candidates)
        except (HTTPException, KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
            detail = exc.detail if isinstance(exc, HTTPException) else (
                "Conflict candidate references are invalid in the frozen Decision input"
            )
            raise _apply_error(409, "INVALID_PLAN_DELTA", str(detail)) from exc

        try:
            pre_cas_fence = _load_project_fence(conn, project_id)
        except (sqlite3.Error, TypeError, UnicodeError, ValueError) as exc:
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Stored Project history cannot be decoded safely",
            ) from exc
        live_authority = _validate_live_project_authority_storage(conn, project_id)
        _validate_live_project_transition(
            pre_cas_fence,
            basis_project_epoch=project_epoch,
            basis_generation=generation,
            basis_knowledge_revision=basis["knowledge_revision"],
            basis_planning_revision=basis["planning_revision"],
            basis_event_seq=basis["event_seq"],
        )
        _validate_live_execution_authority(conn, execution, live_authority, pre_cas_fence)
        now = utcnow()
        decision_authority_stale = False
        try:
            require_active_decision(
                conn,
                project_id=project_id,
                execution_id=execution_id,
                project_epoch=project_epoch,
                generation=generation,
                owner_actor=actor_id,
                worker=execution["worker"],
                now=now,
            )
        except HTTPException:
            # Continue bounded graph/evidence validation so corruption cannot be
            # misclassified as releasable staleness.
            decision_authority_stale = True
        # Diagnose SQLite-only K storage before constructing wire-bounded models;
        # exact result/event capacity is computed after PlanDelta validation.
        if pre_cas_fence.knowledge_revision > _IJSON_MAX_INTEGER:
            raise _apply_error(
                409,
                "PROJECT_REVISION_LIMIT",
                "Project revision exceeds the serialized protocol boundary",
            )

        try:
            live_relation_history = _load_relation_history(
                conn,
                project_id,
                load_commitments=True,
            )
        except _RelationHistoryLimit as exc:
            raise _apply_error(
                413,
                "EVIDENCE_PROJECTION_TOO_LARGE",
                "Evidence relation history exceeds the bounded projection policy",
            ) from exc
        except (
            KeyError,
            TypeError,
            UnicodeError,
            ValueError,
            ValidationError,
        ) as exc:
            raise _apply_error(
                409,
                "INVALID_EVIDENCE_HISTORY",
                "Stored evidence history cannot be projected safely",
            ) from exc
        if (actor_id, key_digest) in live_relation_history.commitment_prefix.commitments:
            raise _invalid_apply_receipt()

        frozen_relation_views = (
            tuple(snapshot.evidence.relations)
            if snapshot.evidence is not None
            and snapshot.evidence.policy == "rabbit:evidence-current-use:v2"
            else ()
        )
        try:
            frozen_relation_history = _load_relation_history(
                conn,
                project_id,
                through_event_seq=basis["event_seq"],
                load_commitments=True,
            )
        except _RelationHistoryLimit as exc:
            raise _apply_error(
                413,
                "EVIDENCE_PROJECTION_TOO_LARGE",
                "Frozen relation history exceeds the bounded projection policy",
            ) from exc
        except (
            KeyError,
            TypeError,
            UnicodeError,
            ValueError,
            ValidationError,
        ) as exc:
            raise _apply_error(
                409,
                "INVALID_EVIDENCE_HISTORY",
                "Frozen relation history cannot be projected safely",
            ) from exc
        if frozen_relation_history.views != frozen_relation_views:
            raise _apply_error(
                409,
                "INVALID_EVIDENCE_HISTORY",
                "Stored relation evidence differs within the frozen Decision basis",
            )
        relation_basis_changed = live_relation_history.views != frozen_relation_views
        planning_basis_changed = (
            pre_cas_fence.project_epoch != project_epoch
            or pre_cas_fence.decide_generation != generation
            or pre_cas_fence.planning_revision != basis["planning_revision"]
        )
        candidate_classifications = ()
        if body.conflict_candidates:
            try:
                for proposal in body.conflict_candidates:
                    if any(
                        conn.execute(
                            "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
                            (project_id, fact_id),
                        ).fetchone() is None
                        for fact_id in proposal.fact_ids
                    ) or not _relation_ref_exists(conn, project_id, proposal.evidence_ref):
                        raise ValueError("frozen candidate reference disappeared from Project storage")
                candidate_classifications = classify_model_candidates(
                    body.conflict_candidates, live_relation_history.sequence
                )
            except (KeyError, sqlite3.Error, TypeError, UnicodeError, ValueError, ValidationError) as exc:
                raise _apply_error(
                    409,
                    "INVALID_PROJECT_HISTORY",
                    "A frozen conflict candidate reference is unavailable in current storage",
                ) from exc
            new_candidate_count = sum(
                item.status == "recorded" for item in candidate_classifications
            )
            if len(live_relation_history.sequence) + new_candidate_count > MAX_EVIDENCE_RELATION_EVENTS:
                raise _apply_error(
                    409,
                    "EVIDENCE_RELATION_LIMIT",
                    "Evidence relation history exceeds its limit",
                )
        quarantined_step_ids = {
            row["id"]
            for row in conn.execute(
                "SELECT id FROM steps WHERE project_id = ? AND reconciliation_required = 1",
                (project_id,),
            ).fetchall()
        }
        try:
            execute_overlap_stale = _validate_live_plan_references(
                conn,
                project_id=project_id,
                snapshot=snapshot,
                delta=body,
                basis_knowledge_revision=basis["knowledge_revision"],
                basis_planning_revision=basis["planning_revision"],
                basis_event_seq=basis["event_seq"],
                live_project_epoch=pre_cas_fence.project_epoch,
                live_knowledge_revision=pre_cas_fence.knowledge_revision,
                live_planning_revision=pre_cas_fence.planning_revision,
                live_event_seq=pre_cas_fence.event_seq,
                quarantined_step_ids=quarantined_step_ids,
            )
        except sqlite3.Error as exc:
            raise _apply_error(
                409, "INVALID_PROJECT_HISTORY", "Frozen graph references cannot be validated"
            ) from exc
        # Frozen caller validity was established once above.  A proved live
        # lifecycle may make that valid request stale, but cannot retroactively
        # turn it into an invalid PlanDelta.
        try:
            steps_to_create, skipped_keys = _partition_step_creates(
                conn, project_id, body.steps, relations=live_relation_history.state,
            )
        except (RecursionError, sqlite3.Error, TypeError, ValueError) as exc:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Step and test history cannot be checked for duplicates") from exc
        duplicate_only = body.is_duplicate_only(skipped_keys)
        result_kind = frozen_result_kind
        if duplicate_only:
            # Acknowledge the input without requesting a retry on the same basis.
            result_kind = (
                "work_remains" if has_execute_frontier(conn, project_id, include_in_progress=True)
                else "terminal_limitation"
            )

        completed_goal_id = (
            body.completion.goal_id if body.completion is not None else None
        )
        continuation_required = False
        final_project_completion = False
        if result_kind == "completion":
            assert completed_goal_id is not None
            has_other_active_goal = conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND status = 'active' "
                "AND id != ? LIMIT 1",
                (project_id, completed_goal_id),
            ).fetchone()
            # Reserve the event using the post-completion frontier before doing any writes.
            continuation_required = has_other_active_goal is not None and not has_execute_frontier(
                conn, project_id, excluding_goal_id=completed_goal_id,
            )
            final_project_completion = has_other_active_goal is None
            if final_project_completion:
                claimed_frontier = conn.execute(
                    "SELECT 1 FROM steps WHERE project_id = ? AND to_fact_id IS NULL "
                    "AND concluded_at IS NULL AND abandoned = 0 AND (worker IS NOT NULL "
                    "OR last_heartbeat_at IS NOT NULL OR active_execution_id IS NOT NULL) LIMIT 1",
                    (project_id,),
                ).fetchone()
                if claimed_frontier is not None:
                    raise _apply_error(
                        409, "MODEL_LIFECYCLE_CONFLICT",
                        "Final Project completion conflicts with an active Step claim",
                    )
        new_candidate_count = sum(
            item.status == "recorded" for item in candidate_classifications
        )

        advances_planning = result_kind in {"mutations", "completion"}
        required_event_slots = 1 + new_candidate_count + int(continuation_required)
        if pre_cas_fence.event_seq > _IJSON_MAX_INTEGER - required_event_slots:
            raise _apply_error(
                409,
                "EVENT_SEQUENCE_LIMIT",
                "Decision result event sequence exceeds the storage boundary",
            )
        if advances_planning and pre_cas_fence.planning_revision >= _IJSON_MAX_INTEGER:
            raise _apply_error(
                409,
                "PROJECT_REVISION_LIMIT",
                "Project planning revision cannot be advanced further",
            )
        if final_project_completion and pre_cas_fence.project_epoch >= _IJSON_MAX_INTEGER:
            raise _apply_error(
                409,
                "PROJECT_EPOCH_LIMIT",
                "Project epoch cannot be advanced further",
            )
        try:
            prewrite_counters = _load_scoped_counter_state(conn, project_id)
        except (sqlite3.Error, TypeError, ValueError) as exc:
            raise _apply_error(409, "GRAPH_WRITE_BLOCKED", "Project scoped counters are invalid") from exc
        expected_counters = dict(prewrite_counters)
        if steps_to_create:
            expected_counters["step"] = expected_counters.get("step", 0) + len(steps_to_create)
        created_goal_count = sum(
            isinstance(change, PlanSubGoalCreate) for change in body.sub_goals
        )
        if created_goal_count:
            expected_counters["goal"] = expected_counters.get("goal", 0) + created_goal_count
        if any(value > _IJSON_MAX_INTEGER for value in expected_counters.values()):
            raise _apply_error(409, "GRAPH_WRITE_BLOCKED", "Project scoped counter capacity is exhausted")

        # Capacity is diagnosed above without building wire models.  Only after
        # those stable limits are known do we validate the frozen/live commitment
        # anchors and complete authoritative projection before a stale release.
        try:
            _validate_evidence_revision_anchor_at_basis(
                frozen_relation_history.commitment_prefix.revision_anchor,
                event_seq=basis["event_seq"],
                knowledge_revision=basis["knowledge_revision"],
                planning_revision=basis["planning_revision"],
            )
            _validate_evidence_revision_anchor_at_basis(
                live_relation_history.commitment_prefix.revision_anchor,
                event_seq=pre_cas_fence.event_seq,
                knowledge_revision=pre_cas_fence.knowledge_revision,
                planning_revision=pre_cas_fence.planning_revision,
            )
        except (TypeError, ValueError) as exc:
            raise _apply_error(
                409,
                "INVALID_EVIDENCE_HISTORY",
                "Evidence commitment revisions are inconsistent with the Project tip",
            ) from exc
        try:
            live_project_row = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            if live_project_row is None:
                raise ValueError("Project disappeared during live projection")
            _, retained_snapshot_sha256, _ = build_decision_snapshot(
                conn,
                live_project_row,
                evidence_commitment_prefix=live_relation_history.commitment_prefix,
            )
        except HTTPException as exc:
            if (
                isinstance(exc, ProjectionCapacityError) and review.governed
                and not decision_authority_stale and execute_overlap_stale is None
                and not relation_basis_changed and not planning_basis_changed
            ):
                review.refuse_capacity(CapacityBasis(
                    **exc.measurement.model_dump(), source="retained_apply", project_created_at=live_project_row["created_at"],
                    snapshot_sha256=exc.snapshot_sha256, execution_id=execution_id, generation=generation,
                    input_snapshot_sha256=basis["snapshot_sha256"],
                ))
            detail = exc.detail if isinstance(exc.detail, dict) else {}
            projection_code = detail.get("code")
            if projection_code == "EVIDENCE_PROJECTION_TOO_LARGE":
                raise _apply_error(
                    413,
                    "EVIDENCE_PROJECTION_TOO_LARGE",
                    "Live evidence projection exceeds the bounded policy",
                ) from exc
            if projection_code == "INVALID_EVIDENCE_HISTORY":
                raise _apply_error(
                    409,
                    "INVALID_EVIDENCE_HISTORY",
                    "Live evidence projection is invalid",
                ) from exc
            if exc.status_code == 413:
                raise _apply_error(
                    413,
                    "DECISION_SNAPSHOT_TOO_LARGE",
                    "Live Decision snapshot exceeds 8 MiB",
                ) from exc
            if exc.status_code == 422:
                raise _apply_error(
                    422,
                    "INVALID_PROSPECTIVE_PROJECTION",
                    "Live Decision projection cannot be canonicalized",
                ) from exc
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Live Project projection is invalid",
            ) from exc
        except (
            KeyError, RecursionError, sqlite3.Error, TypeError, UnicodeError,
            ValueError, ValidationError,
        ) as exc:
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Live Project projection is invalid",
            ) from exc
        if decision_authority_stale:
            raise _apply_error(
                409,
                "STALE_DECISION_FENCE",
                "Decision authority is no longer current",
            )
        if execute_overlap_stale is not None:
            raise _apply_error(409, "STALE_DECISION_FENCE", execute_overlap_stale)
        if relation_basis_changed:
            raise _apply_error(
                409,
                "STALE_DECISION_FENCE",
                "Decision relation evidence changed after its snapshot",
            )
        if planning_basis_changed:
            raise _apply_error(
                409,
                "STALE_DECISION_FENCE",
                "Decision planning basis is stale",
            )
        predicted_parent_event_seq = pre_cas_fence.event_seq + 1
        result_event_seq = pre_cas_fence.event_seq + required_event_slots

        if new_candidate_count:
            try:
                prospective_start = predicted_parent_event_seq + 1
                prospective_sequence = live_relation_history.sequence + tuple(
                    NormalizedEvidenceRelation(
                        command="conflict_candidate",
                        event_seq=prospective_start + index,
                        fact_ids=tuple(item.proposal.fact_ids),
                    )
                    for index, item in enumerate(
                        candidate
                        for candidate in candidate_classifications
                        if candidate.status == "recorded"
                    )
                )
                reduced = _reduce_evidence_relation_sequence(prospective_sequence)
                if isinstance(reduced, RelationSequenceError):
                    raise ValueError("invalid prospective relation sequence")
            except (KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
                raise _apply_error(
                    409,
                    "INVALID_EVIDENCE_HISTORY",
                    "Prospective evidence history cannot be projected safely",
                ) from exc

        prewrite_project_row = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        prewrite_execution_row = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        if prewrite_project_row is None or prewrite_execution_row is None:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Apply authority rows disappeared")
        updated_step_ids = {update.id for update in body.step_updates}
        retained_step_storage = {
            row["id"]: dict(row)
            for row in conn.execute(
                "SELECT * FROM steps WHERE project_id = ? ORDER BY id", (project_id,)
            ).fetchall()
            if row["id"] not in updated_step_ids
        }
        expected_step_generations: dict[str, int] = {}
        for update in body.step_updates:
            generation_rows = conn.execute(
                "SELECT typeof(generation) AS storage_type, generation FROM steps "
                "WHERE project_id = ? AND id = ? LIMIT 2",
                (project_id, update.id),
            ).fetchall()
            if (
                len(generation_rows) != 1
                or generation_rows[0]["storage_type"] != "integer"
                or type(generation_rows[0]["generation"]) is not int
                or not 0 <= generation_rows[0]["generation"] <= _IJSON_MAX_INTEGER
            ):
                raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Step generation storage is invalid")
            expected_step_generations[update.id] = generation_rows[0]["generation"]
        outcome = "incomplete" if result_kind == "terminal_limitation" else "planned"
        event_type = "decision.incomplete" if outcome == "incomplete" else "decision.applied"
        expected_project_storage = dict(prewrite_project_row)
        expected_project_storage.update({
            "planning_revision": pre_cas_fence.planning_revision + int(advances_planning),
            "acknowledged_knowledge_revision": basis["knowledge_revision"],
            "acknowledged_decision_event_seq": basis["event_seq"],
            "event_seq": result_event_seq,
            "decide_worker": None, "decide_trigger": None,
            "decide_started_at": None, "decide_last_heartbeat_at": None,
        })
        if final_project_completion:
            expected_project_storage.update({
                "status": "completed",
                "project_epoch": project_epoch + 1,
            })
        expected_execution_storage = dict(prewrite_execution_row)
        expected_execution_storage.update({
            "status": "succeeded", "outcome": outcome, "reason": event_type,
            "finished_at": now,
        })

        project_cas = _execute_graph_write(
            conn,
            "UPDATE projects SET planning_revision = planning_revision + ?, "
            "acknowledged_knowledge_revision = ?, acknowledged_decision_event_seq = ? "
            "WHERE id = ? AND protocol_mode = 'strict_v1' AND status = 'active' "
            "AND typeof(project_epoch) = ? AND project_epoch = ? "
            "AND typeof(knowledge_revision) = ? AND knowledge_revision = ? "
            "AND typeof(planning_revision) = ? AND planning_revision = ? "
            "AND typeof(event_seq) = ? AND event_seq = ? "
            "AND typeof(decide_generation) = ? AND decide_generation = ? "
            "AND decide_worker = ?",
            (
                int(advances_planning),
                basis["knowledge_revision"],
                basis["event_seq"],
                project_id,
                "integer",
                pre_cas_fence.project_epoch,
                "integer",
                pre_cas_fence.knowledge_revision,
                "integer",
                pre_cas_fence.planning_revision,
                "integer",
                pre_cas_fence.event_seq,
                "integer",
                pre_cas_fence.decide_generation,
                execution["worker"],
            ),
        )
        if project_cas.rowcount != 1:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Project fence changed after apply preflight")

        pre_graph_fence = _require_project_fence(
            conn,
            project_id,
            expected=_ProjectFence(
                project_epoch=pre_cas_fence.project_epoch,
                knowledge_revision=pre_cas_fence.knowledge_revision,
                planning_revision=(
                    pre_cas_fence.planning_revision + int(advances_planning)
                ),
                event_seq=pre_cas_fence.event_seq,
                decide_generation=pre_cas_fence.decide_generation,
            ),
            message="Project fence changed during Decision compare-and-swap",
        )

        created_steps: dict[str, str] = {}
        created_goals: dict[str, str] = {}
        project_completed = False
        if result_kind == "mutations":
            for proposed in steps_to_create:
                step_id = _allocate_graph_id(next_step_id, conn, project_id)
                created_steps[proposed.client_key] = step_id
                _execute_graph_write(
                    conn,
                    "INSERT INTO steps "
                    "(id, project_id, to_fact_id, description, goal_id, priority, creator, worker, "
                    "last_heartbeat_at, created_at, concluded_at, abandoned, "
                    "test_key, test_question, test_method, test_condition_fact_ids) "
                    "VALUES (?, ?, NULL, ?, ?, ?, ?, NULL, NULL, ?, NULL, 0, ?, ?, ?, ?)",
                    (
                        step_id,
                        project_id,
                        proposed.description,
                        proposed.goal_id,
                        proposed.priority,
                        execution["worker"],
                        now,
                        proposed.test_key,
                        proposed.test_question,
                        proposed.test_method,
                        json.dumps(proposed.test_condition_fact_ids, separators=(",", ":"))
                        if proposed.test_condition_fact_ids is not None else None,
                    ),
                )
                _executemany_graph_write(
                    conn,
                    "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, ?)",
                    [(step_id, project_id, fact_id) for fact_id in proposed.from_],
                )
            for update in body.step_updates:
                if update.priority is not None:
                    changed = _execute_graph_write(
                        conn,
                        "UPDATE steps SET priority = ? WHERE id = ? AND project_id = ? "
                        "AND to_fact_id IS NULL AND concluded_at IS NULL AND abandoned = 0 "
                        "AND worker IS NULL",
                        (update.priority, update.id, project_id),
                    )
                else:
                    changed = _execute_graph_write(
                        conn,
                        "UPDATE steps SET abandoned = 1 WHERE id = ? AND project_id = ? "
                        "AND to_fact_id IS NULL AND concluded_at IS NULL AND abandoned = 0 "
                        "AND worker IS NULL",
                        (update.id, project_id),
                    )
                if changed.rowcount != 1:
                    raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Step changed during Decision apply")
            for change in body.sub_goals:
                if isinstance(change, PlanSubGoalCreate):
                    goal_id = _allocate_graph_id(next_goal_id, conn, project_id)
                    created_goals[change.client_key] = goal_id
                    _execute_graph_write(
                        conn,
                        "INSERT INTO goals "
                        "(id, project_id, description, parent_goal_id, status, priority, created_at, completed_at) "
                        "VALUES (?, ?, ?, ?, 'active', ?, ?, NULL)",
                        (
                            goal_id,
                            project_id,
                            change.description,
                            change.parent_goal_id,
                            change.priority,
                            now,
                        ),
                    )
                else:
                    deleted = _execute_graph_write(
                        conn,
                        "DELETE FROM goals WHERE id = ? AND project_id = ? AND status = 'active' "
                        "AND parent_goal_id IS NOT NULL "
                        "AND NOT EXISTS (SELECT 1 FROM goals child WHERE child.project_id = ? "
                        "AND child.parent_goal_id = ?) "
                        "AND NOT EXISTS (SELECT 1 FROM steps WHERE steps.project_id = ? "
                        "AND steps.goal_id = ?)",
                        (change.id, project_id, project_id, change.id, project_id, change.id),
                    )
                    if deleted.rowcount != 1:
                        raise _apply_error(409, "INVALID_PROJECT_HISTORY", "A frozen Goal changed during Decision apply")
        elif result_kind == "completion":
            assert body.completion is not None
            completed_goal_id = body.completion.goal_id
            completed = _execute_graph_write(
                conn,
                "UPDATE goals SET status = 'completed', completed_at = ?, "
                "completion_description = ?, completed_by = ? "
                "WHERE id = ? AND project_id = ? AND status = 'active'",
                (
                    now,
                    body.completion.description,
                    execution["worker"],
                    completed_goal_id,
                    project_id,
                ),
            )
            if completed.rowcount != 1:
                raise _apply_error(409, "INVALID_PROJECT_HISTORY", "The frozen completion Goal changed during Decision apply")
            _executemany_graph_write(
                conn,
                "INSERT INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, ?)",
                [(completed_goal_id, project_id, fact_id) for fact_id in body.completion.from_],
            )
            active_goal = conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND status = 'active' LIMIT 1",
                (project_id,),
            ).fetchone()
            if active_goal is None:
                completed_project = _execute_graph_write(
                    conn,
                    "UPDATE projects SET status = 'completed', project_epoch = project_epoch + 1 "
                    "WHERE id = ? AND status = 'active' AND project_epoch = ? "
                    "AND project_epoch < ?",
                    (project_id, project_epoch, _IJSON_MAX_INTEGER),
                )
                if completed_project.rowcount != 1:
                    raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Project status changed during completion")
                project_completed = True

        try:
            _verify_applied_graph_mutations(
                conn,
                project_id=project_id,
                snapshot=snapshot,
                delta=body,
                steps_to_create=steps_to_create,
                created_steps=created_steps,
                created_goals=created_goals,
                worker=execution["worker"],
                applied_at=now,
                expected_step_generations=expected_step_generations,
            )
            if _load_scoped_counter_state(conn, project_id) != expected_counters:
                raise ValueError("Project scoped counters differ from allocated graph IDs")
        except (KeyError, RecursionError, sqlite3.Error, TypeError, ValueError) as exc:
            raise _apply_error(
                409, "GRAPH_WRITE_BLOCKED", "Stored Project graph differs from the PlanDelta"
            ) from exc

        terminal = _execute_graph_write(
            conn,
            "UPDATE executions SET status = 'succeeded', outcome = ?, reason = ?, finished_at = ? "
            "WHERE execution_id = ? AND project_id = ? AND kind = 'decide' "
            "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
            "AND status IN ('claimed', 'running') AND revoked_at IS NULL",
            (
                outcome,
                event_type,
                now,
                execution_id,
                project_id,
                actor_id,
                project_epoch,
                generation,
            ),
        )
        display = _execute_graph_write(
            conn,
            "UPDATE projects SET decide_worker = NULL, decide_trigger = NULL, "
            "decide_started_at = NULL, decide_last_heartbeat_at = NULL "
            "WHERE id = ? AND decide_generation = ? AND decide_worker = ?",
            (project_id, generation, execution["worker"]),
        )
        if terminal.rowcount != 1 or display.rowcount != 1:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Decision identity changed during apply")

        if result_kind == "completion":
            has_active_goal = conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND status = 'active' LIMIT 1",
                (project_id,),
            ).fetchone()
            actual_continuation_required = (
                has_active_goal is not None and not has_execute_frontier(conn, project_id)
            )
            if actual_continuation_required != continuation_required:
                raise _apply_error(
                    409,
                    "INVALID_PROJECT_HISTORY",
                    "Project graph changed while staging Decision completion",
                )

        expected_staged_fence = _ProjectFence(
            project_epoch=project_epoch + int(project_completed),
            knowledge_revision=pre_graph_fence.knowledge_revision,
            planning_revision=pre_graph_fence.planning_revision,
            event_seq=pre_graph_fence.event_seq,
            decide_generation=generation,
        )
        staged_fence = _require_project_fence(
            conn,
            project_id,
            expected=expected_staged_fence,
            message="Project fence changed while staging Decision result",
        )
        if not _post_apply_revisions_match(
            basis_event_seq=basis["event_seq"],
            basis_knowledge_revision=basis["knowledge_revision"],
            basis_planning_revision=basis["planning_revision"],
            parent_event_seq=predicted_parent_event_seq,
            result_knowledge_revision=staged_fence.knowledge_revision,
            result_planning_revision=staged_fence.planning_revision,
            result_kind=result_kind,
        ):
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Decision result revisions do not match its frozen basis",
            )

        project_row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        if project_row is None:
            raise _apply_error(409, "INVALID_PROJECT_HISTORY", "Project disappeared during Decision apply")
        applied_event_seq = predicted_parent_event_seq
        new_candidates = [
            item for item in candidate_classifications if item.status == "recorded"
        ]
        child_event_seqs = list(range(
            applied_event_seq + 1,
            applied_event_seq + 1 + len(new_candidates),
        ))
        continue_event_seq = (
            applied_event_seq + len(new_candidates) + 1
            if continuation_required
            else None
        )
        candidate_results: list[ConflictCandidateCommitResult] | None = None
        if body.conflict_candidates:
            next_new_index = 0
            candidate_results = []
            for item in candidate_classifications:
                event_seq = item.event_seq
                if item.status == "recorded":
                    event_seq = child_event_seqs[next_new_index]
                    next_new_index += 1
                if event_seq is None:
                    raise RuntimeError("candidate classification has no authoritative event")
                candidate_results.append(ConflictCandidateCommitResult(
                    fact_ids=item.proposal.fact_ids,
                    status=item.status,
                    event_seq=event_seq,
                ))

        child_payloads: list[ModelConflictCandidateEventPayload] = []
        model_conflict_batch: ModelConflictBatchManifest | None = None
        if new_candidates:
            if body.candidate_model is None:
                raise RuntimeError("candidate model provenance is missing")
            for item, event_seq in zip(new_candidates, child_event_seqs, strict=True):
                child_payloads.append(ModelConflictCandidateEventPayload(
                    command="conflict_candidate",
                    authority="model_proposal",
                    fact_ids=item.proposal.fact_ids,
                    evidence_ref=item.proposal.evidence_ref,
                    reason=item.proposal.reason,
                    knowledge_revision=staged_fence.knowledge_revision,
                    planning_revision=staged_fence.planning_revision,
                    event_seq=event_seq,
                    project_epoch=project_epoch,
                    generation=generation,
                    input_basis=body.basis,
                    parent_event_seq=applied_event_seq,
                    model_source=body.candidate_model,
                    apply_request_hash=request_hash,
                    apply_key_sha256=key_digest,
                ))
            model_conflict_batch = ModelConflictBatchManifest(
                version=1,
                knowledge_revision=staged_fence.knowledge_revision,
                planning_revision=staged_fence.planning_revision,
                children=[
                    {
                        "event_seq": payload.event_seq,
                        "envelope_sha256": model_candidate_envelope_sha256(
                            project_id=project_id,
                            execution_id=execution_id,
                            event_seq=payload.event_seq,
                            actor_id=actor_id,
                            created_at=now,
                            payload=payload,
                        ),
                    }
                    for payload in child_payloads
                ],
            )

        project = project_meta_from_row(project_row).model_copy(
            update={"project_epoch": staged_fence.project_epoch}
        )
        commit = PlanCommit(
            execution_id=execution_id,
            outcome=outcome,
            project=project,
            created_steps=created_steps,
            created_goals=created_goals,
            knowledge_revision=staged_fence.knowledge_revision,
            planning_revision=staged_fence.planning_revision,
            event_seq=result_event_seq,
            acknowledged_knowledge_revision=basis["knowledge_revision"],
            acknowledged_decision_event_seq=basis["event_seq"],
            skipped_duplicate_step_keys=skipped_keys or None,
            conflict_candidate_results=candidate_results,
        )
        response_sha256 = hashlib.sha256(
            canonical_json_bytes(commit.model_dump(mode="json", by_alias=True))
        ).hexdigest()
        try:
            recorded_applied_event_seq = _record_decision_event(
                conn,
                project_id=project_id,
                event_type=event_type,
                execution_id=execution_id,
                actor_id=actor_id,
                created_at=now,
                payload=_plan_event_payload(
                    execution_id=execution_id,
                    outcome=outcome,
                    result_kind=result_kind,
                    basis=basis,
                    created_steps=created_steps,
                    created_goals=created_goals,
                    request_hash=request_hash,
                    submission_key_sha256=key_digest,
                    response_sha256=response_sha256,
                    model_conflict_batch=model_conflict_batch,
                ),
            )
        except (HTTPException, RuntimeError, sqlite3.Error) as exc:
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Project storage failed while recording Decision result events",
            ) from exc
        if recorded_applied_event_seq != applied_event_seq:
            raise _apply_error(
                409, "INVALID_PROJECT_HISTORY", "Project event sequence changed during Decision apply"
            )
        for payload in child_payloads:
            try:
                recorded_child_event_seq = _record_decision_event(
                    conn,
                    project_id=project_id,
                    event_type="evidence.relation.model_conflict_candidate",
                    execution_id=execution_id,
                    actor_id=actor_id,
                    created_at=now,
                    payload=payload.model_dump(mode="json"),
                )
            except (HTTPException, RuntimeError, sqlite3.Error) as exc:
                raise _apply_error(
                    409,
                    "INVALID_PROJECT_HISTORY",
                    "Project storage failed while recording Decision result events",
                ) from exc
            if recorded_child_event_seq != payload.event_seq:
                raise _apply_error(
                    409, "INVALID_PROJECT_HISTORY", "Project event sequence changed during Decision apply"
                )
        if continuation_required:
            try:
                recorded_continue_event_seq = _record_decision_event(
                    conn,
                    project_id=project_id,
                    event_type="decision.continue_required",
                    execution_id=execution_id,
                    actor_id=actor_id,
                    created_at=now,
                    payload={
                        "reason": "active_goals_without_frontier",
                        "completed_goal_id": completed_goal_id,
                    },
                )
            except (HTTPException, RuntimeError, sqlite3.Error) as exc:
                raise _apply_error(
                    409,
                    "INVALID_PROJECT_HISTORY",
                    "Project storage failed while recording Decision result events",
                ) from exc
            if recorded_continue_event_seq != continue_event_seq:
                raise _apply_error(
                    409, "INVALID_PROJECT_HISTORY", "Project event sequence changed during Decision apply"
                )
        final_fence = _ProjectFence(
            project_epoch=staged_fence.project_epoch,
            knowledge_revision=staged_fence.knowledge_revision,
            planning_revision=staged_fence.planning_revision,
            event_seq=result_event_seq,
            decide_generation=generation,
        )
        _require_project_fence(
            conn,
            project_id,
            expected=final_fence,
            message="Project fence changed while recording Decision result events",
        )

        staged_project = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        if staged_project is None:
            raise _apply_error(
                409, "INVALID_PROJECT_HISTORY", "Project disappeared during Decision apply"
            )
        def prospective_refusal(measurement: CapacityMeasurement, snapshot_sha256: str | None) -> _ProspectiveCapacityRefusal:
            return _ProspectiveCapacityRefusal(CapacityBasis(
                **measurement.model_dump(), source="prospective_apply", project_created_at=live_project_row["created_at"],
                snapshot_sha256=snapshot_sha256, execution_id=execution_id, generation=generation,
                input_snapshot_sha256=basis["snapshot_sha256"], apply_request_sha256=request_hash,
            ), pre_cas_fence, retained_snapshot_sha256)

        try:
            _, staged_sha256, staged_detail = build_decision_snapshot(conn, staged_project)
        except HTTPException as exc:
            if isinstance(exc, ProjectionCapacityError) and review.governed:
                raise prospective_refusal(exc.measurement, exc.snapshot_sha256) from exc
            detail = exc.detail if isinstance(exc.detail, dict) else {}
            projection_code = detail.get("code")
            if projection_code == "INVALID_EVIDENCE_HISTORY":
                code = "INVALID_EVIDENCE_HISTORY"
                message = "Prospective evidence history cannot be projected safely"
            elif projection_code == "EVIDENCE_PROJECTION_TOO_LARGE":
                code = "EVIDENCE_PROJECTION_TOO_LARGE"
                message = "Prospective evidence projection exceeds the bounded policy"
            elif exc.status_code == 413:
                code = "DECISION_SNAPSHOT_TOO_LARGE"
                message = "Prospective Decision snapshot exceeds 8 MiB"
            else:
                code = "INVALID_PROSPECTIVE_PROJECTION"
                message = "Prospective Decision projection is invalid"
            raise _apply_error(exc.status_code, code, message) from exc

        if review.governed:
            try:
                prefix = measure_selected_decision_required_prefix(_capacity_frozen_snapshot(
                    staged_detail, execution_id=execution_id, generation=generation, snapshot_sha256=staged_sha256,
                    knowledge_revision=final_fence.knowledge_revision, planning_revision=final_fence.planning_revision,
                    event_seq=final_fence.event_seq,
                ))
            except DecisionContextBudgetError as exc:
                if exc.measurement is not None:
                    raise prospective_refusal(exc.measurement, staged_sha256) from exc
                raise _apply_error(422, "INVALID_PROSPECTIVE_PROJECTION", "Prospective Decision context is invalid") from exc
            except (KeyError, TypeError, ValueError) as exc:
                raise _apply_error(422, "INVALID_PROSPECTIVE_PROJECTION", "Prospective Decision context is invalid") from exc
            if prefix.utf8_bytes >= _REQUIRED_CONTEXT_WARNING_BYTES:
                LOG.warning(
                    "Decision context capacity warning project=%s source=prospective_apply snapshot_sha256=%s "
                    "required_utf8_bytes=%d warning_utf8_bytes=%d component_counts=%s",
                    project_id, staged_sha256, prefix.utf8_bytes, _REQUIRED_CONTEXT_WARNING_BYTES, prefix.component_counts,
                )

        staged_active_goals_remain = conn.execute(
            "SELECT 1 FROM goals WHERE project_id = ? AND status = 'active' LIMIT 1",
            (project_id,),
        ).fetchone() is not None
        include_in_progress = result_kind != "completion"
        staged_frontier_remains = has_execute_frontier(
            conn, project_id, include_in_progress=include_in_progress,
        )
        metadata = {
            **_metadata_from_execution(execution),
            "command": "apply",
            "outcome": outcome,
            "event_type": event_type,
            "result_kind": result_kind,
            "input_basis": basis,
            "applied_event_seq": applied_event_seq,
            "continue_event_seq": continue_event_seq,
            "completed_goal_id": completed_goal_id,
            "created_steps": created_steps,
            "created_goals": created_goals,
            "result_knowledge_revision": commit.knowledge_revision,
            "result_planning_revision": commit.planning_revision,
            "result_event_seq": commit.event_seq,
            "acknowledged_knowledge_revision": commit.acknowledged_knowledge_revision,
            "acknowledged_decision_event_seq": commit.acknowledged_decision_event_seq,
            "result_project": project.model_dump(mode="json"),
            "response_sha256": response_sha256,
        }
        if skipped_keys:
            metadata["skipped_duplicate_step_keys"] = skipped_keys
        if body.conflict_candidates:
            metadata.update({
                "conflict_candidates": [
                    proposal.model_dump(mode="json")
                    for proposal in body.conflict_candidates
                ],
                "candidate_model": body.candidate_model.model_dump(mode="json"),
                "conflict_candidate_results": [
                    result.model_dump(mode="json") for result in candidate_results
                ],
            })
        try:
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
                response_body=commit.model_dump(mode="json", by_alias=True),
                response_meta=metadata,
                created_at=now,
                json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
        except ReceiptJsonTooLarge as exc:
            raise _apply_error(
                413,
                "APPLY_RECEIPT_TOO_LARGE",
                "Apply response exceeds the receipt replay limit",
            ) from exc
        except ReceiptStorageError as exc:
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Project storage removed the just-written Decision receipt",
            ) from exc
        except (IdempotencyConflict, RuntimeError, sqlite3.Error, TypeError, ValueError) as exc:
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Project storage failed while recording the Decision receipt",
            ) from exc
        _require_project_fence(
            conn,
            project_id,
            expected=final_fence,
            message="Project fence changed while recording Decision receipt",
        )
        try:
            expected_event_interval = [
                (applied_event_seq, event_type, execution_id),
                *[
                    (event_seq, "evidence.relation.model_conflict_candidate", execution_id)
                    for event_seq in child_event_seqs
                ],
                *(
                    [(continue_event_seq, "decision.continue_required", execution_id)]
                    if continue_event_seq is not None else []
                ),
            ]
            _validate_fresh_apply_event_interval(
                conn,
                project_id=project_id,
                start_event_seq=pre_cas_fence.event_seq,
                final_event_seq=final_fence.event_seq,
                expected=expected_event_interval,
            )
            stored_receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=APPLY_RECEIPT_JSON_CODEC,
            )
            if stored_receipt is None:
                raise ValueError("just-written Apply receipt disappeared")
            replay_commit, replay_metadata = _validate_apply_replay(
                conn,
                receipt=stored_receipt,
                delta=body,
                project_id=project_id,
                execution_id=execution_id,
                project_epoch=project_epoch,
                generation=generation,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
            )
            if (
                not _strict_equal(
                    replay_commit.model_dump(mode="json", by_alias=True),
                    commit.model_dump(mode="json", by_alias=True),
                )
                or not _strict_equal(replay_metadata, metadata)
            ):
                raise ValueError("just-written Apply receipt differs from the in-memory commit")
            final_row = conn.execute(
                f"SELECT *, {_bounded_integer_storage_column('acknowledged_knowledge_revision')}, "
                f"{_bounded_integer_storage_column('acknowledged_decision_event_seq')} "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
            if final_row is None:
                raise ValueError("Project disappeared after Apply receipt")
            acknowledged_knowledge = _decode_bounded_project_integer(
                final_row, "acknowledged_knowledge_revision"
            )
            acknowledged_event = _decode_bounded_project_integer(
                final_row, "acknowledged_decision_event_seq"
            )
            final_execution_row = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
            ).fetchone()
            if final_execution_row is None:
                raise ValueError("Decision execution disappeared after Apply receipt")
            final_project = project_meta_from_row(final_row)
            if (
                acknowledged_knowledge != basis["knowledge_revision"]
                or acknowledged_event != basis["event_seq"]
                or {
                    key: final_row[key] for key in expected_project_storage
                } != expected_project_storage
                or dict(final_execution_row) != expected_execution_storage
                or not _strict_equal(
                    final_project.model_dump(mode="json"),
                    commit.project.model_dump(mode="json"),
                )
            ):
                raise ValueError("final Project or execution storage differs from staged Apply")
            _verify_applied_graph_mutations(
                conn,
                project_id=project_id,
                snapshot=snapshot,
                delta=body,
                steps_to_create=steps_to_create,
                created_steps=created_steps,
                created_goals=created_goals,
                worker=execution["worker"],
                applied_at=now,
                expected_step_generations=expected_step_generations,
            )
            if _load_scoped_counter_state(conn, project_id) != expected_counters:
                raise ValueError("Project scoped counters changed after Apply receipt")
            final_retained_step_storage = {
                row["id"]: dict(row)
                for row in conn.execute(
                    "SELECT * FROM steps WHERE project_id = ? ORDER BY id", (project_id,)
                ).fetchall()
                if row["id"] in retained_step_storage
            }
            if final_retained_step_storage != retained_step_storage:
                raise ValueError("A retained Step raw tuple changed during Apply")
            final_overlap_stale = _validate_live_plan_references(
                conn,
                project_id=project_id,
                snapshot=snapshot,
                delta=body,
                basis_knowledge_revision=basis["knowledge_revision"],
                basis_planning_revision=basis["planning_revision"],
                basis_event_seq=basis["event_seq"],
                live_project_epoch=final_fence.project_epoch,
                live_knowledge_revision=final_fence.knowledge_revision,
                live_planning_revision=final_fence.planning_revision,
                live_event_seq=final_fence.event_seq,
                quarantined_step_ids=quarantined_step_ids,
                applied=True,
            )
            if final_overlap_stale is not None:
                raise ValueError("A stale Execute overlap survived Apply staging")
            for proposal in body.conflict_candidates:
                if any(
                    conn.execute(
                        "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
                        (project_id, fact_id),
                    ).fetchone() is None
                    for fact_id in proposal.fact_ids
                ) or not _relation_ref_exists(conn, project_id, proposal.evidence_ref):
                    raise ValueError("current conflict candidate reference disappeared")
            final_relation_history = _load_relation_history(
                conn, project_id, load_commitments=True,
            )
            final_project_row = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            if final_project_row is None:
                raise ValueError("Project disappeared after final evidence projection")
            build_decision_snapshot(
                conn, final_project_row,
                evidence_commitment_prefix=final_relation_history.commitment_prefix,
            )
            active_goals_remain = conn.execute(
                "SELECT 1 FROM goals WHERE project_id = ? AND status = 'active' LIMIT 1",
                (project_id,),
            ).fetchone() is not None
            frontier_remains = has_execute_frontier(
                conn, project_id, include_in_progress=include_in_progress,
            )
            if (
                active_goals_remain != staged_active_goals_remain
                or frontier_remains != staged_frontier_remains
            ):
                raise ValueError("Decision outcome predicates changed after receipt persistence")
            if result_kind == "completion":
                if project_completed:
                    if active_goals_remain:
                        raise ValueError("completed Project retained an active Goal")
                elif (
                    not active_goals_remain
                    or continuation_required != (not frontier_remains)
                ):
                    raise ValueError("active completion continuation predicate changed")
            elif result_kind in {"mutations", "work_remains"}:
                if not frontier_remains:
                    raise ValueError("Decision result lost its useful frontier")
            elif duplicate_only and frontier_remains:
                raise ValueError("Incomplete duplicate-only Decision has a useful frontier")
        except (
            HTTPException, IdempotencyConflict, KeyError, RecursionError, sqlite3.Error,
            TypeError, UnicodeError, ValueError, ValidationError,
        ) as exc:
            raise _apply_error(
                409,
                "INVALID_PROJECT_HISTORY",
                "Stored Decision result failed final persistence validation",
            ) from exc
        return PlanCommitResult(commit=commit, metadata=metadata, replayed=False)
