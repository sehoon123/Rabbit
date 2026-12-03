"""Negative-only pause referrals on explicitly prepared offline Rabbit copies."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import sqlite3
from typing import Annotated, Iterator, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator, model_validator

from cairn.server.commands import IdempotencyConflict, canonical_json_bytes, strict_json_loads
from cairn.server.models import DecisionBasis
from cairn.server.project_review import _is_canonical_utc_second

_REQUEST_MAX_BYTES = 4 * 1024
_REVIEWED_PAYLOAD_MAX_BYTES = 8 * 1024
_MAX_COUNTER = 2**53 - 1

NoProgressCode = Literal[
    "unchanged_inputs", "missing_evidence", "review_required", "reconciliation_required", "allowance_exhausted",
]
ResumeCondition = Literal["material_input_change", "operator_disposition", "operator_reconciliation"]
_RESUME_ON: dict[NoProgressCode, ResumeCondition] = {
    "unchanged_inputs": "material_input_change",
    "missing_evidence": "material_input_change",
    "review_required": "operator_disposition",
    "reconciliation_required": "operator_reconciliation",
    "allowance_exhausted": "operator_disposition",
}


class PauseIntakeError(RuntimeError):
    """The offline referral could not be bound to its applied Decision or retained intact."""


def _short_text(value: str, maximum_bytes: int) -> str:
    if (
        not value.strip() or len(value.encode("utf-8")) > maximum_bytes
        or any(ord(char) < 32 or 127 <= ord(char) < 160 for char in value)
    ):
        raise ValueError("invalid bounded text")
    return value


def _utc_second(value: str) -> str:
    if not _is_canonical_utc_second(value):
        raise ValueError("expected canonical UTC seconds")
    return value


_Identity = Annotated[str, Field(max_length=256), AfterValidator(lambda value: _short_text(value, 256))]
_UTCSecond = Annotated[str, AfterValidator(_utc_second)]
_Counter = Annotated[int, Field(ge=0, le=_MAX_COUNTER)]
_ReferralKey = tuple[str, str, str, int]


class _IntakeModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True, revalidate_instances="always")


class NoProgressBasis(DecisionBasis):
    model_config = ConfigDict(frozen=True, revalidate_instances="always")


class NoProgressAnchor(_IntakeModel):
    kind: Literal["activation", "verified_progress", "coverage_start"]
    event_seq: _Counter
    at: _UTCSecond


class NoProgressRequest(_IntakeModel):
    kind: Literal["no_progress_requested"] = "no_progress_requested"
    project_id: _Identity
    project_created_at: _UTCSecond
    execution_id: _Identity
    applied_event_seq: Annotated[int, Field(ge=1, le=_MAX_COUNTER)]
    goal_id: _Identity
    root_goal_id: _Identity
    basis: NoProgressBasis
    as_of: _UTCSecond
    anchor: NoProgressAnchor
    attempts_since: _Counter
    code: NoProgressCode
    blocker_ref: str = Field(pattern=r"^[A-Za-z0-9._-]{1,64}$")
    resume_on: ResumeCondition
    description: str = Field(max_length=384)

    @field_validator("description")
    @classmethod
    def _bounded_description(cls, value: str) -> str:
        return _short_text(value, 384)

    @model_validator(mode="after")
    def _validate_window_and_condition(self) -> NoProgressRequest:
        if not self.anchor.event_seq <= self.basis.event_seq < self.applied_event_seq or self.anchor.at > self.as_of:
            raise ValueError("anchor and basis must precede the applied Decision")
        if self.resume_on != _RESUME_ON[self.code]:
            raise ValueError("resume condition does not match the limitation code")
        return self

    def _key(self) -> _ReferralKey:
        return self.project_id, self.project_created_at, self.execution_id, self.applied_event_seq


@dataclass(frozen=True, slots=True)
class NoProgressReferral:
    request: NoProgressRequest
    request_json: bytes
    request_sha256: str
    reviewed_payload_json: bytes


# One row keeps the bounded details and the separately bounded payload indivisible.
# With no graph FK, a later instance that reuses a display ID cannot replace history.
_OFFLINE_SCHEMA = (
    f"""CREATE TABLE offline_no_progress_requests (
        project_id TEXT NOT NULL CHECK (typeof(project_id) = 'text'
            AND length(CAST(project_id AS BLOB)) BETWEEN 1 AND 256 AND instr(project_id, char(0)) = 0),
        project_created_at TEXT NOT NULL CHECK (typeof(project_created_at) = 'text'
            AND length(CAST(project_created_at AS BLOB)) = 20 AND instr(project_created_at, char(0)) = 0),
        execution_id TEXT NOT NULL CHECK (typeof(execution_id) = 'text'
            AND length(CAST(execution_id AS BLOB)) BETWEEN 1 AND 256 AND instr(execution_id, char(0)) = 0),
        applied_event_seq INTEGER NOT NULL CHECK (typeof(applied_event_seq) = 'integer'
            AND applied_event_seq BETWEEN 1 AND {_MAX_COUNTER}),
        request_json BLOB NOT NULL CHECK (CASE WHEN typeof(request_json) = 'blob'
            AND length(request_json) BETWEEN 2 AND {_REQUEST_MAX_BYTES} AND instr(request_json, x'00') = 0
            AND json_valid(CAST(request_json AS TEXT)) THEN json_type(CAST(request_json AS TEXT)) = 'object' ELSE 0 END),
        request_sha256 TEXT NOT NULL CHECK (typeof(request_sha256) = 'text'
            AND length(request_sha256) = 64 AND length(CAST(request_sha256 AS BLOB)) = 64
            AND request_sha256 NOT GLOB '*[^0-9a-f]*'),
        reviewed_payload_json BLOB NOT NULL CHECK (CASE WHEN typeof(reviewed_payload_json) = 'blob'
            AND length(reviewed_payload_json) BETWEEN 2 AND {_REVIEWED_PAYLOAD_MAX_BYTES}
            AND instr(reviewed_payload_json, x'00') = 0 AND json_valid(CAST(reviewed_payload_json AS TEXT))
            THEN json_type(CAST(reviewed_payload_json AS TEXT)) = 'object' ELSE 0 END),
        PRIMARY KEY (project_id, project_created_at, execution_id, applied_event_seq)
    ) WITHOUT ROWID""",
    """CREATE TRIGGER offline_no_progress_requests_insert_guard
        BEFORE INSERT ON offline_no_progress_requests
        WHEN EXISTS (SELECT 1 FROM offline_no_progress_requests
            WHERE project_id = NEW.project_id AND project_created_at = NEW.project_created_at
              AND execution_id = NEW.execution_id AND applied_event_seq = NEW.applied_event_seq)
        BEGIN SELECT RAISE(ABORT, 'no-progress referrals are immutable'); END""",
    """CREATE TRIGGER offline_no_progress_requests_update_guard
        BEFORE UPDATE ON offline_no_progress_requests
        BEGIN SELECT RAISE(ABORT, 'no-progress referrals are immutable'); END""",
    """CREATE TRIGGER offline_no_progress_requests_delete_guard
        BEFORE DELETE ON offline_no_progress_requests
        BEGIN SELECT RAISE(ABORT, 'no-progress referrals are immutable'); END""",
)


def _require_transaction(conn: sqlite3.Connection) -> None:
    if not conn.in_transaction:
        raise PauseIntakeError("offline pause intake requires a caller-owned BEGIN IMMEDIATE")


@contextmanager
def _intake_savepoint(conn: sqlite3.Connection) -> Iterator[None]:
    conn.execute("SAVEPOINT offline_pause_intake")
    try:
        yield
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK TO offline_pause_intake")
            conn.execute("RELEASE offline_pause_intake")
        raise
    else:
        conn.execute("RELEASE offline_pause_intake")


def initialize_no_progress_store(conn: sqlite3.Connection) -> None:
    """Install once on a scratch copy, in the caller's BEGIN IMMEDIATE; not a live migration."""
    _require_transaction(conn)
    with _intake_savepoint(conn):
        for statement in _OFFLINE_SCHEMA:
            conn.execute(statement)


def _canonical_object(raw: bytes, maximum_bytes: int) -> dict:
    if type(raw) is not bytes or not 2 <= len(raw) <= maximum_bytes:
        raise ValueError("invalid offline referral JSON byte length")
    try:
        value = strict_json_loads(raw.decode("utf-8"))
        if type(value) is dict and canonical_json_bytes(value) == raw:
            return value
    except (ValueError, RecursionError) as exc:
        raise ValueError("offline referral JSON must be an exact canonical object") from exc
    raise ValueError("offline referral JSON must be an exact canonical object")


def _bind_request(request: NoProgressRequest, reviewed_payload_json: bytes) -> NoProgressReferral:
    request_json = canonical_json_bytes(request.model_dump(mode="json") | {
        "reviewed_payload_sha256": hashlib.sha256(reviewed_payload_json).hexdigest(),
    })
    if len(request_json) > _REQUEST_MAX_BYTES:
        raise ValueError("offline referral request exceeds 4 KiB")
    return NoProgressReferral(request, request_json, hashlib.sha256(request_json).hexdigest(), reviewed_payload_json)


def _read_referral(conn: sqlite3.Connection, key: _ReferralKey) -> NoProgressReferral | None:
    row = conn.execute(
        "SELECT request_json, request_sha256, reviewed_payload_json FROM offline_no_progress_requests "
        "WHERE project_id = ? AND project_created_at = ? AND execution_id = ? AND applied_event_seq = ?",
        key,
    ).fetchone()
    if row is None:
        return None
    request_json, request_sha256, payload_json = row
    try:
        body = _canonical_object(request_json, _REQUEST_MAX_BYTES)
        body.pop("reviewed_payload_sha256", None)
        request = NoProgressRequest.model_validate(body)
        _canonical_object(payload_json, _REVIEWED_PAYLOAD_MAX_BYTES)
        referral = _bind_request(request, payload_json)
    except ValueError as exc:
        raise PauseIntakeError("invalid retained no-progress referral") from exc
    if request._key() != key or referral.request_json != request_json or referral.request_sha256 != request_sha256:
        raise PauseIntakeError("invalid retained no-progress binding")
    return referral


def _require_applied_basis(conn: sqlite3.Connection, request: NoProgressRequest) -> None:
    row = conn.execute(
        "SELECT x.input_snapshot_sha256, x.input_knowledge_revision, x.input_planning_revision, x.input_event_seq "
        "FROM events e JOIN executions x ON x.execution_id = e.execution_id AND x.project_id = e.project_id "
        "JOIN projects p ON p.id = e.project_id "
        "WHERE e.project_id = ? AND p.created_at = ? AND e.execution_id = ? AND e.event_seq = ? "
        "AND e.event_seq <= p.event_seq AND e.type IN ('decision.applied', 'decision.incomplete') "
        "AND x.kind = 'decide' AND x.status = 'succeeded' AND x.reason = e.type",
        request._key(),
    ).fetchone()
    basis = request.basis
    if row is None or tuple(row) != (basis.snapshot_sha256, basis.knowledge_revision, basis.planning_revision, basis.event_seq):
        raise PauseIntakeError("no applied Decision with the named project instance and frozen basis")


def record_no_progress_request(
    conn: sqlite3.Connection, request: NoProgressRequest, *, reviewed_payload_json: bytes,
) -> NoProgressReferral:
    """Validate and retain a scoped referral in a caller-owned BEGIN IMMEDIATE.

    The offline caller supplies the real Apply event and checks focus/root, anchor
    and blocker against the frozen review inputs, not against today's graph.
    The result is provisional until commit and never conveys work authority.
    """
    _require_transaction(conn)
    request = NoProgressRequest.model_validate(request)
    _canonical_object(reviewed_payload_json, _REVIEWED_PAYLOAD_MAX_BYTES)
    proposed = _bind_request(request, reviewed_payload_json)
    key = request._key()
    existing = _read_referral(conn, key)
    if existing is not None:
        if existing != proposed:
            raise IdempotencyConflict("no-progress referral identity already binds a different request")
        return existing

    _require_applied_basis(conn, request)
    with _intake_savepoint(conn):
        inserted = conn.execute(
            "INSERT INTO offline_no_progress_requests (project_id, project_created_at, execution_id, "
            "applied_event_seq, request_json, request_sha256, reviewed_payload_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (*key, proposed.request_json, proposed.request_sha256, proposed.reviewed_payload_json),
        )
        if inserted.rowcount != 1:
            raise PauseIntakeError("no-progress referral insert did not retain a row")
        written = _read_referral(conn, key)
        if written is None or written != proposed:
            raise PauseIntakeError("written no-progress referral did not match the request")
    return written
