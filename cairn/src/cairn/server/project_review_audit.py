"""Operator drill-down captured once; subsequent pages only seek the immutable copy."""

from base64 import b64decode, urlsafe_b64encode
from bisect import bisect_right
from codecs import utf_8_decode
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass
import hmac
from operator import attrgetter
import secrets
import sqlite3
from threading import BoundedSemaphore, Lock
from time import monotonic
from types import MappingProxyType
from typing import Literal

from fastapi import HTTPException

from cairn.server.commands import canonical_json_bytes
from cairn.server.evidence import _load_relation_history
from cairn.server.project_review import ReviewHead, ReviewStateError, _is_identity, projected_criterion_verification
from cairn.server.step_admission import EXECUTE_STEP_GOAL_BLOCKER_SQL, UNCLAIMED_EXECUTE_STEP_SQL

AUDIT_CAPTURE_PATH = "/projects/{project_id}/review/v1/audit"
AUDIT_PAGE_PATH = AUDIT_CAPTURE_PATH + "/{work_class}"
AuditWorkClass = Literal[
    "open_work", "quarantines", "unsuperseded_errors", "criterion_verifications", "inconclusive_conclusions",
]
AUDIT_WORK_CLASSES: tuple[AuditWorkClass, ...] = (
    "open_work", "quarantines", "unsuperseded_errors", "criterion_verifications", "inconclusive_conclusions",
)
AUDIT_PAGE_ROWS = 32
AUDIT_PAGE_BYTES = 16 * 1024
AUDIT_COPY_TTL_SECONDS = 300
AUDIT_COPY_ID_LENGTH = 32
_AUDIT_COPIES_LIMIT = 4
_AUDIT_COPY_ROWS = 50_000
_AUDIT_COPY_BYTES = 8 * 1024 * 1024
_AUDIT_ID_BYTES = 128
AUDIT_CURSOR_MAX_LENGTH = 216  # Base64 of a 32-byte MAC and at most 128 UTF-8 ID bytes.
_EXCERPT_BYTES = 256
_ROW_ID = attrgetter("record_id")


class AuditCapacityError(RuntimeError):
    """Capture capacity is unavailable; never publish an incomplete copy."""


class AuditCopyUnavailable(RuntimeError):
    """Missing, expired, or inaccessible copy or cursor."""


@dataclass(frozen=True, slots=True)
class AuditCutoff:
    project_created_at: str
    project_epoch: int
    event_seq: int
    review_revision: int
    captured_at: str | None


@dataclass(frozen=True, slots=True)
class _AuditRow:
    record_id: str
    json: bytes


@dataclass(frozen=True, slots=True)
class AuditProjection:
    cutoff: AuditCutoff
    rows: Mapping[AuditWorkClass, tuple[_AuditRow, ...]]
    supersession_known: bool


_STEP_ROWS_SQL = f"""
    WITH ordered_dispositions AS (
        SELECT json_extract(details_json, '$.step_id') AS step_id, review_revision,
            json_extract(details_json, '$.disposition') AS disposition,
            ROW_NUMBER() OVER (
                PARTITION BY json_extract(details_json, '$.step_id') ORDER BY review_revision DESC
            ) AS newest
        FROM project_review_records WHERE project_id = :project AND kind = 'work_disposition'
          AND review_revision <= :revision
    ), execution_retirements AS (
        SELECT DISTINCT CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.step_id') END AS step_id
        FROM events WHERE project_id = :project AND event_seq <= :event_seq
          AND type IN ('step.retired', 'step.retry_declined')
    )
    SELECT CASE WHEN length(CAST(s.id AS BLOB)) BETWEEN 1 AND :id_bytes THEN s.id END,
        substr(CAST(s.description AS BLOB), 1, :excerpt), length(CAST(s.description AS BLOB)) > :excerpt,
        CASE WHEN s.reconciliation_required = 1 THEN 'quarantined'
             WHEN d.disposition = 'retired_no_retry' THEN 'retired_no_retry'
             WHEN e.step_id IS NOT NULL AND (s.abandoned = 1 OR s.concluded_at IS NOT NULL) THEN 'retired_execution'
             WHEN s.worker IS NOT NULL OR s.active_execution_id IS NOT NULL THEN 'claimed'
             WHEN {UNCLAIMED_EXECUTE_STEP_SQL} THEN COALESCE({EXECUTE_STEP_GOAL_BLOCKER_SQL}, 'unclaimed')
             ELSE 'unclaimed' END,
        CASE WHEN d.disposition IN ('insufficient_evidence', 'same_reviewed_request_as', 'retired_no_retry')
             THEN d.disposition END,
        d.review_revision
    FROM steps s LEFT JOIN ordered_dispositions d ON d.step_id = s.id AND d.newest = 1
    LEFT JOIN execution_retirements e ON e.step_id = s.id
    WHERE s.project_id = :project AND (
        s.reconciliation_required = 1 OR (s.to_fact_id IS NULL AND s.concluded_at IS NULL AND s.abandoned = 0)
        OR d.disposition = 'retired_no_retry'
        OR (e.step_id IS NOT NULL AND (s.abandoned = 1 OR s.concluded_at IS NOT NULL))
    )
"""
_ERROR_ROWS_SQL = """
    SELECT CASE WHEN length(CAST(id AS BLOB)) BETWEEN 1 AND :id_bytes THEN id END,
        substr(CAST(description AS BLOB), 1, :excerpt), length(CAST(description AS BLOB)) > :excerpt
    FROM facts WHERE project_id = :project AND kind = 'execution_error'
"""
# A typed Fact counts only when it is the recorded outcome of its own concluded Step.
INCONCLUSIVE_CONCLUSIONS_SQL = """
    FROM steps s JOIN facts f ON f.project_id = s.project_id AND f.id = s.to_fact_id AND f.producer_step_id = s.id
    WHERE s.project_id = :project AND s.concluded_at IS NOT NULL AND f.test_result = 'inconclusive'
"""


def capture_audit_projection(
    conn: sqlite3.Connection, head: ReviewHead, *, project_created_at: str, captured_at: str | None,
) -> AuditProjection:
    """Create the complete bounded projection within the caller's SQLite read transaction."""
    if not conn.in_transaction:
        raise ReviewStateError("audit capture requires a read transaction")
    try:
        relations = _load_relation_history(conn, head.project_id, through_event_seq=head.event_seq).state
    except (HTTPException, KeyError, TypeError, ValueError, sqlite3.Error):
        # An unavailable or over-limit evidence prefix is not evidence that no errors remain.
        relations = None
    rows: dict[AuditWorkClass, list[_AuditRow]] = {work: [] for work in AUDIT_WORK_CLASSES}
    count = size = 0

    def append(work: AuditWorkClass, record_kind: str, record_id: str, excerpt: bytes, truncated: int, **details) -> None:
        nonlocal count, size
        if not _is_identity(record_id, max_bytes=_AUDIT_ID_BYTES) or type(excerpt) is not bytes:
            raise ReviewStateError("invalid audit record identity or excerpt")
        description, _ = utf_8_decode(excerpt, "strict", not truncated)
        encoded = canonical_json_bytes({
            "record_kind": record_kind, "id": record_id,
            "description_excerpt": description, "description_truncated": bool(truncated), **details,
        })
        count += 1
        size += len(encoded)
        if count > _AUDIT_COPY_ROWS or size > _AUDIT_COPY_BYTES:
            raise AuditCapacityError
        rows[work].append(_AuditRow(record_id, encoded))

    params = {
        "project": head.project_id, "revision": head.review_revision, "event_seq": head.event_seq,
        "excerpt": _EXCERPT_BYTES, "id_bytes": _AUDIT_ID_BYTES,
    }
    for step_id, excerpt, truncated, status, disposition, revision in conn.execute(_STEP_ROWS_SQL, params):
        append(
            "quarantines" if status == "quarantined" else "open_work", "step", step_id, excerpt, truncated,
            status=status, review_disposition=disposition, disposition_review_revision=revision,
        )
    for fact_id, excerpt, truncated in conn.execute(_ERROR_ROWS_SQL, params):
        if relations is not None and fact_id in relations.superseded_fact_ids:
            continue
        if relations is None:
            dispute = "unknown"
        elif fact_id in relations.confirmed_fact_ids:
            dispute = "confirmed_conflict"
        elif fact_id in relations.candidate_fact_ids:
            dispute = "conflict_candidate"
        else:
            dispute = "none"
        append(
            "unsuperseded_errors", "fact", fact_id, excerpt, truncated,
            supersession="not_superseded" if relations is not None else "unknown", dispute=dispute,
        )
    records = conn.execute(
        "SELECT review_revision, recorded_at, CAST(details_json AS BLOB), submission_key_sha256 IS NOT NULL "
        "FROM project_review_records WHERE project_id = :project AND kind = 'criterion_verified' "
        "AND review_revision <= :revision", params,
    )
    for row in records:
        verification = projected_criterion_verification(head, *row)
        statement = (verification.criterion_statement or "").encode("utf-8")
        append(
            "criterion_verifications", "criterion_verified", f"{verification.review_revision:016d}",
            statement[:_EXCERPT_BYTES], len(statement) > _EXCERPT_BYTES,
            verified_revision=verification.review_revision, root_incarnation=verification.root_incarnation,
            criterion_id=verification.criterion_id, evidence_at=verification.evidence_at,
            recorded_at=verification.recorded_at, basis_kind=verification.basis_kind, basis_ref=verification.basis_ref,
        )
    for step_id, fact_id, excerpt, truncated in conn.execute("""
        SELECT CASE WHEN length(CAST(s.id AS BLOB)) BETWEEN 1 AND :id_bytes THEN s.id END,
            CASE WHEN length(CAST(f.id AS BLOB)) BETWEEN 1 AND :id_bytes THEN f.id END,
            substr(CAST(f.description AS BLOB), 1, :excerpt), length(CAST(f.description AS BLOB)) > :excerpt
    """ + INCONCLUSIVE_CONCLUSIONS_SQL, params):
        if not _is_identity(fact_id, max_bytes=_AUDIT_ID_BYTES):
            raise ReviewStateError("invalid Fact ID in inconclusive conclusions")
        append("inconclusive_conclusions", "inconclusive_conclusion", step_id, excerpt, truncated, fact_id=fact_id)
    return AuditProjection(
        AuditCutoff(project_created_at, head.project_epoch, head.event_seq, head.review_revision, captured_at),
        MappingProxyType({work: tuple(sorted(items, key=_ROW_ID)) for work, items in rows.items()}),
        relations is not None,
    )


@dataclass(frozen=True, slots=True)
class AuditCopyBinding:
    session_digest: bytes
    project_id: str
    project_created_at: str
    enrolled_at: str


@dataclass(frozen=True, slots=True)
class _AuditCopy:
    binding: AuditCopyBinding
    projection: AuditProjection
    expires_at: float


class ReviewAuditCopies:
    def __init__(self) -> None:
        self._lock = Lock()
        self._capture = BoundedSemaphore(1)
        self._copies: dict[str, _AuditCopy] = {}
        self._cursor_secret = secrets.token_bytes(32)

    @contextmanager
    def capture_slot(self) -> Iterator[None]:
        if not self._capture.acquire(blocking=False):
            raise AuditCapacityError
        try:
            with self._lock:
                now = monotonic()
                self._copies = {key: copy for key, copy in self._copies.items() if copy.expires_at > now}
                if len(self._copies) >= _AUDIT_COPIES_LIMIT:
                    raise AuditCapacityError
            yield
        finally:
            self._capture.release()

    def publish(self, binding: AuditCopyBinding, projection: AuditProjection) -> dict:
        """Publish under capture_slot, after closing the source read transaction."""
        with self._lock:
            snapshot = secrets.token_hex(AUDIT_COPY_ID_LENGTH // 2)
            if snapshot in self._copies:
                raise AuditCapacityError
            self._copies[snapshot] = _AuditCopy(binding, projection, monotonic() + AUDIT_COPY_TTL_SECONDS)
        return {
            "api_version": 1, "snapshot": snapshot, "project_id": binding.project_id,
            "cutoff": asdict(projection.cutoff), "expires_in_seconds": AUDIT_COPY_TTL_SECONDS,
            "work_classes": AUDIT_WORK_CLASSES,
        }

    def _cursor_mac(self, snapshot: str, work: AuditWorkClass, key: bytes) -> bytes:
        return hmac.digest(self._cursor_secret, snapshot.encode("ascii") + b":" + work.encode("ascii") + b":" + key, "sha256")

    def _encode_cursor(self, snapshot: str, work: AuditWorkClass, record_id: str) -> str:
        key = record_id.encode("utf-8")
        return urlsafe_b64encode(self._cursor_mac(snapshot, work, key) + key).decode("ascii")

    def _decode_cursor(self, snapshot: str, work: AuditWorkClass, cursor: str) -> str:
        try:
            if len(cursor) > AUDIT_CURSOR_MAX_LENGTH:
                raise ValueError("oversized audit cursor")
            encoded = b64decode(cursor, altchars=b"-_", validate=True)
            digest, key = encoded[:32], encoded[32:]
            if (
                not 1 <= len(key) <= _AUDIT_ID_BYTES or not hmac.compare_digest(digest, self._cursor_mac(snapshot, work, key))
                or urlsafe_b64encode(encoded).decode("ascii") != cursor
            ):
                raise ValueError("invalid audit cursor")
            return key.decode("utf-8")
        except ValueError as exc:
            raise AuditCopyUnavailable from exc

    def read_page(self, binding: AuditCopyBinding, snapshot: str, work: AuditWorkClass, cursor: str | None) -> bytes:
        with self._lock:
            copy = self._copies.get(snapshot)
        if copy is None or copy.expires_at <= monotonic() or copy.binding != binding:
            raise AuditCopyUnavailable
        projection = copy.projection
        rows = projection.rows[work]
        start = 0 if cursor is None else bisect_right(rows, self._decode_cursor(snapshot, work, cursor), key=_ROW_ID)
        known_total = work != "unsuperseded_errors" or projection.supersession_known
        envelope = {
            "api_version": 1,
            "project_id": binding.project_id,
            "cutoff": asdict(projection.cutoff),
            "snapshot": snapshot,
            "work_class": work,
            "total": len(rows) if known_total else None,
            "total_known": known_total,
            "listed_total": len(rows),
            "partial": False,  # No sampled lists are served by this route.
            "row_limit": AUDIT_PAGE_ROWS,
            "byte_limit": AUDIT_PAGE_BYTES,
        }
        budget = AUDIT_PAGE_BYTES - len(canonical_json_bytes(envelope | {
            "next_cursor": "a" * AUDIT_CURSOR_MAX_LENGTH, "items": [],
        }))
        items: list[bytes] = []
        for row in rows[start:start + AUDIT_PAGE_ROWS]:
            cost = len(row.json) + bool(items)
            if cost > budget:
                break
            items.append(row.json)
            budget -= cost
        end = start + len(items)
        if start < len(rows) and not items:
            raise AuditCapacityError
        next_cursor = self._encode_cursor(snapshot, work, rows[end - 1].record_id) if end < len(rows) else None
        header = canonical_json_bytes(envelope | {"next_cursor": next_cursor})
        return header[:-1] + b',"items":[' + b",".join(items) + b"]}"
