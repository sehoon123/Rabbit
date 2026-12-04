"""Review storage and policy for explicitly enrolled project instances.

Migration enrolls nothing. The offline operator CLI establishes coverage
explicitly under the release procedure.
"""

from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Iterable, Set
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, TypeGuard

from fastapi import HTTPException

from cairn.context_capacity import CapacityBasis
from cairn.server.commands import IdempotencyConflict, canonical_json_bytes, strict_json_loads
from cairn.server.project_review_storage import StorageHoldBasis


class ReviewStateError(RuntimeError):
    """The review ledger or the proposed transition cannot be validated."""


class ReviewRevisionConflict(ReviewStateError):
    """A fresh operator command did not name the current review head."""


_MAX_COUNTER = 2**53 - 1
_SYSTEM_ACTOR = "system:project-review"
_DETAILS_BY_TRIGGER = {
    "claim_limit": b'{"trigger":"claim_limit"}',
    "elapsed_limit": b'{"trigger":"elapsed_limit"}',
}


def _is_counter(value: object) -> TypeGuard[int]:
    return type(value) is int and 0 <= value <= _MAX_COUNTER


def _is_canonical_utc_second(value: object) -> TypeGuard[str]:
    if type(value) is not str or len(value) != 20:
        return False
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return False
    return parsed.isoformat(timespec="seconds") + "Z" == value


def _is_stored_utc_second(value: object) -> TypeGuard[bytes]:
    return type(value) is bytes and value.isascii() and _is_canonical_utc_second(value.decode("ascii"))


def _read_head(conn: sqlite3.Connection, project_id: str) -> tuple | None:
    row = conn.execute(
        "SELECT project_id, review_revision, "
        "CASE WHEN state IN ('observed', 'held', 'under_review', 'closed') THEN state END, "
        "CASE WHEN typeof(coverage_started_utc) = 'text' THEN CAST(coverage_started_utc AS BLOB) END, "
        "coverage_start_event_seq, fresh_claims_since_coverage, "
        "CASE WHEN typeof(last_evaluated_utc) = 'text' THEN CAST(last_evaluated_utc AS BLOB) END "
        "FROM project_review WHERE project_id = ?",
        (project_id,),
    ).fetchone()
    return None if row is None else tuple(row)


def _read_records_and_holds(
    conn: sqlite3.Connection, project_id: str,
) -> tuple[list[tuple], list[tuple]]:
    records = conn.execute(
        "SELECT project_id, review_revision, CASE WHEN actor_id = ? THEN actor_id END, "
        "CASE WHEN typeof(recorded_at) = 'text' THEN CAST(recorded_at AS BLOB) END, "
        "CASE WHEN kind = 'hold' THEN kind END, "
        "CASE WHEN typeof(details_json) = 'text' THEN CAST(details_json AS BLOB) END, "
        "submission_key_sha256 IS NULL, request_hash IS NULL "
        "FROM project_review_records WHERE project_id = ? LIMIT 2",
        (_SYSTEM_ACTOR, project_id),
    )
    holds = conn.execute(
        "SELECT project_id, CASE WHEN reason = 'no_verified_progress' THEN reason END, review_revision, "
        "CASE WHEN typeof(detected_at) = 'text' THEN CAST(detected_at AS BLOB) END, project_epoch, event_seq "
        "FROM project_review_holds WHERE project_id = ? LIMIT 2",
        (project_id,),
    )
    return [tuple(row) for row in records], [tuple(row) for row in holds]


def _matches_row(actual: tuple | None, expected: tuple) -> bool:
    return actual is not None and actual == expected and all(
        type(value) is type(wanted) for value, wanted in zip(actual, expected, strict=True)
    )


def record_no_verified_progress_hold(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    detected_at: str,
    trigger: Literal["claim_limit", "elapsed_limit"],
) -> Literal["recorded", "already_held"]:
    """Persist a V14 fixture's first crossing in the caller's BEGIN IMMEDIATE.

    V15 requires the typed basis and contiguous audit of record_review_hold.
    The caller must acquire that lock (in_transaction alone does not prove it)
    and let errors unwind the whole transaction. A return is provisional until
    the caller commits. This operation does not determine eligibility.
    """
    if not conn.in_transaction:
        raise ReviewStateError("project review requires a caller-owned BEGIN IMMEDIATE")
    if type(project_id) is not str or not project_id:
        raise ReviewStateError("invalid project ID")
    try:
        project_id.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ReviewStateError("invalid project ID") from exc
    if type(trigger) is not str or trigger not in _DETAILS_BY_TRIGGER:
        raise ReviewStateError("invalid project review hold trigger")
    if not _is_canonical_utc_second(detected_at):
        raise ReviewStateError("invalid project review detection time")
    detection_bytes = detected_at.encode("ascii")
    details = _DETAILS_BY_TRIGGER[trigger]

    fence = conn.execute(
        "SELECT project_epoch, event_seq FROM projects WHERE id = ?", (project_id,),
    ).fetchone()
    if fence is None or not all(_is_counter(value) for value in fence):
        raise ReviewStateError("missing or invalid project fence")
    epoch, event_seq = fence
    head = _read_head(conn, project_id)
    if head is None:
        raise ReviewStateError("missing project review head")
    head_id, revision, state, coverage_started, coverage_seq, fresh_claims, evaluated = head
    if (
        head_id != project_id or not _is_counter(revision) or not _is_counter(coverage_seq)
        or not _is_counter(fresh_claims) or coverage_seq > event_seq
        or not _is_stored_utc_second(coverage_started) or not _is_stored_utc_second(evaluated)
        or not coverage_started <= evaluated <= detection_bytes
    ):
        raise ReviewStateError("invalid project review head or stale detection time")

    records, holds = _read_records_and_holds(conn, project_id)
    if (state, revision) == ("held", 1):
        if len(records) != 1 or len(holds) != 1:
            raise ReviewStateError("held project review requires exactly one record and one hold")
        record, hold = records[0], holds[0]
        stored_details = record[5]
        hold_epoch, hold_seq = hold[4:]
        # The two exact byte strings also rule out invalid UTF-8, duplicate keys, and untyped details.
        if (
            stored_details not in _DETAILS_BY_TRIGGER.values()
            or not _matches_row(record, (project_id, 1, _SYSTEM_ACTOR, evaluated, "hold", stored_details, 1, 1))
            or not _matches_row(hold, (project_id, "no_verified_progress", 1, evaluated, hold_epoch, hold_seq))
            or not _is_counter(hold_epoch) or hold_epoch > epoch
            or not _is_counter(hold_seq) or not coverage_seq <= hold_seq <= event_seq
        ):
            raise ReviewStateError("invalid persisted first project review hold")
        return "already_held"

    if (state, revision) != ("observed", 0) or records or holds:
        raise ReviewStateError("project review must be observed at revision zero with no records or holds")
    if conn.execute(
        "UPDATE project_review SET state = 'held', review_revision = 1, last_evaluated_utc = ? "
        "WHERE project_id = ? AND state = 'observed' AND review_revision = 0",
        (detected_at, project_id),
    ).rowcount != 1:
        raise ReviewStateError("project review head transition was not written")
    if conn.execute(
        "INSERT INTO project_review_records (project_id, review_revision, actor_id, recorded_at, kind, "
        "details_json, submission_key_sha256, request_hash) VALUES (?, 1, ?, ?, 'hold', ?, NULL, NULL)",
        (project_id, _SYSTEM_ACTOR, detected_at, details.decode("ascii")),
    ).rowcount != 1:
        raise ReviewStateError("project review record was not written")
    if conn.execute(
        "INSERT INTO project_review_holds (project_id, reason, review_revision, detected_at, project_epoch, event_seq) "
        "VALUES (?, 'no_verified_progress', 1, ?, ?, ?)",
        (project_id, detected_at, epoch, event_seq),
    ).rowcount != 1:
        raise ReviewStateError("project review hold was not written")

    written_head = _read_head(conn, project_id)
    records, holds = _read_records_and_holds(conn, project_id)
    if (
        not _matches_row(written_head, (project_id, 1, "held", coverage_started, coverage_seq, fresh_claims, detection_bytes))
        or len(records) != 1
        or not _matches_row(records[0], (project_id, 1, _SYSTEM_ACTOR, detection_bytes, "hold", details, 1, 1))
        or len(holds) != 1
        or not _matches_row(holds[0], (project_id, "no_verified_progress", 1, detection_bytes, epoch, event_seq))
    ):
        raise ReviewStateError("project review hold readback did not match the requested write")
    return "recorded"


_FRESH_CLAIM_LIMIT = 12
_ELAPSED_LIMIT = timedelta(hours=4)
_REVIEW_POLICY = "project-review:v1"
HoldReason = Literal["no_verified_progress", "reconciliation_required", "context_capacity_exhausted", "storage_high_water"]
ReviewState = Literal["observed", "held", "under_review", "closed"]
ReviewCommandKind = Literal[
    "review_started", "criterion_verified", "criterion_revoked", "work_disposition", "review_closed",
]
WorkDisposition = Literal["same_reviewed_request_as", "retired_no_retry", "insufficient_evidence"]
_REVIEW_COMMAND_RESULT_STATE: dict[str, Literal["under_review", "closed"]] = {
    "review_started": "under_review", "criterion_verified": "under_review", "criterion_revoked": "under_review",
    "work_disposition": "under_review", "review_closed": "closed",
}
MAX_CRITERION_STATEMENT_BYTES = 1024
MAX_CLOSURE_DISPOSITION_BYTES = 512


@dataclass(frozen=True)
class CriterionAttestation:
    """Reviewer-supplied criterion and evidence basis; independence and prior declaration are not server checks."""

    project_id: str
    root_incarnation: str
    criterion_id: str
    evidence_at: str
    basis_kind: Literal["authenticated_event", "signed_offline"]
    basis_ref: int | str
    validity: Literal["current", "superseded", "conflicted", "retracted", "bound_generation_stale"]
    criterion_statement: str | None = None


@dataclass(frozen=True)
class VerifiedCriterion:
    review_revision: int
    recorded_at: str
    root_incarnation: str
    criterion_id: str
    evidence_at: str
    basis_kind: Literal["authenticated_event", "signed_offline"]
    basis_ref: int | str
    criterion_statement: str | None

    @property
    def identity(self) -> tuple[str, str]:
        return self.root_incarnation, self.criterion_id

    @property
    def evidence_identity(self) -> tuple[str, str, str, int | str]:
        return self.root_incarnation, self.criterion_id, self.basis_kind, self.basis_ref


@dataclass(frozen=True)
class ReviewHead:
    project_id: str
    project_epoch: int
    event_seq: int
    review_revision: int
    state: ReviewState
    coverage_started_utc: str
    coverage_start_event_seq: int
    fresh_claims_since_coverage: int
    last_evaluated_utc: str


@dataclass(frozen=True)
class ReviewedStep:
    review_revision: int
    step_id: str
    disposition: WorkDisposition


@dataclass(frozen=True)
class ReviewLedger(ReviewHead):
    claim_budget_due_at: str | None
    verifications: tuple[VerifiedCriterion, ...]
    revoked_revisions: frozenset[int]
    hold_reasons: frozenset[HoldReason]
    reviewed_steps: tuple[ReviewedStep, ...]


@dataclass(frozen=True)
class ReviewSubmission:
    ledger: ReviewLedger
    actor_id: str
    submission_key_sha256: str
    request_hash: str


@dataclass(frozen=True)
class ReviewCommandReceipt:
    review_revision: int
    kind: ReviewCommandKind
    state: Literal["under_review", "closed"]
    recorded_at: str


@dataclass(frozen=True)
class RootProgress:
    last_verified_progress_at: str | None
    seconds_since_verified_progress: int | None
    observation_age_seconds: int | None


@dataclass(frozen=True)
class ClaimBudgetTrip:
    due_at: str
    detected_at: str
    charged_count: int


@dataclass(frozen=True)
class ElapsedProgressTrip:
    due_at: str
    detected_at: str
    root_incarnation: str
    anchor_at: str
    anchor_kind: Literal["verified_progress", "observation_age"]


@dataclass(frozen=True)
class ReconciliationBasis:
    observed_quarantined_steps: int
    sample_complete: bool


ReviewHoldBasis = ClaimBudgetTrip | ElapsedProgressTrip | ReconciliationBasis | CapacityBasis | StorageHoldBasis


@dataclass(frozen=True)
class TripTiming:
    due_at: str
    detected_at: str
    operator_visible_at: str | None


def _is_identity(value: object, *, max_bytes: int = 128) -> TypeGuard[str]:
    if type(value) is not str or not value or "\x00" in value or len(value) > max_bytes:
        return False
    try:
        return len(value.encode("utf-8")) <= max_bytes
    except UnicodeEncodeError:
        return False


def _is_review_clock(now: object, head: ReviewHead) -> TypeGuard[str]:
    return _is_canonical_utc_second(now) and now >= head.last_evaluated_utc


def governed_coverage_status(
    project_id: str, *, governed_projects: Set[str], ledger: ReviewLedger | None,
) -> Literal["outside_policy", "covered", "denied"]:
    """Membership comes from trusted policy, never from the presence of an overlay.

    Pass the validated snapshot from read_review_ledger or no snapshot on read failure.
    'covered' describes measurement coverage, not permission to work.
    """
    if project_id not in governed_projects:
        return "outside_policy"
    if (
        ledger is None or ledger.project_id != project_id or ledger.state not in ("observed", "held", "under_review", "closed")
        or not _is_counter(ledger.coverage_start_event_seq)
        or not _is_counter(ledger.event_seq) or ledger.coverage_start_event_seq > ledger.event_seq
        or not _is_canonical_utc_second(ledger.coverage_started_utc)
        or not _is_canonical_utc_second(ledger.last_evaluated_utc)
        or ledger.last_evaluated_utc < ledger.coverage_started_utc
    ):
        return "denied"
    return "covered"


def _active_criteria(ledger: ReviewLedger) -> Iterable[VerifiedCriterion]:
    return (item for item in ledger.verifications if item.review_revision not in ledger.revoked_revisions)


def effective_criterion_progress(
    conn: sqlite3.Connection, *, project_id: str, through_event_seq: int, criteria: Iterable[VerifiedCriterion],
    include_fact_relations: bool = True,
) -> dict[str, str]:
    """Find the most recent still-valid evidence time per root among non-revoked verifications."""
    from cairn.server.evidence import EvidenceBindingCut

    cut = EvidenceBindingCut(conn, project_id, through_event_seq)
    latest: dict[str, str] = {}
    for item in criteria:
        if item.evidence_at <= latest.get(item.root_incarnation, ""):
            continue
        if item.basis_kind == "authenticated_event":
            try:
                binding = cut.read_binding_state(item.basis_ref, include_fact_relations=include_fact_relations)
            except HTTPException as exc:
                raise ReviewStateError("criterion binding validity is unavailable") from exc
            if binding is not None and binding.validity != "current":
                continue
        latest[item.root_incarnation] = item.evidence_at
    return latest


def root_progress(
    conn: sqlite3.Connection, ledger: ReviewLedger, *, root_incarnation: str, now: str | None,
) -> RootProgress:
    latest = effective_criterion_progress(
        conn, project_id=ledger.project_id, through_event_seq=ledger.event_seq,
        criteria=(item for item in _active_criteria(ledger) if item.root_incarnation == root_incarnation),
    )
    return root_progress_from_time(ledger, latest.get(root_incarnation), now)


def root_progress_from_time(head: ReviewHead, last_verified: str | None, now: str | None) -> RootProgress:
    if not _is_review_clock(now, head):
        return RootProgress(last_verified, None, None)
    clock = datetime.fromisoformat(now)
    return RootProgress(
        last_verified,
        None if last_verified is None else int((clock - datetime.fromisoformat(last_verified)).total_seconds()),
        int((clock - datetime.fromisoformat(head.coverage_started_utc)).total_seconds()),
    )


def _first_progress_trip(
    coverage_started: str, claim_due_at: str | None, roots: Iterable[tuple[str, str | None]], now: str,
) -> ClaimBudgetTrip | ElapsedProgressTrip | None:
    clock = datetime.fromisoformat(now)
    first_elapsed = None
    for root, evidence_at in roots:
        if evidence_at is not None and evidence_at > coverage_started:
            anchor_at, anchor_kind = evidence_at, "verified_progress"
        else:
            anchor_at, anchor_kind = coverage_started, "observation_age"
        anchor = datetime.fromisoformat(anchor_at)
        if clock - anchor >= _ELAPSED_LIMIT:
            cutoff = (anchor + _ELAPSED_LIMIT).isoformat(timespec="seconds").replace("+00:00", "Z")
            candidate = ElapsedProgressTrip(cutoff, now, root, anchor_at, anchor_kind)
            if first_elapsed is None or (cutoff, root) < (first_elapsed.due_at, first_elapsed.root_incarnation):
                first_elapsed = candidate
    if claim_due_at is not None and (first_elapsed is None or claim_due_at < first_elapsed.due_at):
        return ClaimBudgetTrip(claim_due_at, now, _FRESH_CLAIM_LIMIT)
    return first_elapsed


def evaluate_progress_trip(
    conn: sqlite3.Connection, ledger: ReviewLedger, *, unresolved_roots: Iterable[str], now: str | None,
) -> ClaimBudgetTrip | ElapsedProgressTrip | None:
    """Evaluate due at equality, without mutation or an authority result.

    The trusted time for prospective admission is sampled at the final grant boundary,
    after preparation and before a charge. An already-due elapsed cutoff wins over a
    prospective twelfth charge. If charging the last slot, use that same time to detect
    the budget trip in the charge transaction. An absent/backward clock fails closed.
    """
    if not _is_review_clock(now, ledger):
        raise ReviewStateError("unavailable or backward review clock")
    roots: set[str] = set()
    for root in unresolved_roots:
        if not _is_identity(root):
            raise ReviewStateError("invalid observed root incarnation")
        roots.add(root)
    latest = effective_criterion_progress(
        conn, project_id=ledger.project_id, through_event_seq=ledger.event_seq,
        criteria=(item for item in _active_criteria(ledger) if item.root_incarnation in roots),
    )
    return _first_progress_trip(
        ledger.coverage_started_utc, ledger.claim_budget_due_at, ((root, latest.get(root)) for root in roots), now,
    )


def trip_timing(
    trip: ClaimBudgetTrip | ElapsedProgressTrip, *, operator_visible_at: str | None = None,
) -> TripTiming:
    """Detection can lag due time. Visibility needs a separate, post-commit observation."""
    if (not _is_canonical_utc_second(trip.due_at) or not _is_canonical_utc_second(trip.detected_at)
            or trip.due_at > trip.detected_at):
        raise ReviewStateError("invalid due or detection time")
    if operator_visible_at is not None and (
        not _is_canonical_utc_second(operator_visible_at) or operator_visible_at < trip.detected_at
    ):
        raise ReviewStateError("invalid operator visibility time")
    return TripTiming(trip.due_at, trip.detected_at, operator_visible_at)


_RECORD_SQL = (
    "SELECT project_id, review_revision, "
    "CASE WHEN typeof(actor_id) = 'text' THEN CAST(actor_id AS BLOB) END, "
    "CASE WHEN typeof(recorded_at) = 'text' THEN CAST(recorded_at AS BLOB) END, CAST(kind AS BLOB), "
    "CASE WHEN typeof(details_json) = 'text' THEN CAST(details_json AS BLOB) END, "
    "CAST(submission_key_sha256 AS BLOB), CAST(request_hash AS BLOB) "
    "FROM project_review_records WHERE project_id = ?"
)
_HOLD_SQL = (
    "SELECT project_id, CASE WHEN reason IN ("
    "'no_verified_progress', 'reconciliation_required', 'context_capacity_exhausted', 'storage_high_water') "
    "THEN reason END, "
    "review_revision, CASE WHEN typeof(detected_at) = 'text' THEN CAST(detected_at AS BLOB) END, project_epoch, event_seq "
    "FROM project_review_holds WHERE project_id = ?"
)


def _decode_record_details(raw: object) -> dict:
    try:
        if type(raw) is bytes and 2 <= len(raw) <= 4096:
            details = strict_json_loads(raw.decode("utf-8"))
            if type(details) is dict and canonical_json_bytes(details) == raw:
                return details
    except (ValueError, RecursionError):
        pass
    raise ReviewStateError("invalid canonical project review record details")


def _is_reviewer(actor_id: object) -> TypeGuard[str]:
    return _is_identity(actor_id, max_bytes=256) and actor_id != _SYSTEM_ACTOR


def _is_operator_reviewer(actor_id: object) -> TypeGuard[str]:
    return _is_reviewer(actor_id) and actor_id.startswith("user:") and len(actor_id) > len("user:")


def _reviewer_from_bytes(actor_bytes: object, *, operator_command: bool) -> str:
    try:
        actor = actor_bytes.decode("utf-8") if type(actor_bytes) is bytes else None
    except UnicodeDecodeError as exc:
        raise ReviewStateError("invalid criterion reviewer") from exc
    if not (_is_operator_reviewer(actor) if operator_command else _is_reviewer(actor)):
        raise ReviewStateError("invalid project review actor")
    return actor


def _is_audit_text(value: object, max_bytes: int) -> TypeGuard[str]:
    return _is_identity(value, max_bytes=max_bytes) and bool(value.strip())


def _is_digest_bytes(value: object) -> bool:
    return type(value) is bytes and len(value) == 64 and all(c in b"0123456789abcdef" for c in value)


def _verification_from_details(
    details: dict, *, revision: int, recorded_at: str, event_seq: int, operator_command: bool = False,
) -> VerifiedCriterion:
    keys = {"root_incarnation", "criterion_id", "evidence_at", "basis_kind", "basis_ref"}
    statement = details.get("criterion_statement")
    if operator_command:
        keys.add("criterion_statement")
        if not _is_audit_text(statement, MAX_CRITERION_STATEMENT_BYTES):
            raise ReviewStateError("invalid criterion statement")
    if details.keys() != keys:
        raise ReviewStateError("invalid verified criterion details")
    root, criterion, evidence_at = (details[key] for key in ("root_incarnation", "criterion_id", "evidence_at"))
    basis_kind, ref = details["basis_kind"], details["basis_ref"]
    if (
        not _is_identity(root) or not _is_identity(criterion)
        or not _is_canonical_utc_second(evidence_at) or evidence_at > recorded_at
    ):
        raise ReviewStateError("invalid criterion identity or evidence time")
    if basis_kind == "authenticated_event" and _is_counter(ref) and 0 < ref <= event_seq:
        return VerifiedCriterion(revision, recorded_at, root, criterion, evidence_at, "authenticated_event", ref, statement)
    if (not operator_command and basis_kind == "signed_offline" and type(ref) is str
            and len(ref) == 64 and all(c in "0123456789abcdef" for c in ref)):
        return VerifiedCriterion(revision, recorded_at, root, criterion, evidence_at, "signed_offline", ref, None)
    raise ReviewStateError("invalid attested evidence reference")


def projected_criterion_verification(
    head: ReviewHead, revision: int, recorded_at: str, raw: bytes, operator_command: int,
) -> VerifiedCriterion:
    if (
        not _is_counter(revision) or not 0 < revision <= head.review_revision
        or not _is_canonical_utc_second(recorded_at) or not head.coverage_started_utc <= recorded_at <= head.last_evaluated_utc
    ):
        raise ReviewStateError("invalid projected criterion verification")
    return _verification_from_details(
        _decode_record_details(raw), revision=revision, recorded_at=recorded_at,
        event_seq=head.event_seq, operator_command=bool(operator_command),
    )


def _is_claim_details(details: dict) -> bool:
    return (
        details.keys() == {"claim_kind", "root_incarnation"}
        and details["claim_kind"] in ("decide", "execute")
        and (details["root_incarnation"] is None or (
            details["claim_kind"] == "execute" and _is_identity(details["root_incarnation"])
        ))
    )


def _hold_details(
    coverage_started: str, coverage_seq: int,
    basis: ReviewHoldBasis,
) -> dict:
    cut = {"policy": _REVIEW_POLICY, "coverage_started_utc": coverage_started, "coverage_start_event_seq": coverage_seq}
    if isinstance(basis, ClaimBudgetTrip):
        return cut | {"trigger": "claim_limit", "charged_count": basis.charged_count, "due_at": basis.due_at}
    if isinstance(basis, ElapsedProgressTrip):
        return cut | {
            "trigger": "elapsed_limit", "due_at": basis.due_at, "root_incarnation": basis.root_incarnation,
            "anchor_kind": basis.anchor_kind, "anchor_at": basis.anchor_at,
        }
    if isinstance(basis, CapacityBasis):
        return cut | {"capacity": basis.model_dump(mode="json")}
    if isinstance(basis, StorageHoldBasis):
        return cut | {"storage": basis.model_dump(mode="json")}
    if (
        not _is_counter(basis.observed_quarantined_steps) or type(basis.sample_complete) is not bool
        or (basis.sample_complete and basis.observed_quarantined_steps == 0)
    ):
        raise ReviewStateError("invalid reconciliation basis")
    return cut | {
        "scope": "quarantined_steps", "observed_count": basis.observed_quarantined_steps,
        "sample_complete": basis.sample_complete,
    }


def _capacity_basis_from_details(details: dict) -> CapacityBasis:
    try:
        return CapacityBasis.model_validate(details.get("capacity"))
    except ValueError as exc:
        raise ReviewStateError("invalid context capacity basis") from exc


def _storage_basis_from_details(details: dict, *, project_created_at: str, detected_at: str) -> StorageHoldBasis:
    try:
        basis = StorageHoldBasis.model_validate(details.get("storage"))
    except ValueError as exc:
        raise ReviewStateError("invalid storage high-water basis") from exc
    if (
        not _is_identity(project_created_at, max_bytes=64) or basis.project_created_at != project_created_at
        or basis.measured_at != detected_at
    ):
        raise ReviewStateError("storage high-water basis does not match its project instance or time")
    return basis


def _review_project_instance(conn: sqlite3.Connection, project_id: str) -> str:
    row = conn.execute("SELECT created_at FROM projects WHERE id = ?", (project_id,)).fetchone()
    if row is None or not _is_identity(row[0], max_bytes=64):
        raise ReviewStateError("missing or invalid project instance")
    return row[0]


def _hold_basis_from_prefix(
    conn: sqlite3.Connection, head: ReviewHead, reason: HoldReason, details: dict, *,
    claim_due_at: str | None, active: Iterable[VerifiedCriterion], recorded_at: str, event_seq: int,
) -> ClaimBudgetTrip | ElapsedProgressTrip | ReconciliationBasis | CapacityBasis:
    if reason == "context_capacity_exhausted":
        return _capacity_basis_from_details(details)
    if reason == "reconciliation_required":
        return ReconciliationBasis(details.get("observed_count"), details.get("sample_complete"))
    if details.get("trigger") == "elapsed_limit":
        root = details.get("root_incarnation")
        if not _is_identity(root):
            raise ReviewStateError("invalid elapsed hold root")
        criteria = tuple(item for item in active if item.root_incarnation == root)

        def recorded_anchors() -> Iterable[str | None]:
            # Old holds used all non-revoked credit; V21 filtered only binding conditions.
            # Check each historical rule at the stored cut, never at today's head.
            yield max((item.evidence_at for item in criteria), default=None)
            for include_fact_relations in (False, True):
                latest = effective_criterion_progress(
                    conn, project_id=head.project_id, through_event_seq=event_seq,
                    criteria=criteria, include_fact_relations=include_fact_relations,
                )
                yield latest.get(root)

        for anchor in recorded_anchors():
            trip = _first_progress_trip(head.coverage_started_utc, claim_due_at, [(root, anchor)], recorded_at)
            if trip is not None and _hold_details(head.coverage_started_utc, head.coverage_start_event_seq, trip) == details:
                return trip
        raise ReviewStateError("invalid first-trip basis for project review hold")
    trip = _first_progress_trip(head.coverage_started_utc, claim_due_at, (), recorded_at)
    if trip is None:
        raise ReviewStateError("no project review trip at the recorded time")
    return trip


def read_review_head(conn: sqlite3.Connection, *, project_id: str) -> ReviewHead:
    """Read the compact head in a caller-owned snapshot, not the authority prefix."""
    if not conn.in_transaction:
        raise ReviewStateError("project review requires a caller-owned transaction")
    if not _is_identity(project_id, max_bytes=256):
        raise ReviewStateError("invalid project ID")
    fence = conn.execute("SELECT project_epoch, event_seq FROM projects WHERE id = ?", (project_id,)).fetchone()
    if fence is None or not all(_is_counter(value) for value in fence):
        raise ReviewStateError("missing or invalid project fence")
    epoch, event_seq = fence
    head = _read_head(conn, project_id)
    if head is None:
        raise ReviewStateError("missing project review head")
    head_id, head_revision, head_state, coverage_bytes, coverage_seq, head_claims, evaluated_bytes = head
    if (
        head_id != project_id or head_state is None
        or not all(_is_counter(value) for value in (head_revision, coverage_seq, head_claims))
        or (head_state != "observed" and head_revision == 0)
        or coverage_seq > event_seq or not _is_stored_utc_second(coverage_bytes)
        or not _is_stored_utc_second(evaluated_bytes) or evaluated_bytes < coverage_bytes
    ):
        raise ReviewStateError("invalid project review head")
    return ReviewHead(
        project_id, epoch, event_seq, head_revision, head_state, coverage_bytes.decode("ascii"), coverage_seq,
        head_claims, evaluated_bytes.decode("ascii"),
    )


def _step_disposition_from_details(
    details: dict, *, revision: int, reviewed_steps: dict[int, ReviewedStep], retired_step_ids: set[str],
) -> ReviewedStep:
    step_id, disposition = details.get("step_id"), details.get("disposition")
    keys = {"step_id", "step_generation", "disposition"}
    if (
        not _is_identity(step_id) or step_id in retired_step_ids or not _is_counter(details.get("step_generation"))
        or disposition not in ("same_reviewed_request_as", "retired_no_retry", "insufficient_evidence")
    ):
        raise ReviewStateError("invalid Step review disposition")
    if disposition == "same_reviewed_request_as":
        keys |= {"reviewed_revision", "reviewed_step_id"}
        reference = details.get("reviewed_revision")
        previous = reviewed_steps.get(reference) if _is_counter(reference) else None
        if previous is None or previous.step_id == step_id or previous.step_id != details.get("reviewed_step_id"):
            raise ReviewStateError("a duplicate must refer to a different previously reviewed Step")
    if details.keys() != keys:
        raise ReviewStateError("invalid Step review disposition details")
    return ReviewedStep(revision, step_id, disposition)


def _validate_review_closure(details: dict) -> None:
    if details.keys() != {"disposition"} or not _is_audit_text(details["disposition"], MAX_CLOSURE_DISPOSITION_BYTES):
        raise ReviewStateError("review closure requires a documented disposition")


def _criterion_retraction_event_seq(
    conn: sqlite3.Connection, head: ReviewHead, original: VerifiedCriterion, *, recorded_at: str,
) -> int:
    from cairn.server.evidence import read_operator_review_evidence

    message = "closed review correction requires a retraction of the verified binding"
    if original.basis_kind != "authenticated_event":
        raise ReviewStateError(message)
    try:
        evidence = read_operator_review_evidence(
            conn, head.project_id, original.basis_ref, through_event_seq=head.event_seq,
        )
    except HTTPException as exc:
        raise ReviewStateError(message) from exc
    if (
        evidence.evidence_at != original.evidence_at or evidence.retraction_event_seq is None
        or evidence.retracted_at is None or not original.recorded_at <= evidence.retracted_at <= recorded_at
    ):
        raise ReviewStateError(message)
    return evidence.retraction_event_seq


def read_review_ledger(conn: sqlite3.Connection, *, project_id: str) -> ReviewLedger:
    """Validate the immutable review prefix for authority and writes, not report rendering."""
    head = read_review_head(conn, project_id=project_id)
    holds = {row[2]: tuple(row) for row in conn.execute(_HOLD_SQL, (project_id,))}
    hold_reasons: set[HoldReason] = set()
    hold_epoch, hold_seq = 0, head.coverage_start_event_seq
    verified: dict[int, VerifiedCriterion] = {}
    active: dict[tuple[str, str], VerifiedCriterion] = {}
    evidence_seen: set[tuple[str, str, str, int | str]] = set()
    statements: dict[tuple[str, str], str] = {}
    revoked: set[int] = set()
    reviewed_steps: dict[int, ReviewedStep] = {}
    retired_step_ids: set[str] = set()
    state: ReviewState = "observed"
    revision, claims, last_at, claim_due_at = 0, 0, head.coverage_started_utc, None
    evaluated_bytes = head.last_evaluated_utc.encode("ascii")
    for expected, row in enumerate(conn.execute(_RECORD_SQL + " ORDER BY review_revision", (project_id,)), 1):
        row_id, revision, actor_bytes, time_bytes, kind, raw, key, request_hash = row
        operator_command = key is not None
        if (
            row_id != project_id or not _is_counter(revision) or revision != expected or revision > head.review_revision
            or not _is_stored_utc_second(time_bytes) or not last_at.encode("ascii") <= time_bytes <= evaluated_bytes
            or (operator_command and not (_is_digest_bytes(key) and _is_digest_bytes(request_hash)))
            or (not operator_command and request_hash is not None)
        ):
            raise ReviewStateError("invalid project review ledger prefix")
        if operator_command or kind in (b"criterion_verified", b"criterion_revoked"):
            _reviewer_from_bytes(actor_bytes, operator_command=operator_command)
        last_at = time_bytes.decode("ascii")
        details = _decode_record_details(raw)
        if kind == b"hold" and state in ("observed", "held") and not operator_command:
            occurrence = holds.pop(revision, None)
            if occurrence is None:
                raise ReviewStateError("missing matching project review hold")
            held_id, reason, held_revision, detected, held_epoch, held_seq = occurrence
            if (
                actor_bytes != _SYSTEM_ACTOR.encode("ascii") or held_id != project_id or held_revision != revision
                or reason is None or reason in hold_reasons or detected != time_bytes
                or not _is_counter(held_epoch) or not hold_epoch <= held_epoch <= head.project_epoch
                or not _is_counter(held_seq) or not hold_seq <= held_seq <= head.event_seq
            ):
                raise ReviewStateError("invalid project review hold occurrence")
            if revision == 1 and reason == "no_verified_progress" and raw in _DETAILS_BY_TRIGGER.values():
                # V14 had no charge audit. Preserve that frozen count without backfill.
                claims = head.fresh_claims_since_coverage
            else:
                if reason == "storage_high_water":
                    basis = _storage_basis_from_details(
                        details, project_created_at=_review_project_instance(conn, project_id), detected_at=last_at,
                    )
                else:
                    basis = _hold_basis_from_prefix(
                        conn, head, reason, details, claim_due_at=claim_due_at,
                        active=active.values(), recorded_at=last_at, event_seq=held_seq,
                    )
                if canonical_json_bytes(_hold_details(head.coverage_started_utc, head.coverage_start_event_seq, basis)) != raw:
                    raise ReviewStateError("invalid first-trip basis for project review hold")
            hold_reasons.add(reason)
            hold_epoch, hold_seq = held_epoch, held_seq
            state = "held"
        elif kind == b"claim_charged" and state == "observed" and not operator_command:
            if actor_bytes != _SYSTEM_ACTOR.encode("ascii") or not _is_claim_details(details) or claims >= _FRESH_CLAIM_LIMIT:
                raise ReviewStateError("invalid project review claim charge")
            claims += 1
            if claims == _FRESH_CLAIM_LIMIT:
                claim_due_at = last_at
        elif kind in (b"criterion_verified", b"criterion_revoked") and (
            (state == "observed" and not operator_command) or (state == "under_review" and operator_command)
            or (state == "closed" and operator_command and kind == b"criterion_revoked")
        ):
            if kind == b"criterion_verified":
                criterion = _verification_from_details(
                    details, revision=revision, recorded_at=last_at, event_seq=head.event_seq, operator_command=operator_command,
                )
                if criterion.identity in active or criterion.evidence_identity in evidence_seen:
                    raise ReviewStateError("duplicate verification in project review prefix")
                if criterion.criterion_statement is not None and statements.setdefault(
                    criterion.identity, criterion.criterion_statement,
                ) != criterion.criterion_statement:
                    raise ReviewStateError("predeclared criterion statement changed")
                verified[revision] = active[criterion.identity] = criterion
                evidence_seen.add(criterion.evidence_identity)
            else:
                original = details.get("verified_revision")
                if not _is_counter(original) or original not in verified or original in revoked:
                    raise ReviewStateError("invalid criterion revocation in project review prefix")
                expected_details = {"verified_revision": original}
                if state == "closed":
                    expected_details["retraction_event_seq"] = _criterion_retraction_event_seq(
                        conn, head, verified[original], recorded_at=last_at,
                    )
                if canonical_json_bytes(expected_details) != raw:
                    raise ReviewStateError("invalid criterion revocation in project review prefix")
                revoked.add(original)
                del active[verified[original].identity]
        elif kind == b"review_started" and state == "held" and operator_command and not details:
            state = "under_review"
        elif kind == b"work_disposition" and state == "under_review" and operator_command:
            reviewed = _step_disposition_from_details(
                details, revision=revision, reviewed_steps=reviewed_steps, retired_step_ids=retired_step_ids,
            )
            reviewed_steps[revision] = reviewed
            if reviewed.disposition == "retired_no_retry":
                retired_step_ids.add(reviewed.step_id)
        elif kind == b"review_closed" and state == "under_review" and operator_command:
            _validate_review_closure(details)
            state = "closed"
        else:
            raise ReviewStateError("unsupported project review ledger event for current state")

    if (
        holds or revision != head.review_revision or claims != head.fresh_claims_since_coverage
        or (revision and last_at != head.last_evaluated_utc) or state != head.state
    ):
        raise ReviewStateError("project review head does not match its ledger prefix")
    return ReviewLedger(
        project_id, head.project_epoch, head.event_seq, revision, state, head.coverage_started_utc,
        head.coverage_start_event_seq, claims, head.last_evaluated_utc, claim_due_at, tuple(verified.values()),
        frozenset(revoked), frozenset(hold_reasons), tuple(reviewed_steps.values()),
    )


def _require_write_transaction(conn: sqlite3.Connection) -> None:
    if not conn.in_transaction:
        raise ReviewStateError("project review requires a caller-owned BEGIN IMMEDIATE")


def read_review_membership(conn: sqlite3.Connection, *, project_id: str) -> str | None:
    """Return the enrollment time; only a successful lookup can report no marker."""
    _require_write_transaction(conn)
    row = conn.execute(
        "SELECT CASE WHEN typeof(enrolled_at) = 'text' THEN CAST(enrolled_at AS BLOB) END "
        "FROM project_review_membership WHERE project_id = ?", (project_id,),
    ).fetchone()
    if row is None:
        return None
    if not _is_stored_utc_second(row[0]):
        raise ReviewStateError("invalid project review membership")
    return row[0].decode("ascii")


def read_review_clock_high_water(conn: sqlite3.Connection, *, project_id: str) -> str:
    _require_write_transaction(conn)
    row = conn.execute(
        "SELECT CASE WHEN typeof(high_water_utc) = 'text' THEN CAST(high_water_utc AS BLOB) END "
        "FROM project_review_clock WHERE project_id = ?", (project_id,),
    ).fetchone()
    if row is None or not _is_stored_utc_second(row[0]):
        raise ReviewStateError("missing or invalid project review clock high-water mark")
    return row[0].decode("ascii")


def enroll_project_review(
    conn: sqlite3.Connection, *, project_id: str, enrolled_at: str,
    coverage_started_utc: str, coverage_start_event_seq: int,
) -> ReviewLedger:
    """Initialize and read back an attested cut; the caller owns BEGIN IMMEDIATE and rollback.

    The caller must establish coverage independently (including zero claims since
    the cut). This cannot infer or backfill history from the graph or a migration.
    """
    _require_write_transaction(conn)
    if (
        not _is_identity(project_id, max_bytes=256) or not _is_canonical_utc_second(enrolled_at)
        or not _is_canonical_utc_second(coverage_started_utc) or coverage_started_utc > enrolled_at
        or not _is_counter(coverage_start_event_seq)
    ):
        raise ReviewStateError("invalid project review enrollment cut")
    fence = conn.execute("SELECT event_seq FROM projects WHERE id = ?", (project_id,)).fetchone()
    if fence is None or not _is_counter(fence[0]) or fence[0] != coverage_start_event_seq:
        raise ReviewStateError("project changed before review enrollment")
    if conn.execute(
        "INSERT INTO project_review_membership (project_id, enrolled_at) VALUES (?, ?)",
        (project_id, enrolled_at),
    ).rowcount != 1:
        raise ReviewStateError("project review membership was not written")
    if conn.execute(
        "INSERT INTO project_review (project_id, review_revision, state, coverage_started_utc, "
        "coverage_start_event_seq, fresh_claims_since_coverage, last_evaluated_utc) "
        "VALUES (?, 0, 'observed', ?, ?, 0, ?)",
        (project_id, coverage_started_utc, coverage_start_event_seq, enrolled_at),
    ).rowcount != 1:
        raise ReviewStateError("initial project review head was not written")
    if conn.execute(
        "INSERT INTO project_review_clock (project_id, high_water_utc) VALUES (?, ?)", (project_id, enrolled_at),
    ).rowcount != 1:
        raise ReviewStateError("initial project review clock was not written")
    ledger = read_review_ledger(conn, project_id=project_id)
    if (
        read_review_clock_high_water(conn, project_id=project_id) != enrolled_at
        or read_review_membership(conn, project_id=project_id) != enrolled_at
        or ledger.state != "observed" or ledger.review_revision != 0
        or ledger.event_seq != coverage_start_event_seq
        or ledger.coverage_started_utc != coverage_started_utc or ledger.coverage_start_event_seq != coverage_start_event_seq
        or ledger.last_evaluated_utc != enrolled_at
    ):
        raise ReviewStateError("project review enrollment readback mismatch")
    return ledger


def _review_command_result_state(kind: str, *, records_retraction: bool) -> Literal["under_review", "closed"]:
    if kind not in _REVIEW_COMMAND_RESULT_STATE:
        raise ReviewStateError("invalid stored project review command")
    if kind == "criterion_revoked" and records_retraction:
        return "closed"
    return _REVIEW_COMMAND_RESULT_STATE[kind]


def _command_receipt(conn: sqlite3.Connection, submission: ReviewSubmission) -> ReviewCommandReceipt | None:
    row = conn.execute(
        "SELECT review_revision, kind, recorded_at, request_hash, "
        "json_type(details_json, '$.retraction_event_seq') IS NOT NULL FROM project_review_records "
        "WHERE project_id = ? AND actor_id = ? AND submission_key_sha256 = ?",
        (submission.ledger.project_id, submission.actor_id, submission.submission_key_sha256),
    ).fetchone()
    if row is None:
        return None
    revision, kind, recorded_at, request_hash, records_retraction = row
    if request_hash != submission.request_hash:
        raise IdempotencyConflict("Review submission key already binds a different command")
    return ReviewCommandReceipt(
        revision, kind, _review_command_result_state(kind, records_retraction=bool(records_retraction)), recorded_at,
    )


def prepare_review_submission(
    conn: sqlite3.Connection, *, project_id: str, actor_id: str, submission_key: str,
    expected_review_revision: int, payload: dict,
) -> ReviewSubmission | ReviewCommandReceipt:
    """Read an exact retry before applying the fresh command's review-revision CAS."""
    _require_write_transaction(conn)
    if not _is_operator_reviewer(actor_id) or not _is_identity(submission_key) or not _is_counter(expected_review_revision):
        raise ReviewStateError("invalid project review command identity")
    enrolled_at = read_review_membership(conn, project_id=project_id)
    ledger = read_review_ledger(conn, project_id=project_id)
    if enrolled_at is None or not ledger.coverage_started_utc <= enrolled_at <= ledger.last_evaluated_utc:
        raise ReviewStateError("missing or invalid governed project review coverage")
    submission = ReviewSubmission(
        ledger, actor_id, hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
        hashlib.sha256(canonical_json_bytes({
            "api_version": 1, "expected_review_revision": expected_review_revision, "payload": payload,
        })).hexdigest(),
    )
    replay = _command_receipt(conn, submission)
    if replay is not None:
        return replay
    if ledger.review_revision != expected_review_revision:
        raise ReviewRevisionConflict("Project review revision changed")
    return submission


def written_review_command(conn: sqlite3.Connection, submission: ReviewSubmission) -> ReviewCommandReceipt:
    receipt = _command_receipt(conn, submission)
    if receipt is None or receipt.review_revision != submission.ledger.review_revision + 1:
        raise ReviewStateError("missing project review command readback")
    return receipt


def _append_review_event(
    conn: sqlite3.Connection, ledger: ReviewLedger, *, kind: str, actor_id: str, recorded_at: str,
    details: dict, hold_reason: HoldReason | None = None, submission: ReviewSubmission | None = None,
) -> None:
    if not _is_review_clock(recorded_at, ledger):
        raise ReviewStateError("invalid or stale project review write time")
    if ledger.review_revision >= _MAX_COUNTER:
        raise ReviewStateError("project review revision exhausted")
    revision = ledger.review_revision + 1
    state = "held" if hold_reason is not None else ledger.state
    key = request_hash = None
    if submission is not None:
        if submission.ledger is not ledger or submission.actor_id != actor_id:
            raise ReviewStateError("review command does not match its submitted identity")
        state = _review_command_result_state(kind, records_retraction="retraction_event_seq" in details)
        key, request_hash = submission.submission_key_sha256, submission.request_hash
    claims = ledger.fresh_claims_since_coverage + (kind == "claim_charged")
    raw = canonical_json_bytes(details)
    if len(raw) > 4096:
        raise ReviewStateError("project review record exceeds its byte limit")
    if conn.execute(
        "INSERT INTO project_review_records (project_id, review_revision, actor_id, recorded_at, kind, "
        "details_json, submission_key_sha256, request_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (ledger.project_id, revision, actor_id, recorded_at, kind, raw.decode("utf-8"), key, request_hash),
    ).rowcount != 1:
        raise ReviewStateError("project review record was not written")
    if hold_reason is not None and conn.execute(
        "INSERT INTO project_review_holds (project_id, reason, review_revision, detected_at, project_epoch, event_seq) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (ledger.project_id, hold_reason, revision, recorded_at, ledger.project_epoch, ledger.event_seq),
    ).rowcount != 1:
        raise ReviewStateError("project review hold was not written")
    if conn.execute(
        "UPDATE project_review SET review_revision = ?, state = ?, fresh_claims_since_coverage = ?, last_evaluated_utc = ? "
        "WHERE project_id = ? AND review_revision = ? AND state = ?",
        (revision, state, claims, recorded_at, ledger.project_id, ledger.review_revision, ledger.state),
    ).rowcount != 1:
        raise ReviewStateError("project review head transition was not written")

    records = conn.execute(_RECORD_SQL + " AND review_revision > ? LIMIT 2", (ledger.project_id, ledger.review_revision)).fetchall()
    holds = conn.execute(_HOLD_SQL + " AND review_revision > ? LIMIT 2", (ledger.project_id, ledger.review_revision)).fetchall()
    time_bytes = recorded_at.encode("ascii")
    if (
        not _matches_row(_read_head(conn, ledger.project_id), (
            ledger.project_id, revision, state, ledger.coverage_started_utc.encode("ascii"),
            ledger.coverage_start_event_seq, claims, time_bytes,
        ))
        or len(records) != 1 or not _matches_row(tuple(records[0]), (
            ledger.project_id, revision, actor_id.encode("utf-8"), time_bytes, kind.encode("ascii"), raw,
            None if key is None else key.encode("ascii"), None if request_hash is None else request_hash.encode("ascii"),
        ))
        or (bool(holds) if hold_reason is None else (
            len(holds) != 1 or not _matches_row(tuple(holds[0]), (
                ledger.project_id, hold_reason, revision, time_bytes, ledger.project_epoch, ledger.event_seq,
            ))
        ))
    ):
        raise ReviewStateError("project review ledger readback did not match the requested write")


def _criterion_write_ledger(
    conn: sqlite3.Connection, project_id: str, actor_id: str, recorded_at: str, submission: ReviewSubmission | None,
    *, allow_closed: bool = False,
) -> ReviewLedger:
    _require_write_transaction(conn)
    if submission is None:
        ledger = read_review_ledger(conn, project_id=project_id)
        permitted = ledger.state == "observed" and _is_reviewer(actor_id)
    else:
        ledger = submission.ledger
        permitted = (
            (ledger.state == "under_review" or (allow_closed and ledger.state == "closed"))
            and ledger.project_id == project_id and submission.actor_id == actor_id
        )
    if not permitted or not _is_review_clock(recorded_at, ledger):
        required_state = "observed coverage" if submission is None else "a project under review"
        raise ReviewStateError(f"criterion review requires {required_state}, a reviewer and a current clock")
    return ledger


def verify_criterion(
    conn: sqlite3.Connection, *, project_id: str, actor_id: str, recorded_at: str, attestation: CriterionAttestation,
    submission: ReviewSubmission | None = None,
) -> Literal["recorded", "already_recorded", "already_satisfied"]:
    """Append evidence credit; the caller owns BEGIN IMMEDIATE and rollback on error."""
    ledger = _criterion_write_ledger(conn, project_id, actor_id, recorded_at, submission)
    if attestation.project_id != project_id or attestation.validity != "current":
        raise ReviewStateError("criterion evidence is not current for this project instance")
    details = {
        "root_incarnation": attestation.root_incarnation, "criterion_id": attestation.criterion_id,
        "evidence_at": attestation.evidence_at, "basis_kind": attestation.basis_kind, "basis_ref": attestation.basis_ref,
    }
    if submission is not None:
        details["criterion_statement"] = attestation.criterion_statement
    criterion = _verification_from_details(
        details, revision=ledger.review_revision + 1, recorded_at=recorded_at, event_seq=ledger.event_seq,
        operator_command=submission is not None,
    )
    for prior in ledger.verifications:
        if (prior.identity == criterion.identity and prior.criterion_statement is not None
                and prior.criterion_statement != criterion.criterion_statement):
            raise ReviewStateError("predeclared criterion statement changed")
        if prior.evidence_identity == criterion.evidence_identity:
            if prior.evidence_at != criterion.evidence_at:
                raise ReviewStateError("trusted evidence time changed for the same attested basis")
            return "already_recorded"
    if any(prior.identity == criterion.identity for prior in _active_criteria(ledger)):
        return "already_satisfied"
    _append_review_event(
        conn, ledger, kind="criterion_verified", actor_id=actor_id, recorded_at=recorded_at, details=details, submission=submission,
    )
    return "recorded"


def revoke_criterion(
    conn: sqlite3.Connection, *, project_id: str, actor_id: str, recorded_at: str, verified_revision: int,
    submission: ReviewSubmission | None = None,
) -> Literal["recorded", "already_revoked"]:
    """Append a correction without granting new credit; after closure require a direct retraction."""
    ledger = _criterion_write_ledger(conn, project_id, actor_id, recorded_at, submission, allow_closed=True)
    original = next((item for item in ledger.verifications if item.review_revision == verified_revision), None)
    if not _is_counter(verified_revision) or original is None:
        raise ReviewStateError("criterion revocation has no original verification")
    if verified_revision in ledger.revoked_revisions:
        return "already_revoked"
    details = {"verified_revision": verified_revision}
    if ledger.state == "closed":
        details["retraction_event_seq"] = _criterion_retraction_event_seq(conn, ledger, original, recorded_at=recorded_at)
    _append_review_event(
        conn, ledger, kind="criterion_revoked", actor_id=actor_id, recorded_at=recorded_at,
        details=details, submission=submission,
    )
    return "recorded"


def start_review(conn: sqlite3.Connection, submission: ReviewSubmission, *, recorded_at: str) -> None:
    _require_write_transaction(conn)
    if submission.ledger.state != "held":
        raise ReviewStateError("only a held project can enter review")
    _append_review_event(
        conn, submission.ledger, kind="review_started", actor_id=submission.actor_id, recorded_at=recorded_at,
        details={}, submission=submission,
    )


def close_review(conn: sqlite3.Connection, submission: ReviewSubmission, *, recorded_at: str, disposition: str) -> None:
    _require_write_transaction(conn)
    if submission.ledger.state != "under_review":
        raise ReviewStateError("only a project under review can be closed")
    details = {"disposition": disposition}
    _validate_review_closure(details)
    _append_review_event(
        conn, submission.ledger, kind="review_closed", actor_id=submission.actor_id, recorded_at=recorded_at,
        details=details, submission=submission,
    )


def record_work_disposition(
    conn: sqlite3.Connection, submission: ReviewSubmission, *, recorded_at: str, step_id: str,
    disposition: WorkDisposition, reviewed_revision: int | None,
) -> None:
    from cairn.server.step_admission import UNCLAIMED_EXECUTE_STEP_SQL

    _require_write_transaction(conn)
    ledger = submission.ledger
    if ledger.state != "under_review" or not _is_identity(step_id):
        raise ReviewStateError("work dispositions require a Step on a project under review")
    row = conn.execute(
        f"SELECT s.generation, p.status, ({UNCLAIMED_EXECUTE_STEP_SQL}) AND NOT EXISTS ("
        "SELECT 1 FROM executions e WHERE e.project_id = s.project_id AND e.step_id = s.id "
        "AND e.status IN ('claimed', 'running', 'uncertain')) AS ordinary_open "
        "FROM steps s JOIN projects p ON p.id = s.project_id WHERE s.project_id = ? AND s.id = ?",
        (ledger.project_id, step_id),
    ).fetchone()
    if row is None:
        raise ReviewStateError("Step not found in this project instance")
    if disposition == "retired_no_retry" and (row["status"] != "stopped" or row["ordinary_open"] != 1):
        raise ReviewStateError("only an ordinary open Step on a stopped project can be retired in review")
    reviewed_steps = {item.review_revision: item for item in ledger.reviewed_steps}
    details = {"step_id": step_id, "step_generation": row["generation"], "disposition": disposition}
    if reviewed_revision is not None:
        previous = reviewed_steps.get(reviewed_revision)
        details.update(reviewed_revision=reviewed_revision, reviewed_step_id=None if previous is None else previous.step_id)
    _step_disposition_from_details(
        details, revision=ledger.review_revision + 1, reviewed_steps=reviewed_steps,
        retired_step_ids={item.step_id for item in ledger.reviewed_steps if item.disposition == "retired_no_retry"},
    )
    _append_review_event(
        conn, ledger, kind="work_disposition", actor_id=submission.actor_id, recorded_at=recorded_at,
        details=details, submission=submission,
    )


def charge_fresh_claim(
    conn: sqlite3.Connection, *, project_id: str, recorded_at: str, claim_kind: Literal["decide", "execute"],
    receipt_disposition: Literal["fresh", "exact_replay"], root_incarnation: str | None = None,
) -> Literal["charged", "exact_replay"]:
    """Account for a trusted fresh claim in its caller-owned BEGIN IMMEDIATE, never for replay.

    This is accounting, not a grant. The caller evaluates elapsed time before charging,
    records the last-slot hold in the same transaction, and lets errors unwind it.
    """
    _require_write_transaction(conn)
    if receipt_disposition == "exact_replay":
        return "exact_replay"
    details = {"claim_kind": claim_kind, "root_incarnation": root_incarnation}
    if receipt_disposition != "fresh" or not _is_claim_details(details):
        raise ReviewStateError("invalid claim charge")
    ledger = read_review_ledger(conn, project_id=project_id)
    if ledger.state != "observed" or ledger.fresh_claims_since_coverage >= _FRESH_CLAIM_LIMIT:
        raise ReviewStateError("project review denies a fresh charge")
    _append_review_event(conn, ledger, kind="claim_charged", actor_id=_SYSTEM_ACTOR, recorded_at=recorded_at, details=details)
    return "charged"


def record_review_hold(
    conn: sqlite3.Connection, *, project_id: str, reason: HoldReason, detected_at: str,
    basis: ReviewHoldBasis,
) -> Literal["recorded", "already_held"]:
    """Persist a typed first occurrence in the caller-owned BEGIN IMMEDIATE.

    An existing occurrence is recognized by its own valid audit revision, not by the
    latest head, the newly offered trigger, or the detection clock. Errors must unwind
    the caller's transaction; the outcome is provisional until caller commit.
    """
    _require_write_transaction(conn)
    if reason not in (
        "no_verified_progress", "reconciliation_required", "context_capacity_exhausted", "storage_high_water",
    ) or not _is_canonical_utc_second(detected_at):
        raise ReviewStateError("invalid hold reason or detection time")
    ledger = read_review_ledger(conn, project_id=project_id)
    if reason in ledger.hold_reasons:
        return "already_held"
    if reason == "no_verified_progress" and isinstance(basis, (ClaimBudgetTrip, ElapsedProgressTrip)):
        roots = (basis.root_incarnation,) if isinstance(basis, ElapsedProgressTrip) else ()
        if evaluate_progress_trip(conn, ledger, unresolved_roots=roots, now=detected_at) != basis:
            raise ReviewStateError("first-trip basis does not match the current ledger")
    elif reason == "context_capacity_exhausted" and isinstance(basis, CapacityBasis):
        if ledger.state not in ("observed", "held"):
            raise ReviewStateError("cannot append a capacity hold after review has started")
    elif reason == "storage_high_water" and isinstance(basis, StorageHoldBasis):
        enrolled_at = read_review_membership(conn, project_id=project_id)
        if (
            ledger.state not in ("observed", "held") or enrolled_at is None
            or not ledger.coverage_started_utc <= enrolled_at <= ledger.last_evaluated_utc
        ):
            raise ReviewStateError("storage hold requires observed or held governed coverage")
        _storage_basis_from_details(
            {"storage": basis.model_dump(mode="json")}, project_created_at=_review_project_instance(conn, project_id),
            detected_at=detected_at,
        )
    elif reason != "reconciliation_required" or not isinstance(basis, ReconciliationBasis):
        raise ReviewStateError("missing typed project review hold basis")
    _append_review_event(
        conn, ledger, kind="hold", actor_id=_SYSTEM_ACTOR, recorded_at=detected_at, hold_reason=reason,
        details=_hold_details(ledger.coverage_started_utc, ledger.coverage_start_event_seq, basis),
    )
    return "recorded"
