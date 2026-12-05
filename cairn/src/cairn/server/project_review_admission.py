"""Transactional fresh-work admission and independent elapsed review."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
import logging
import sqlite3
from typing import Literal

import anyio
from fastapi import HTTPException

from cairn.context_capacity import CapacityBasis, CapacityMeasurement, SchedulingCapacityReport
from cairn.server.db import get_conn
from cairn.server.project_review import (
    ClaimBudgetTrip,
    ElapsedProgressTrip,
    ReviewLedger,
    ReviewStateError,
    _is_review_clock,
    charge_fresh_claim,
    evaluate_progress_trip,
    governed_coverage_status,
    read_review_clock_high_water,
    read_review_head,
    read_review_ledger,
    read_review_membership,
    record_review_hold,
    trip_timing,
)
from cairn.server.project_review_storage import (
    RetainedStoragePolicy,
    StorageMeasurementError,
    measure_retained_storage,
    remember_storage_observation,
    storage_policy,
)
from cairn.server.services import build_project_detail, get_project_or_404, utcnow

LOG = logging.getLogger(__name__)

_UNRESOLVED_ROOTS_SQL = (
    "SELECT id FROM goals WHERE project_id = ? AND parent_goal_id IS NULL AND status = 'active' ORDER BY id"
)
_WATCHDOG_PAGE_SQL = (
    "SELECT project_id FROM project_review_membership WHERE project_id > ? ORDER BY project_id LIMIT ?"
)
_WATCHDOG_PAGE_SIZE = 64
_WATCHDOG_PAGE_SECONDS = 0.25
_WATCHDOG_IDLE_SECONDS = 5
_SAVEPOINT = "project_review_fresh_work"

_ClaimKind = Literal["decide", "execute"]
_Fault = Literal["coverage_unavailable", "clock_unavailable", "storage_unavailable"]


class _AdmissionFault(Exception):
    def __init__(self, reason: _Fault):
        super().__init__(reason)
        self.reason = reason


class _HeldForReview(Exception):
    """The surrounding transaction must commit before reporting a durable hold."""

    def __init__(self, denial: HTTPException | None = None):
        self.denial = denial


class ProjectionCapacityError(HTTPException):
    """A known projection guard fired; the HTTP message is not measurement authority."""

    def __init__(self, detail: str | dict, measurement: CapacityMeasurement, *, snapshot_sha256: str | None = None):
        super().__init__(413, detail)
        self.measurement = measurement
        self.snapshot_sha256 = snapshot_sha256


def capacity_review_refusal(basis: CapacityBasis | None = None) -> HTTPException:
    return HTTPException(409, {
        "code": "PROJECT_REVIEW_REQUIRED",
        "message": "Decision capacity requires project review",
        "reason": "context_capacity_exhausted" if basis is not None else "capacity_basis_unverified",
        "retryable": False,
        "hold_persisted": basis is not None,
        **({"capacity": basis.model_dump(mode="json")} if basis is not None else {}),
    })


def _review_refusal(reason: _Fault | Literal["held", "storage_high_water"]) -> HTTPException:
    return HTTPException(409, {
        "code": "PROJECT_REVIEW_REQUIRED",
        "message": "Fresh project work requires review",
        "reason": reason,
        "retryable": False,
        "hold_persisted": reason in ("held", "storage_high_water"),
    })


def _read_governed_ledger(conn: sqlite3.Connection, project_id: str) -> ReviewLedger | None:
    try:
        enrolled_at = read_review_membership(conn, project_id=project_id)
        if enrolled_at is None:
            return None
        ledger = read_review_ledger(conn, project_id=project_id)
    except (ReviewStateError, sqlite3.Error, UnicodeError) as exc:
        raise _AdmissionFault("coverage_unavailable") from exc
    if (
        governed_coverage_status(project_id, governed_projects={project_id}, ledger=ledger) != "covered"
        or not ledger.coverage_started_utc <= enrolled_at <= ledger.last_evaluated_utc
        # P3 never commits the twelfth charge without its hold.
        or (ledger.state == "observed" and ledger.claim_budget_due_at is not None)
    ):
        raise _AdmissionFault("coverage_unavailable")
    return ledger


def _unresolved_roots(conn: sqlite3.Connection, project_id: str) -> tuple[str, ...]:
    # Top-level Goal IDs are immutable and not reused within a project instance.
    return tuple(row[0] for row in conn.execute(_UNRESOLVED_ROOTS_SQL, (project_id,)))


def _claim_root(conn: sqlite3.Connection, project_id: str, goal_id: str | None) -> str | None:
    if goal_id is None:
        return None
    row = conn.execute(
        "WITH RECURSIVE lineage(id, parent_goal_id) AS ("
        " SELECT id, parent_goal_id FROM goals WHERE project_id = ? AND id = ?"
        " UNION SELECT g.id, g.parent_goal_id FROM goals AS g JOIN lineage AS parent"
        " ON g.id = parent.parent_goal_id WHERE g.project_id = ?"
        ") SELECT id FROM lineage WHERE parent_goal_id IS NULL",
        (project_id, goal_id, project_id),
    ).fetchone()
    return None if row is None else row[0]


def _retain_review_time(conn: sqlite3.Connection, project_id: str, now: str) -> None:
    if conn.execute(
        "UPDATE project_review_clock SET high_water_utc = ? WHERE project_id = ? AND high_water_utc <= ?",
        (now, project_id, now),
    ).rowcount != 1 or read_review_clock_high_water(conn, project_id=project_id) != now:
        raise ReviewStateError("project review clock sample was not retained")


def _review_time(conn: sqlite3.Connection, ledger: ReviewLedger, *, retain: bool) -> str:
    try:
        now = utcnow()
        high_water = read_review_clock_high_water(conn, project_id=ledger.project_id)
    except (OSError, OverflowError, ValueError, ReviewStateError) as exc:
        raise _AdmissionFault("clock_unavailable") from exc
    if not _is_review_clock(now, ledger) or now < high_water:
        raise _AdmissionFault("clock_unavailable")
    if retain and now > high_water:
        _retain_review_time(conn, ledger.project_id, now)
    return now


def _observed_work_check(
    conn: sqlite3.Connection, project_id: str, ledger: ReviewLedger, *, retain_clock: bool,
) -> tuple[tuple[str, ...], str, ClaimBudgetTrip | ElapsedProgressTrip | None]:
    roots = _unresolved_roots(conn, project_id)
    now = _review_time(conn, ledger, retain=retain_clock)
    return roots, now, evaluate_progress_trip(conn, ledger, unresolved_roots=roots, now=now)


def _review_state_blocks_fresh_work(ledger: ReviewLedger) -> bool:
    """Ignore the retired no-progress brake while preserving unrelated review holds."""
    return ledger.state != "observed" and ledger.hold_reasons != frozenset({"no_verified_progress"})


def project_review_hold_confirmed(conn: sqlite3.Connection, project_id: str) -> bool:
    """Only a verified non-no-progress hold can authorize summary-based containment."""
    try:
        enrolled_at = read_review_membership(conn, project_id=project_id)
        if enrolled_at is None:
            return False
        ledger = read_review_ledger(conn, project_id=project_id)
        return (
            _review_state_blocks_fresh_work(ledger)
            and ledger.coverage_started_utc <= enrolled_at <= ledger.last_evaluated_utc
        )
    except (ReviewStateError, sqlite3.Error, UnicodeError):
        # Cannot confirm a durable hold. The fresh-work fence denies independently.
        return False


def project_review_blocks_fresh_work(conn: sqlite3.Connection, project_id: str) -> bool:
    """Read the remaining admission holds without creating a no-progress brake."""
    try:
        ledger = _read_governed_ledger(conn, project_id)
        return ledger is not None and _review_state_blocks_fresh_work(ledger)
    except (_AdmissionFault, ReviewStateError, sqlite3.Error):
        return True


def _record_trip(conn: sqlite3.Connection, project_id: str, trip: ClaimBudgetTrip | ElapsedProgressTrip) -> None:
    # The basis carries due time; detection is the sampled wall time. Operator
    # visibility requires a separate observation after this transaction commits.
    record_review_hold(
        conn, project_id=project_id, reason="no_verified_progress", detected_at=trip_timing(trip).detected_at, basis=trip,
    )


def _retained_storage_policy() -> RetainedStoragePolicy | None:
    try:
        return storage_policy()
    except StorageMeasurementError as exc:
        raise _AdmissionFault("storage_unavailable") from exc


def _observe_retained_storage(
    conn: sqlite3.Connection, ledger: ReviewLedger, policy: RetainedStoragePolicy,
) -> bool:
    try:
        observation = measure_retained_storage(
            conn, ledger.project_id, policy, clock=lambda: _review_time(conn, ledger, retain=True),
        )
    except StorageMeasurementError as exc:
        raise _AdmissionFault("storage_unavailable") from exc
    remember_storage_observation(ledger.project_id, observation)
    # Existing review transitions are not reopened to add another reason.
    reason = "storage_high_water"
    if ledger.state not in ("observed", "held") or reason in ledger.hold_reasons:
        return False
    basis = observation.hold_basis()
    if basis is None:
        return False
    return record_review_hold(
        conn, project_id=ledger.project_id, reason=reason, detected_at=basis.measured_at, basis=basis,
    ) == "recorded"


@dataclass(frozen=True, slots=True)
class _PreparedWork:
    review_revision: int
    checked_at: str
    unresolved_roots: tuple[str, ...]
    claim_kind: _ClaimKind | None
    goal_id: str | None


class ProjectReviewAdmission:
    def __init__(self, conn: sqlite3.Connection, project_id: str):
        self._conn = conn
        self._project_id = project_id
        self._prepared: _PreparedWork | None = None
        self._governed = False

    @property
    def governed(self) -> bool:
        return self._governed

    def refuse_capacity(self, basis: CapacityBasis) -> None:
        """Only call before graph staging or after the staging transaction has rolled back."""
        ledger = _read_governed_ledger(self._conn, self._project_id)
        if ledger is None:
            return
        self._governed = True
        reason = "context_capacity_exhausted"
        already_held = reason in ledger.hold_reasons
        if not already_held and ledger.state not in ("observed", "held"):
            raise capacity_review_refusal()
        record_review_hold(
            self._conn, project_id=self._project_id, reason=reason, basis=basis,
            detected_at=ledger.last_evaluated_utc if already_held else _review_time(self._conn, ledger, retain=True),
        )
        raise _HeldForReview(capacity_review_refusal(basis))

    def prepare_fresh_work(self, *, claim_kind: _ClaimKind | None = None, goal_id: str | None = None) -> None:
        """Check after replay discrimination, before staging any fresh writes."""
        project_id, conn = self._project_id, self._conn
        ledger = _read_governed_ledger(conn, project_id)
        if ledger is None:
            return
        self._governed = True
        if _review_state_blocks_fresh_work(ledger):
            raise _HeldForReview
        roots, now, trip = _observed_work_check(conn, project_id, ledger, retain_clock=True)
        if trip is not None and ledger.state == "observed":
            _record_trip(conn, project_id, trip)
            ledger = read_review_ledger(conn, project_id=project_id)
        policy = _retained_storage_policy()
        if policy is not None and _observe_retained_storage(conn, ledger, policy):
            raise _HeldForReview(_review_refusal("storage_high_water"))
        conn.execute(f"SAVEPOINT {_SAVEPOINT}")
        self._prepared = _PreparedWork(ledger.review_revision, now, roots, claim_kind, goal_id)

    def _finish(self) -> None:
        work = self._prepared
        if work is None:
            return
        project_id, conn = self._project_id, self._conn
        ledger = _read_governed_ledger(conn, project_id)
        if (
            ledger is None
            or _review_state_blocks_fresh_work(ledger)
            or ledger.review_revision != work.review_revision
        ):
            raise _AdmissionFault("coverage_unavailable")
        # A staged completion cannot remove an unresolved root from its own check.
        roots = work.unresolved_roots
        root = _claim_root(conn, project_id, work.goal_id)
        # Sample time after preparation and receipt verification, at the final
        # grant boundary. Provisional work is not allowed to survive a late trip.
        now = _review_time(conn, ledger, retain=False)
        trip = evaluate_progress_trip(conn, ledger, unresolved_roots=roots, now=now)
        conn.execute(f"RELEASE {_SAVEPOINT}")
        if now > work.checked_at:
            _retain_review_time(conn, project_id, now)
        if trip is not None and ledger.state == "observed":
            _record_trip(conn, project_id, trip)
            ledger = read_review_ledger(conn, project_id=project_id)
        if work.claim_kind is not None and ledger.state == "observed":
            charge_fresh_claim(
                conn, project_id=project_id, recorded_at=now, claim_kind=work.claim_kind,
                receipt_disposition="fresh", root_incarnation=root,
            )
            trip = evaluate_progress_trip(
                conn, read_review_ledger(conn, project_id=project_id), unresolved_roots=roots, now=now,
            )
            if trip is not None:
                _record_trip(conn, project_id, trip)


@contextmanager
def review_write_transaction(project_id: str) -> Iterator[tuple[sqlite3.Connection, ProjectReviewAdmission]]:
    """Serialize initial reads and writes; an ordinary error still rolls back everything."""
    admission = None
    denial = None
    try:
        with get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            admission = ProjectReviewAdmission(conn, project_id)
            try:
                yield conn, admission
                admission._finish()
            except _HeldForReview as exc:
                denial = exc.denial or _review_refusal("held")
    except _AdmissionFault as exc:
        raise _review_refusal(exc.reason) from exc
    except (ReviewStateError, sqlite3.Error) as exc:
        if admission is not None and not admission._governed:
            raise
        LOG.warning("Project review write transaction failed (%s)", type(exc).__name__)
        raise _review_refusal("storage_unavailable") from exc
    if denial is not None:
        raise denial


def report_scheduling_capacity(*, project_id: str, report: SchedulingCapacityReport) -> None:
    """Reproduce the scheduling projection's refusal without entering fresh-work admission."""
    with review_write_transaction(project_id) as (conn, review):
        try:
            project = get_project_or_404(conn, project_id)
            if (
                project["status"] != "active"
                or (project["created_at"], project["project_epoch"])
                != (report.project_created_at, report.project_epoch)
            ):
                raise ValueError("scheduling capacity report is not for the current active project instance")
            build_project_detail(conn, project_id, project_row=project)
        except ProjectionCapacityError as exc:
            measurement = exc.measurement
        except (HTTPException, KeyError, RecursionError, sqlite3.Error, TypeError, ValueError) as exc:
            raise capacity_review_refusal() from exc
        else:
            raise capacity_review_refusal()
        if measurement != report.measurement:
            raise capacity_review_refusal()
        review.refuse_capacity(CapacityBasis(
            **measurement.model_dump(), source="scheduling_read",
            project_created_at=project["created_at"], snapshot_sha256=None,
        ))


@dataclass(frozen=True, slots=True)
class ReviewWatchdogPage:
    next_after: str
    inspected: int
    recorded: int


def sweep_project_review(after_project_id: str = "") -> ReviewWatchdogPage:
    """Seek one bounded membership page; each candidate has a short independent write transaction."""
    with get_conn() as conn:
        members = conn.execute(_WATCHDOG_PAGE_SQL, (after_project_id, _WATCHDOG_PAGE_SIZE)).fetchall()
    recorded = 0
    for inspected, (project_id,) in enumerate(members, 1):
        trip = None
        try:
            with get_conn() as conn:
                conn.execute("BEGIN IMMEDIATE")
                ledger = _read_governed_ledger(conn, project_id)
                if ledger is None:
                    continue
                if ledger.state == "observed":
                    _, _, trip = _observed_work_check(conn, project_id, ledger, retain_clock=True)
                    if trip is not None:
                        _record_trip(conn, project_id, trip)
        except _AdmissionFault as exc:
            LOG.warning("Project review watchdog evaluation refused for %s (%s)", project_id, exc.reason)
            continue
        except (ReviewStateError, sqlite3.Error) as exc:
            # Do not multiply a storage/lock failure by the whole page. Revisit
            # this project on the next pass without starving later candidates.
            LOG.warning("Project review watchdog write failed for %s (%s)", project_id, type(exc).__name__)
            return ReviewWatchdogPage(project_id, inspected, recorded)
        recorded += trip is not None
        try:
            policy = _retained_storage_policy()
            if policy is not None:
                # A storage fault must not roll back an independently detected elapsed hold.
                with get_conn() as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    ledger = _read_governed_ledger(conn, project_id)
                    storage_hold = ledger is not None and _observe_retained_storage(conn, ledger, policy)
                recorded += storage_hold and trip is None
        except _AdmissionFault as exc:
            LOG.warning("Retained storage watchdog evaluation refused for %s (%s)", project_id, exc.reason)
        except (ReviewStateError, sqlite3.Error) as exc:
            LOG.warning("Retained storage watchdog evaluation failed for %s (%s)", project_id, type(exc).__name__)
            return ReviewWatchdogPage(project_id, inspected, recorded)
    return ReviewWatchdogPage(members[-1][0] if len(members) == _WATCHDOG_PAGE_SIZE else "", len(members), recorded)


async def run_project_review_watchdog() -> None:
    after_project_id = ""
    while True:
        try:
            page = await anyio.to_thread.run_sync(sweep_project_review, after_project_id)
            after_project_id = page.next_after
            delay = _WATCHDOG_PAGE_SECONDS if after_project_id else _WATCHDOG_IDLE_SECONDS
        except sqlite3.Error as exc:
            LOG.warning("Project review watchdog could not enumerate membership (%s)", type(exc).__name__)
            delay = _WATCHDOG_IDLE_SECONDS
        await anyio.sleep(delay)
