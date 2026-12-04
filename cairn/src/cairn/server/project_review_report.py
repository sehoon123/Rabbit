"""Bounded operator-only projections of a committed project review snapshot."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict
from datetime import datetime
import sqlite3
from typing import TYPE_CHECKING

from cairn.server.commands import canonical_json_bytes
from cairn.server.models import PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
from cairn.server.project_review import (
    ClaimBudgetTrip,
    ElapsedProgressTrip,
    ReconciliationBasis,
    ReviewHead,
    ReviewStateError,
    _DETAILS_BY_TRIGGER,
    _ELAPSED_LIMIT,
    _FRESH_CLAIM_LIMIT,
    _REVIEW_POLICY,
    _SYSTEM_ACTOR,
    _capacity_basis_from_details,
    _decode_record_details,
    _hold_details,
    _is_canonical_utc_second,
    _is_counter,
    _is_identity,
    _is_review_clock,
    _storage_basis_from_details,
    effective_criterion_progress,
    projected_criterion_verification,
    root_progress_from_time,
    trip_timing,
)
from cairn.server.project_review_audit import (
    AUDIT_CAPTURE_PATH,
    AUDIT_PAGE_PATH,
    AUDIT_WORK_CLASSES,
    INCONCLUSIVE_CONCLUSIONS_SQL,
)
from cairn.server.project_review_storage import retained_storage_report
from cairn.server.step_admission import EXECUTE_STEP_GOAL_BLOCKER_SQL, UNCLAIMED_EXECUTE_STEP_SQL

if TYPE_CHECKING:
    from cairn.server.project_review_pause_intake import NoProgressReferral

REVIEW_REPORT_MAX_BYTES = 32 * 1024
REVIEW_REPORT_SAMPLE_LIMIT = 16
_REVIEW_HOLD_LIMIT = 5  # V14's closed reason enum, unique per project.


def _hold_reports(
    conn: sqlite3.Connection, head: ReviewHead, observed_at: str | None, project_created_at: str,
) -> list[dict]:
    rows = conn.execute(
        "SELECT h.reason, h.review_revision, h.detected_at, h.project_epoch, h.event_seq, "
        "r.kind, r.actor_id, r.recorded_at, CAST(r.details_json AS BLOB), "
        "r.submission_key_sha256 IS NULL AND r.request_hash IS NULL "
        "FROM project_review_holds h LEFT JOIN project_review_records r USING (project_id, review_revision) "
        "WHERE h.project_id = ? ORDER BY h.review_revision LIMIT ?",
        (head.project_id, _REVIEW_HOLD_LIMIT + 1),
    ).fetchall()
    if len(rows) > _REVIEW_HOLD_LIMIT or bool(rows) != (head.state != "observed"):
        raise ReviewStateError("invalid review hold inventory")
    views = []
    for reason, revision, detected, epoch, seq, kind, actor, recorded_at, raw, system_record in rows:
        if (
            kind != "hold" or actor != _SYSTEM_ACTOR or detected != recorded_at or not system_record
            or not _is_canonical_utc_second(detected) or not head.coverage_started_utc <= detected <= head.last_evaluated_utc
            or not _is_counter(revision) or not 0 < revision <= head.review_revision
            or not _is_counter(epoch) or epoch > head.project_epoch
            or not _is_counter(seq) or not head.coverage_start_event_seq <= seq <= head.event_seq
        ):
            raise ReviewStateError("invalid review hold in report")
        details = _decode_record_details(raw)
        trigger, due_at = details.get("trigger"), details.get("due_at")
        basis = None
        if reason == "context_capacity_exhausted":
            basis = _capacity_basis_from_details(details)
        elif reason == "storage_high_water":
            basis = _storage_basis_from_details(details, project_created_at=project_created_at, detected_at=detected)
        elif reason == "reconciliation_required":
            basis = ReconciliationBasis(details.get("observed_count"), details.get("sample_complete"))
        elif reason == "no_verified_progress":
            if revision == 1 and raw in _DETAILS_BY_TRIGGER.values():
                # V14's fixture record did not retain a typed cut or due time.
                details = {"trigger": trigger, "policy": None}
            elif trigger == "claim_limit" and head.fresh_claims_since_coverage >= _FRESH_CLAIM_LIMIT:
                basis = ClaimBudgetTrip(due_at, detected, _FRESH_CLAIM_LIMIT)
            elif trigger == "elapsed_limit":
                root, anchor, anchor_kind = (details.get(key) for key in ("root_incarnation", "anchor_at", "anchor_kind"))
                if (
                    not _is_identity(root) or not _is_canonical_utc_second(anchor) or not _is_canonical_utc_second(due_at)
                    or datetime.fromisoformat(due_at) - datetime.fromisoformat(anchor) != _ELAPSED_LIMIT
                    or not (
                        (anchor_kind == "observation_age" and anchor == head.coverage_started_utc)
                        or (anchor_kind == "verified_progress" and anchor > head.coverage_started_utc)
                    )
                ):
                    raise ReviewStateError("invalid elapsed review hold basis")
                basis = ElapsedProgressTrip(due_at, detected, root, anchor, anchor_kind)
            else:
                raise ReviewStateError("invalid progress review hold basis")
        else:
            raise ReviewStateError("unsupported review hold in report")
        if basis is not None and canonical_json_bytes(_hold_details(
            head.coverage_started_utc, head.coverage_start_event_seq, basis,
        )) != raw:
            raise ReviewStateError("invalid typed review hold basis")
        timing = (
            asdict(trip_timing(basis, operator_visible_at=observed_at))
            if isinstance(basis, (ClaimBudgetTrip, ElapsedProgressTrip))
            else {"due_at": None, "detected_at": detected, "operator_visible_at": observed_at}
        )
        views.append({
            "reason": reason, "review_revision": revision, "project_epoch": epoch, "event_seq": seq,
            **timing, "basis": details,
        })
    return views


def _sample(items: list[dict], total: int) -> dict:
    return {"items": items, "total": total, "limit": REVIEW_REPORT_SAMPLE_LIMIT, "partial": total > len(items)}


def _root_reports(conn: sqlite3.Connection, head: ReviewHead, observed_at: str | None) -> dict:
    total, unresolved = conn.execute(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'active') FROM goals "
        "WHERE project_id = ? AND parent_goal_id IS NULL", (head.project_id,),
    ).fetchone()
    roots = conn.execute(
        "SELECT CASE WHEN length(CAST(id AS BLOB)) BETWEEN 1 AND 128 THEN id END, "
        "CASE WHEN status IN ('active','completed') THEN status END FROM goals "
        "WHERE project_id = ? AND parent_goal_id IS NULL ORDER BY id LIMIT ?", (head.project_id, REVIEW_REPORT_SAMPLE_LIMIT),
    ).fetchall()
    if any(not _is_identity(root) or status is None for root, status in roots):
        raise ReviewStateError("invalid root progress projection")
    latest = {}
    if roots:
        sampled = ", ".join("?" for _ in roots)
        rows = conn.execute(
            "WITH revoked AS (SELECT json_extract(details_json, '$.verified_revision') AS original "
            " FROM project_review_records WHERE project_id = ? AND kind = 'criterion_revoked' AND review_revision <= ?) "
            "SELECT r.review_revision, r.recorded_at, CAST(r.details_json AS BLOB), r.submission_key_sha256 IS NOT NULL "
            "FROM project_review_records r LEFT JOIN revoked ON revoked.original = r.review_revision "
            "WHERE r.project_id = ? AND r.kind = 'criterion_verified' AND r.review_revision <= ? "
            f"AND revoked.original IS NULL AND json_extract(r.details_json, '$.root_incarnation') IN ({sampled})",
            (head.project_id, head.review_revision, head.project_id, head.review_revision, *(root for root, _ in roots)),
        )
        latest = effective_criterion_progress(
            conn, project_id=head.project_id, through_event_seq=head.event_seq,
            criteria=(projected_criterion_verification(head, *row) for row in rows),
        )
    items = [
        {"root_incarnation": root, "status": status, **asdict(root_progress_from_time(head, latest.get(root), observed_at))}
        for root, status in roots
    ]
    return _sample(items, total) | {"unresolved_total": unresolved}


_STEP_BLOCKERS_SQL = f"""
    WITH retirements AS (
        SELECT json_extract(details_json, '$.step_id') AS step_id, review_revision
        FROM project_review_records WHERE project_id = :project AND kind = 'work_disposition'
          AND review_revision <= :revision AND json_extract(details_json, '$.disposition') = 'retired_no_retry'
    ), blocked AS (
        SELECT s.id, r.review_revision,
            CASE WHEN s.reconciliation_required = 1 THEN 'reconciliation_required'
                 WHEN r.review_revision IS NOT NULL THEN 'retired_no_retry'
                 WHEN {UNCLAIMED_EXECUTE_STEP_SQL} THEN {EXECUTE_STEP_GOAL_BLOCKER_SQL}
            END AS blocker
        FROM steps s LEFT JOIN retirements r ON r.step_id = s.id WHERE s.project_id = :project
    )
"""


def _step_blocker_reports(conn: sqlite3.Connection, head: ReviewHead) -> dict:
    params = {"project": head.project_id, "revision": head.review_revision, "limit": REVIEW_REPORT_SAMPLE_LIMIT}
    counts = dict.fromkeys(("reconciliation_required", "retired_no_retry", "retired_by_goal", "invalid_step_goal_reference"), 0)
    counts.update(dict(conn.execute(
        _STEP_BLOCKERS_SQL + " SELECT blocker, COUNT(*) FROM blocked WHERE blocker IS NOT NULL GROUP BY blocker", params,
    )))
    rows = conn.execute(_STEP_BLOCKERS_SQL + """
        SELECT CASE WHEN length(CAST(id AS BLOB)) BETWEEN 1 AND 128 THEN id END, blocker, review_revision
        FROM blocked WHERE blocker IS NOT NULL ORDER BY id LIMIT :limit
    """, params)
    items = []
    for step_id, blocker, review_revision in rows:
        if not _is_identity(step_id):
            raise ReviewStateError("invalid Step ID in review blockers")
        items.append({"step_id": step_id, "blocker": blocker, "retirement_review_revision": review_revision})
    return _sample(items, sum(counts.values())) | {
        "counts": counts,
        "dispatcher_reconciliation_sample_complete": (
            counts["reconciliation_required"] <= PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
        ),
    }


def _inconclusive_conclusion_reports(conn: sqlite3.Connection, head: ReviewHead) -> dict:
    params = {"project": head.project_id, "limit": REVIEW_REPORT_SAMPLE_LIMIT}
    (total,) = conn.execute("SELECT COUNT(*) " + INCONCLUSIVE_CONCLUSIONS_SQL, params).fetchone()
    rows = conn.execute("""
        SELECT CASE WHEN length(CAST(s.id AS BLOB)) BETWEEN 1 AND 128 THEN s.id END,
            CASE WHEN length(CAST(f.id AS BLOB)) BETWEEN 1 AND 128 THEN f.id END
    """ + INCONCLUSIVE_CONCLUSIONS_SQL + " ORDER BY s.id LIMIT :limit", params)
    items = []
    for step_id, fact_id in rows:
        if not _is_identity(step_id) or not _is_identity(fact_id):
            raise ReviewStateError("invalid Step or Fact ID in inconclusive conclusions")
        items.append({"step_id": step_id, "fact_id": fact_id})
    return _sample(items, total)


def render_review_report(
    conn: sqlite3.Connection, head: ReviewHead, *, project_status: str, project_created_at: str,
    lifecycle_blockers: list[str], now: str | None,
    no_progress_requests: Sequence[NoProgressReferral] = (),
) -> bytes:
    """Render bounded projections. Only offline callers can supply referrals."""
    observed_at = now if _is_review_clock(now, head) else None
    if project_status not in ("active", "stopped", "completed"):
        raise ReviewStateError("invalid project status")
    report = {
        "api_version": 1,
        **asdict(head),
        "project_status": project_status,
        "policy": _REVIEW_POLICY,
        "fresh_claim_limit": _FRESH_CLAIM_LIMIT,
        "elapsed_limit_seconds": int(_ELAPSED_LIMIT.total_seconds()),
        "observed_at": observed_at,
        "holds": _hold_reports(conn, head, observed_at, project_created_at),
        "storage": retained_storage_report(head.project_id, project_created_at),
        "audit": {
            "capture_method": "POST",
            "capture_path": AUDIT_CAPTURE_PATH.format(project_id=head.project_id),
            "page_path_template": AUDIT_PAGE_PATH.format(project_id=head.project_id, work_class="{work_class}"),
            "work_classes": AUDIT_WORK_CLASSES,
        },
        "root_progress": _root_reports(conn, head, observed_at),
        "step_blockers": _step_blocker_reports(conn, head),
        "inconclusive_conclusions": _inconclusive_conclusion_reports(conn, head),
        "lifecycle_blockers": lifecycle_blockers,
    }
    if no_progress_requests:
        if len(no_progress_requests) > REVIEW_REPORT_SAMPLE_LIMIT:
            raise ReviewStateError("too many no-progress referrals for the compact report")
        items = []
        for referral in no_progress_requests:
            request = referral.request
            if (
                request.project_id != head.project_id or request.project_created_at != project_created_at
                or request.applied_event_seq > head.event_seq
            ):
                raise ReviewStateError("no-progress referral belongs to another report snapshot")
            items.append({
                "kind": request.kind, "execution_id": request.execution_id, "applied_event_seq": request.applied_event_seq,
                "goal_id": request.goal_id, "root_goal_id": request.root_goal_id, "code": request.code,
                "blocker_ref": request.blocker_ref, "resume_on": request.resume_on, "request_sha256": referral.request_sha256,
            })
        report["no_progress_requests"] = items
    result = canonical_json_bytes(report)
    if len(result) > REVIEW_REPORT_MAX_BYTES:
        raise ReviewStateError("project review report exceeds its byte limit")
    return result
