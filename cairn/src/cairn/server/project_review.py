from __future__ import annotations

import sqlite3
from datetime import datetime
from typing import Literal


class ReviewStateError(RuntimeError):
    """The write cannot establish or validate the first hold."""


_MAX_COUNTER = 2**53 - 1
_SYSTEM_ACTOR = "system:project-review"
_DETAILS_BY_TRIGGER = {
    "claim_limit": b'{"trigger":"claim_limit"}',
    "elapsed_limit": b'{"trigger":"elapsed_limit"}',
}


def _is_counter(value: object) -> bool:
    return type(value) is int and 0 <= value <= _MAX_COUNTER


def _is_canonical_utc_second(value: object) -> bool:
    if type(value) is not str or len(value) != 20:
        return False
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return False
    return parsed.isoformat(timespec="seconds") + "Z" == value


def _is_stored_utc_second(value: object) -> bool:
    return type(value) is bytes and value.isascii() and _is_canonical_utc_second(value.decode("ascii"))


def _read_head(conn: sqlite3.Connection, project_id: str) -> tuple | None:
    row = conn.execute(
        "SELECT project_id, review_revision, CASE WHEN state IN ('observed', 'held') THEN state END, "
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
    """Persist a first crossing already evaluated in the caller's BEGIN IMMEDIATE.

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
