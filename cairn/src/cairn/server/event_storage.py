from __future__ import annotations

import sqlite3


EVENT_STORAGE_ALIAS_PROBE_QUERY = (
    "SELECT 1 FROM events WHERE project_id = ? AND execution_id = ? "
    "AND execution_id IS NOT NULL AND type = ? ORDER BY event_seq LIMIT 1"
)
MODEL_CHILD_EVENT_SEQS_QUERY = (
    "SELECT typeof(event_seq) AS event_seq_type, "
    "CASE WHEN length(CAST(event_seq AS BLOB)) <= 16 "
    "THEN CAST(event_seq AS BLOB) ELSE 0 END AS event_seq_bytes "
    "FROM events WHERE project_id=? AND execution_id=? AND execution_id IS NOT NULL "
    "AND type='evidence.relation.model_conflict_candidate' ORDER BY event_seq LIMIT 9"
)


def has_event_storage_alias(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    event_types: tuple[str, ...],
) -> bool:
    """Probe the bounded TEXT/BLOB aliases of one event execution identity."""
    identities = (
        (project_id, execution_id, False, False),
        (project_id.encode("utf-8"), execution_id, True, False),
        (project_id, execution_id.encode("utf-8"), False, True),
        (project_id.encode("utf-8"), execution_id.encode("utf-8"), True, True),
    )
    for (
        stored_project_id,
        stored_execution_id,
        project_is_blob,
        execution_is_blob,
    ) in identities:
        for event_type in event_types:
            for stored_type, type_is_blob in (
                (event_type, False),
                (event_type.encode("utf-8"), True),
            ):
                if not (project_is_blob or execution_is_blob or type_is_blob):
                    continue
                if conn.execute(
                    EVENT_STORAGE_ALIAS_PROBE_QUERY,
                    (stored_project_id, stored_execution_id, stored_type),
                ).fetchone() is not None:
                    return True
    return False


def model_child_event_seqs_for_execution(
    conn: sqlite3.Connection, *, project_id: str, execution_id: str
) -> tuple[int, ...]:
    """Load the complete bounded canonical child sequence for one execution."""
    if has_event_storage_alias(
        conn,
        project_id=project_id,
        execution_id=execution_id,
        event_types=("evidence.relation.model_conflict_candidate",),
    ):
        raise ValueError("model conflict child identity storage alias")
    rows = conn.execute(
        MODEL_CHILD_EVENT_SEQS_QUERY,
        (project_id, execution_id),
    ).fetchall()
    if len(rows) > 8:
        raise ValueError("model conflict execution has too many children")
    sequences: list[int] = []
    for row in rows:
        if row["event_seq_type"] != "integer" or type(row["event_seq_bytes"]) is not bytes:
            raise ValueError("model conflict child sequence storage is invalid")
        text = row["event_seq_bytes"].decode("ascii")
        event_seq = int(text)
        if text != str(event_seq) or not 1 <= event_seq <= 2**53 - 1:
            raise ValueError("model conflict child sequence is invalid")
        sequences.append(event_seq)
    if sequences != sorted(set(sequences)):
        raise ValueError("model conflict child sequences are not unique and ordered")
    return tuple(sequences)
