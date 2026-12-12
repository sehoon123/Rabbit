from __future__ import annotations

import sqlite3

from fastapi import HTTPException


ACTIVE_STATUSES = {"claimed", "running"}
TERMINAL_STATUSES = {"succeeded", "failed", "cancelled", "expired"}


def get_execution(
    conn: sqlite3.Connection, project_id: str, step_id: str, execution_id: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM executions WHERE id=? AND project_id=? AND step_id=?",
        (execution_id, project_id, step_id),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Execution is not active")
    return row


def transition(
    conn: sqlite3.Connection, execution_id: str, status: str, *, finished_at: str | None = None,
) -> sqlite3.Row:
    if status not in ACTIVE_STATUSES | TERMINAL_STATUSES:
        raise ValueError("invalid execution status")
    updated = conn.execute(
        "UPDATE executions SET status=?,finished_at=COALESCE(?,finished_at) "
        "WHERE id=? AND status IN ('claimed','running')",
        (status, finished_at, execution_id),
    )
    if updated.rowcount != 1:
        exists = conn.execute("SELECT 1 FROM executions WHERE id=?", (execution_id,)).fetchone()
        if exists is None:
            raise HTTPException(404, "Execution not found")
        raise HTTPException(409, "Execution is not active")
    return conn.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
