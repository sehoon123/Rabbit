"""Local database-owner entry point for offline project review enrollment."""

from contextlib import closing
import os
from pathlib import Path
import sqlite3
import stat

from cairn.server import db
from cairn.server.project_review import ReviewLedger, ReviewStateError, enroll_project_review
from cairn.server.services import utcnow


def enroll_project_review_offline(
    *, db_path: Path, project_id: str, coverage_started_utc: str,
    coverage_start_event_seq: int, confirm_dispatch_quiescent: bool,
) -> ReviewLedger:
    """Commit only the attested cut; database checks cannot prove external quiescence."""
    if confirm_dispatch_quiescent is not True:
        raise ReviewStateError("dispatch quiescence must be explicitly attested")
    path = db_path.resolve(strict=True)
    db_stat = path.stat()
    if not stat.S_ISREG(db_stat.st_mode):
        raise ReviewStateError("enrollment requires an existing SQLite database file")
    if not hasattr(os, "geteuid") or os.geteuid() != db_stat.st_uid:
        raise ReviewStateError("enrollment requires the local POSIX database owner")

    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=0)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("BEGIN IMMEDIATE")
        db._verify_migration_prefix(db._migration_rows(conn), require_latest=True)
        if conn.execute(
            "SELECT 1 FROM project_review_membership WHERE project_id = ? "
            "UNION ALL SELECT 1 FROM project_review WHERE project_id = ? LIMIT 1",
            (project_id, project_id),
        ).fetchone() is not None:
            raise ReviewStateError("review membership or head already exists; enrollment will not change it")
        pending = conn.execute(
            "SELECT p.decide_worker IS NOT NULL OR EXISTS ("
            "SELECT 1 FROM executions WHERE project_id = p.id AND status IN ('claimed', 'running')"
            ") OR EXISTS ("
            "SELECT 1 FROM steps WHERE project_id = p.id AND to_fact_id IS NULL AND concluded_at IS NULL "
            "AND abandoned = 0 AND (worker IS NOT NULL OR active_execution_id IS NOT NULL)"
            ") FROM projects p WHERE id = ?",
            (project_id,),
        ).fetchone()
        if pending is None:
            raise ReviewStateError("project not found")
        if pending[0]:
            raise ReviewStateError("project has a recorded execution or lease that is not drained")
        try:
            enrolled_at = utcnow()
        except (OSError, OverflowError, ValueError) as exc:
            raise ReviewStateError("project review clock unavailable") from exc
        return enroll_project_review(
            conn, project_id=project_id, enrolled_at=enrolled_at,
            coverage_started_utc=coverage_started_utc, coverage_start_event_seq=coverage_start_event_seq,
        )
