from __future__ import annotations

import logging
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Generator

LOG = logging.getLogger(__name__)
DEFAULT_DB = Path.home() / ".local" / "share" / "cairn" / "cairn.db"
_ALLOWED_JOURNAL_MODES = frozenset({"WAL", "DELETE", "TRUNCATE", "PERSIST"})
_db_path: Path | None = None
_last_invalid_journal_mode: str | None = None


def _resolve_journal_mode() -> str:
    global _last_invalid_journal_mode
    raw = os.environ.get("CAIRN_DB_JOURNAL_MODE")
    if raw is None or not raw.strip():
        return "WAL"
    mode = raw.strip().upper()
    if mode in _ALLOWED_JOURNAL_MODES:
        return mode
    if raw != _last_invalid_journal_mode:
        _last_invalid_journal_mode = raw
        LOG.warning("ignoring unsupported CAIRN_DB_JOURNAL_MODE=%r; defaulting to WAL", raw)
    return "WAL"

FINDINGS_SCHEMA = """
CREATE TABLE IF NOT EXISTS findings (
    id TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    step_id TEXT,
    fact_id TEXT,
    kind TEXT NOT NULL DEFAULT 'security_vulnerability',
    severity TEXT NOT NULL DEFAULT 'info',
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    location TEXT,
    evidence_artifact_id TEXT,
    verification TEXT,
    verification_detail TEXT,
    review_status TEXT NOT NULL DEFAULT 'confirmed',
    created_at TEXT NOT NULL,
    PRIMARY KEY (id, project_id)
);
"""

REPORTING_SCHEMA = """
CREATE TABLE IF NOT EXISTS vulnerability_reports (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    finding_id TEXT NOT NULL,
    source TEXT NOT NULL,
    model TEXT,
    report_json TEXT NOT NULL,
    evidence_fingerprint TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (project_id, finding_id),
    FOREIGN KEY (finding_id, project_id) REFERENCES findings(id, project_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS finding_curations (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    finding_id TEXT NOT NULL,
    canonical_finding_id TEXT,
    evidence_status TEXT NOT NULL DEFAULT 'unverified'
        CHECK(evidence_status IN ('verified','partial','unverified','contradicted')),
    rationale TEXT,
    model TEXT,
    findings_fingerprint TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (project_id, finding_id),
    FOREIGN KEY (finding_id, project_id) REFERENCES findings(id, project_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS vulnerability_evidence (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    finding_id TEXT NOT NULL,
    filename TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    content BLOB NOT NULL,
    byte_length INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (finding_id, project_id) REFERENCES findings(id, project_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS report_templates (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    filename TEXT NOT NULL,
    content BLOB NOT NULL,
    byte_length INTEGER NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS export_records (
    id TEXT PRIMARY KEY,
    project_id TEXT,
    project_name TEXT,
    scope TEXT NOT NULL,
    format TEXT NOT NULL,
    severity TEXT,
    status TEXT,
    vulnerability_ids TEXT,
    vulnerability_count INTEGER NOT NULL DEFAULT 0,
    filename TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""

CAPABILITIES_SCHEMA = """
CREATE TABLE IF NOT EXISTS capabilities (
    id TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    type TEXT NOT NULL CHECK(type IN ('credential','token','session','host_access','key','exploit','other')),
    value_ref TEXT NOT NULL,
    scope TEXT,
    source_fact_id TEXT,
    acquired_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','revoked','expired')),
    PRIMARY KEY (id, project_id)
);
"""

SCHEMA = f"""
CREATE TABLE projects (
  id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
  mode TEXT,
  bootstrap_enabled INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL,
  project_epoch INTEGER NOT NULL DEFAULT 0, knowledge_revision INTEGER NOT NULL DEFAULT 0,
  planning_revision INTEGER NOT NULL DEFAULT 0, event_seq INTEGER NOT NULL DEFAULT 0,
  decide_worker TEXT, decide_trigger TEXT, decide_started_at TEXT, decide_last_heartbeat_at TEXT,
  decide_generation INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE goals (
  id TEXT NOT NULL, project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  description TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active', parent_goal_id TEXT,
  priority INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, completed_at TEXT,
  completion_description TEXT, completed_by TEXT, PRIMARY KEY(id, project_id)
);
CREATE TABLE goal_sources (
  project_id TEXT NOT NULL, goal_id TEXT NOT NULL, fact_id TEXT NOT NULL,
  PRIMARY KEY(project_id, goal_id, fact_id),
  FOREIGN KEY(goal_id, project_id) REFERENCES goals(id, project_id) ON DELETE CASCADE
);
CREATE TABLE steps (
  id TEXT NOT NULL, project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  goal_id TEXT, description TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 0,
  creator TEXT NOT NULL, worker TEXT, last_heartbeat_at TEXT, concluded_at TEXT,
  to_fact_id TEXT, abandoned INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
  outcome TEXT, failure_reason TEXT, failure_count INTEGER,
  PRIMARY KEY(id, project_id)
);
CREATE TABLE step_sources (
  project_id TEXT NOT NULL, step_id TEXT NOT NULL, fact_id TEXT NOT NULL,
  PRIMARY KEY(project_id, step_id, fact_id),
  FOREIGN KEY(step_id, project_id) REFERENCES steps(id, project_id) ON DELETE CASCADE
);
CREATE TABLE facts (
  id TEXT NOT NULL, project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  description TEXT NOT NULL, producer_step_id TEXT, producer_execution_id TEXT,
  kind TEXT NOT NULL DEFAULT 'observation', test_result TEXT, test_key TEXT,
  test_question TEXT, test_method TEXT, test_condition_fact_ids TEXT,
  interim INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
  PRIMARY KEY(id, project_id)
);
CREATE TABLE fact_sources (
  project_id TEXT NOT NULL, fact_id TEXT NOT NULL, source_fact_id TEXT NOT NULL,
  PRIMARY KEY(project_id, fact_id, source_fact_id),
  FOREIGN KEY(fact_id, project_id) REFERENCES facts(id, project_id) ON DELETE CASCADE
);
{FINDINGS_SCHEMA}
{CAPABILITIES_SCHEMA}
{REPORTING_SCHEMA}
CREATE TABLE hints (
  id TEXT NOT NULL, project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  content TEXT NOT NULL, creator TEXT NOT NULL, created_at TEXT NOT NULL,
  PRIMARY KEY(id, project_id)
);
CREATE TABLE executions (
  id TEXT PRIMARY KEY, project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  step_id TEXT, kind TEXT NOT NULL, status TEXT NOT NULL, worker TEXT NOT NULL,
  generation INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL, started_at TEXT,
  finished_at TEXT, lease_expires_at TEXT, input_snapshot BLOB, snapshot_sha256 TEXT
);
CREATE UNIQUE INDEX one_active_step_execution ON executions(project_id, step_id)
  WHERE step_id IS NOT NULL AND status IN ('claimed','running');
CREATE UNIQUE INDEX one_active_decide_execution ON executions(project_id)
  WHERE kind = 'decide' AND status IN ('claimed','running');
CREATE TABLE artifacts (
  id TEXT PRIMARY KEY, project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  execution_id TEXT, kind TEXT NOT NULL, media_type TEXT NOT NULL, byte_length INTEGER NOT NULL,
  sha256 TEXT NOT NULL, content BLOB NOT NULL, redaction TEXT NOT NULL, provenance_json TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE fact_artifacts (
  project_id TEXT NOT NULL, fact_id TEXT NOT NULL, artifact_id TEXT NOT NULL,
  PRIMARY KEY(project_id, fact_id, artifact_id),
  FOREIGN KEY(fact_id, project_id) REFERENCES facts(id, project_id) ON DELETE CASCADE,
  FOREIGN KEY(artifact_id) REFERENCES artifacts(id) ON DELETE CASCADE
);
CREATE TABLE counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
INSERT INTO counters VALUES ('project', 0);
CREATE TABLE scoped_counters (
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  kind TEXT NOT NULL, value INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(project_id, kind)
);
"""


INDEXES_SCHEMA = """
CREATE INDEX IF NOT EXISTS idx_goals_project_status ON goals(project_id, status);
CREATE INDEX IF NOT EXISTS idx_steps_project_open ON steps(project_id, concluded_at, abandoned);
CREATE INDEX IF NOT EXISTS idx_facts_project ON facts(project_id);
CREATE INDEX IF NOT EXISTS idx_findings_project ON findings(project_id);
CREATE INDEX IF NOT EXISTS idx_capabilities_project_status ON capabilities(project_id, status);
CREATE INDEX IF NOT EXISTS idx_hints_project ON hints(project_id);
CREATE INDEX IF NOT EXISTS idx_executions_project_kind_status ON executions(project_id, kind, status);
CREATE INDEX IF NOT EXISTS idx_artifacts_project ON artifacts(project_id);
CREATE INDEX IF NOT EXISTS idx_vuln_evidence_finding ON vulnerability_evidence(project_id, finding_id);
CREATE INDEX IF NOT EXISTS idx_finding_curations_canonical ON finding_curations(project_id, canonical_finding_id);
CREATE INDEX IF NOT EXISTS idx_export_records_created ON export_records(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_report_templates_active ON report_templates(is_active, created_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_step_execution ON executions(project_id, step_id)
  WHERE step_id IS NOT NULL AND status IN ('claimed','running');
CREATE UNIQUE INDEX IF NOT EXISTS one_active_decide_execution ON executions(project_id)
  WHERE kind = 'decide' AND status IN ('claimed','running');
"""


def configure(path: Path) -> None:
    global _db_path
    if _db_path is not None:
        return
    migrate(path)


def migrate(path: Path) -> None:
    """Create the intentionally small, breaking schema.

    This release does not migrate governance-era databases. A non-empty database
    must already have the current core tables.
    """
    global _db_path
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    journal_mode = _resolve_journal_mode()
    with closing(sqlite3.connect(target, timeout=30)) as conn:
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute(f"PRAGMA journal_mode={journal_mode}")
        conn.execute("PRAGMA synchronous=NORMAL")
        with conn:
            existing = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='projects'"
            ).fetchone()
            if existing is None:
                conn.executescript(SCHEMA)
            else:
                project_columns = {
                    row[1] for row in conn.execute("PRAGMA table_info(projects)").fetchall()
                }
                if "mode" not in project_columns:
                    conn.execute("ALTER TABLE projects ADD COLUMN mode TEXT")
                fact_columns = {
                    row[1] for row in conn.execute("PRAGMA table_info(facts)").fetchall()
                }
                if "interim" not in fact_columns:
                    conn.execute("ALTER TABLE facts ADD COLUMN interim INTEGER NOT NULL DEFAULT 0")
                conn.executescript(FINDINGS_SCHEMA)
                finding_columns = {
                    row[1] for row in conn.execute("PRAGMA table_info(findings)").fetchall()
                }
                if "verification" not in finding_columns:
                    conn.execute("ALTER TABLE findings ADD COLUMN verification TEXT")
                if "verification_detail" not in finding_columns:
                    conn.execute("ALTER TABLE findings ADD COLUMN verification_detail TEXT")
                if "review_status" not in finding_columns:
                    conn.execute(
                        "ALTER TABLE findings ADD COLUMN review_status TEXT NOT NULL DEFAULT 'confirmed'"
                    )
                conn.executescript(CAPABILITIES_SCHEMA)
                conn.executescript(REPORTING_SCHEMA)
                # Ensure existing databases can safely build the partial unique index
                # on active decide executions if an older server left duplicates behind.
                conn.execute(
                    "UPDATE executions SET status='expired', finished_at=COALESCE(finished_at, created_at) "
                    "WHERE kind='decide' AND status IN ('claimed','running') "
                    "AND id NOT IN ("
                    "  SELECT id FROM executions e2 "
                    "  WHERE e2.project_id = executions.project_id "
                    "    AND e2.kind = 'decide' "
                    "    AND e2.status IN ('claimed','running') "
                    "  ORDER BY e2.generation DESC, e2.created_at DESC, e2.id DESC "
                    "  LIMIT 1"
                    ")"
                )
            conn.executescript(INDEXES_SCHEMA)
    _db_path = target


@contextmanager
def get_conn() -> Generator[sqlite3.Connection, None, None]:
    if _db_path is None:
        raise RuntimeError("database is not configured")
    journal_mode = _resolve_journal_mode()
    conn = sqlite3.connect(_db_path, timeout=30)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        if journal_mode != "WAL":
            # Non-WAL modes (TRUNCATE/PERSIST/DELETE) are connection-local in SQLite.
            conn.execute(f"PRAGMA journal_mode={journal_mode}")
        conn.execute("PRAGMA synchronous=NORMAL")
        yield conn
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()
