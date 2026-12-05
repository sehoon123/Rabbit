from __future__ import annotations

import hashlib
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Generator

DEFAULT_DB = Path.home() / ".local" / "share" / "cairn" / "cairn.db"

_db_path: Path | None = None

SETTINGS_DEFAULTS: dict[str, int] = {
    "step_timeout": 15,
    "decide_timeout": 15,
    "worker_unhealthy_retry_after_seconds": 5,
    "worker_rejected_retry_after_seconds": 5,
    "max_failed_login_attempts": 5,
    "rate_limit_window_minutes": 15,
    "session_duration_hours": 24,
    "log_retention_days": 30,
    "export_retention_days": 30,
    "notification_retention_days": 14,
    "project_idle_alert_hours": 12,
}

SETTINGS_ADDITIONAL_COLUMNS: dict[str, str] = {
    "step_timeout": "INTEGER NOT NULL DEFAULT 15",
    "decide_timeout": "INTEGER NOT NULL DEFAULT 15",
    "worker_unhealthy_retry_after_seconds": "INTEGER NOT NULL DEFAULT 5",
    "worker_rejected_retry_after_seconds": "INTEGER NOT NULL DEFAULT 5",
    "max_failed_login_attempts": "INTEGER NOT NULL DEFAULT 5",
    "rate_limit_window_minutes": "INTEGER NOT NULL DEFAULT 15",
    "session_duration_hours": "INTEGER NOT NULL DEFAULT 24",
    "log_retention_days": "INTEGER NOT NULL DEFAULT 30",
    "export_retention_days": "INTEGER NOT NULL DEFAULT 30",
    "notification_retention_days": "INTEGER NOT NULL DEFAULT 14",
    "project_idle_alert_hours": "INTEGER NOT NULL DEFAULT 12",
}

SCHEMA = """\
CREATE TABLE IF NOT EXISTS settings (
    intent_timeout INTEGER NOT NULL DEFAULT 15,
    reason_timeout INTEGER NOT NULL DEFAULT 15
);

INSERT OR IGNORE INTO settings (rowid, intent_timeout, reason_timeout) VALUES (1, 15, 15);

CREATE TABLE IF NOT EXISTS projects (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    bootstrap_enabled INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    decide_worker TEXT,
    decide_trigger TEXT,
    decide_started_at TEXT,
    decide_last_heartbeat_at TEXT
);

CREATE TABLE IF NOT EXISTS facts (
    id TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    description TEXT NOT NULL,
    PRIMARY KEY (id, project_id)
);

CREATE TABLE IF NOT EXISTS goals (
    id TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    description TEXT NOT NULL,
    parent_goal_id TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    priority INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    completed_at TEXT,
    completion_description TEXT,
    completed_by TEXT,
    PRIMARY KEY (id, project_id)
);

CREATE TABLE IF NOT EXISTS goal_sources (
    goal_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    fact_id TEXT NOT NULL,
    PRIMARY KEY (goal_id, project_id, fact_id),
    FOREIGN KEY (goal_id, project_id) REFERENCES goals(id, project_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS steps (
    id TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    to_fact_id TEXT,
    description TEXT NOT NULL,
    goal_id TEXT,
    priority INTEGER NOT NULL DEFAULT 0,
    creator TEXT NOT NULL,
    worker TEXT,
    last_heartbeat_at TEXT,
    created_at TEXT NOT NULL,
    concluded_at TEXT,
    abandoned INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (id, project_id)
);

CREATE TABLE IF NOT EXISTS step_sources (
    step_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    fact_id TEXT NOT NULL,
    PRIMARY KEY (step_id, project_id, fact_id),
    FOREIGN KEY (step_id, project_id) REFERENCES steps(id, project_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS findings (
    id TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    severity TEXT NOT NULL DEFAULT 'info',
    kind TEXT NOT NULL DEFAULT 'finding',
    data_json TEXT NOT NULL DEFAULT '{}',
    fact_id TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (id, project_id)
);

CREATE TABLE IF NOT EXISTS hints (
    id TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    content TEXT NOT NULL,
    creator TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (id, project_id)
);

CREATE TABLE IF NOT EXISTS counters (
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL DEFAULT 0
);

INSERT OR IGNORE INTO counters (name, value) VALUES ('project', 0);

CREATE TABLE IF NOT EXISTS scoped_counters (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    value INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (project_id, kind)
);
"""

R1_SCHEMA_VERSION = 1
R1_SOURCE_COMMIT = "bbb66eb8197fb667089509463a3a523abc9b15aa"
R1_MIGRATION_STATEMENTS = (
    """CREATE TABLE schema_migrations (
        version INTEGER PRIMARY KEY,
        applied_at TEXT NOT NULL,
        source_commit TEXT NOT NULL,
        migration_checksum TEXT NOT NULL
    )""",
    "ALTER TABLE projects ADD COLUMN protocol_mode TEXT NOT NULL DEFAULT 'strict_v1' CHECK(protocol_mode IN ('legacy', 'strict_v1'))",
    "ALTER TABLE projects ADD COLUMN project_epoch INTEGER NOT NULL DEFAULT 0 CHECK(project_epoch >= 0)",
    "ALTER TABLE projects ADD COLUMN decide_generation INTEGER NOT NULL DEFAULT 0 CHECK(decide_generation >= 0)",
    "ALTER TABLE projects ADD COLUMN knowledge_revision INTEGER NOT NULL DEFAULT 0 CHECK(knowledge_revision >= 0)",
    "ALTER TABLE projects ADD COLUMN planning_revision INTEGER NOT NULL DEFAULT 0 CHECK(planning_revision >= 0)",
    "ALTER TABLE projects ADD COLUMN acknowledged_knowledge_revision INTEGER NOT NULL DEFAULT 0 CHECK(acknowledged_knowledge_revision >= 0)",
    "ALTER TABLE projects ADD COLUMN event_seq INTEGER NOT NULL DEFAULT 0 CHECK(event_seq >= 0)",
    "ALTER TABLE projects ADD COLUMN acknowledged_decision_event_seq INTEGER NOT NULL DEFAULT 0 CHECK(acknowledged_decision_event_seq >= 0)",
    "ALTER TABLE steps ADD COLUMN generation INTEGER NOT NULL DEFAULT 0 CHECK(generation >= 0)",
    "ALTER TABLE steps ADD COLUMN active_execution_id TEXT",
    "ALTER TABLE steps ADD COLUMN reconciliation_required INTEGER NOT NULL DEFAULT 0 CHECK(reconciliation_required IN (0, 1))",
    "ALTER TABLE facts ADD COLUMN producer_step_id TEXT",
    "ALTER TABLE facts ADD COLUMN producer_execution_id TEXT",
    "ALTER TABLE facts ADD COLUMN kind TEXT CHECK(kind IS NULL OR kind IN ('observation', 'inference', 'negative_result', 'execution_error'))",
    "ALTER TABLE facts ADD COLUMN created_at TEXT",
    "ALTER TABLE findings ADD COLUMN verification_status TEXT NOT NULL DEFAULT 'candidate' CHECK(verification_status IN ('candidate', 'verified', 'rejected', 'needs_recheck'))",
    "ALTER TABLE findings ADD COLUMN verification_basis TEXT",
    "ALTER TABLE findings ADD COLUMN latest_verification_event_seq INTEGER CHECK(latest_verification_event_seq IS NULL OR latest_verification_event_seq > 0)",
    """CREATE TABLE executions (
        execution_id TEXT PRIMARY KEY,
        project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
        kind TEXT NOT NULL CHECK(kind IN ('decide', 'execute')),
        step_id TEXT,
        worker TEXT NOT NULL,
        owner_actor TEXT NOT NULL,
        project_epoch INTEGER NOT NULL CHECK(project_epoch >= 0),
        generation INTEGER NOT NULL CHECK(generation >= 0),
        status TEXT NOT NULL CHECK(status IN ('claimed', 'running', 'succeeded', 'failed', 'rejected', 'cancelled', 'expired', 'uncertain')),
        input_knowledge_revision INTEGER CHECK(input_knowledge_revision IS NULL OR input_knowledge_revision >= 0),
        input_planning_revision INTEGER CHECK(input_planning_revision IS NULL OR input_planning_revision >= 0),
        input_event_seq INTEGER CHECK(input_event_seq IS NULL OR input_event_seq >= 0),
        input_snapshot_json TEXT,
        input_snapshot_sha256 TEXT CHECK(input_snapshot_sha256 IS NULL OR length(input_snapshot_sha256) = 64),
        lease_expires_at TEXT,
        started_at TEXT,
        finished_at TEXT,
        cleanup_confirmed INTEGER NOT NULL DEFAULT 0 CHECK(cleanup_confirmed IN (0, 1)),
        revoked_at TEXT,
        reason TEXT,
        outcome TEXT CHECK(outcome IS NULL OR outcome IN ('planned', 'incomplete')),
        UNIQUE(execution_id, project_id),
        FOREIGN KEY(step_id, project_id) REFERENCES steps(id, project_id),
        CHECK((kind = 'decide' AND step_id IS NULL) OR (kind = 'execute' AND step_id IS NOT NULL))
    )""",
    "CREATE UNIQUE INDEX executions_one_active_decide ON executions(project_id) WHERE kind = 'decide' AND status IN ('claimed', 'running')",
    "CREATE UNIQUE INDEX executions_one_active_execute ON executions(project_id, step_id) WHERE kind = 'execute' AND status IN ('claimed', 'running')",
    """CREATE TABLE events (
        project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
        event_seq INTEGER NOT NULL CHECK(event_seq > 0),
        type TEXT NOT NULL,
        execution_id TEXT,
        actor_id TEXT NOT NULL,
        created_at TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        PRIMARY KEY(project_id, event_seq),
        FOREIGN KEY(execution_id, project_id) REFERENCES executions(execution_id, project_id)
    )""",
    """CREATE TABLE receipts (
        scope_key TEXT NOT NULL,
        project_id TEXT REFERENCES projects(id) ON DELETE CASCADE,
        actor_id TEXT NOT NULL,
        submission_key TEXT NOT NULL,
        request_hash TEXT NOT NULL CHECK(length(request_hash) = 64),
        method TEXT NOT NULL,
        path TEXT NOT NULL,
        execution_id TEXT,
        status_code INTEGER NOT NULL CHECK(status_code BETWEEN 100 AND 599),
        response_body_json TEXT NOT NULL,
        response_meta_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE(scope_key, actor_id, submission_key),
        FOREIGN KEY(execution_id, project_id) REFERENCES executions(execution_id, project_id),
        CHECK(execution_id IS NULL OR project_id IS NOT NULL)
    )""",
    """CREATE TABLE artifacts (
        artifact_id TEXT PRIMARY KEY,
        project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
        execution_id TEXT,
        kind TEXT NOT NULL CHECK(kind IN ('tool_output', 'http_request', 'http_response', 'screenshot', 'diagnostic')),
        media_type TEXT NOT NULL,
        byte_length INTEGER NOT NULL CHECK(byte_length BETWEEN 0 AND 8388608),
        sha256 TEXT NOT NULL CHECK(length(sha256) = 64),
        content BLOB NOT NULL CHECK(length(content) = byte_length),
        redaction TEXT NOT NULL CHECK(redaction IN ('none', 'credentials_removed')),
        provenance_json TEXT,
        created_at TEXT NOT NULL,
        UNIQUE(artifact_id, project_id),
        FOREIGN KEY(execution_id, project_id) REFERENCES executions(execution_id, project_id)
    )""",
    """CREATE TABLE fact_artifacts (
        project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
        fact_id TEXT NOT NULL,
        artifact_id TEXT NOT NULL,
        PRIMARY KEY(project_id, fact_id, artifact_id),
        FOREIGN KEY(fact_id, project_id) REFERENCES facts(id, project_id) ON DELETE CASCADE,
        FOREIGN KEY(artifact_id, project_id) REFERENCES artifacts(artifact_id, project_id) ON DELETE CASCADE
    )""",
    """INSERT INTO events
           (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json)
       SELECT id, event_seq + 1, 'project.migration_stopped', NULL, 'system:migration',
              strftime('%Y-%m-%dT%H:%M:%SZ', 'now'),
              '{"reason":"r1_legacy_migration","previous_status":"active"}'
       FROM projects
       WHERE status = 'active'""",
    """UPDATE projects
       SET protocol_mode = 'legacy',
           status = 'stopped',
           event_seq = event_seq + 1,
           decide_worker = NULL,
           decide_trigger = NULL,
           decide_started_at = NULL,
           decide_last_heartbeat_at = NULL
       WHERE status = 'active'""",
    """UPDATE projects
       SET protocol_mode = 'legacy',
           decide_worker = NULL,
           decide_trigger = NULL,
           decide_started_at = NULL,
           decide_last_heartbeat_at = NULL
       WHERE status != 'active'""",
    "UPDATE steps SET worker = NULL, last_heartbeat_at = NULL WHERE concluded_at IS NULL",
    "UPDATE findings SET verification_status = 'candidate', verification_basis = 'legacy_import', latest_verification_event_seq = NULL",
)
R1_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in R1_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V2_SCHEMA_VERSION = 2
# source_commit is the historical column name; v2 stores this deterministic migration source ID.
V2_SOURCE_ID = "rabbit:s2:fact-sources:v2"
V2_MIGRATION_STATEMENTS = (
    """CREATE TABLE fact_sources (
        project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
        fact_id TEXT NOT NULL,
        source_fact_id TEXT NOT NULL,
        PRIMARY KEY(project_id, fact_id, source_fact_id),
        FOREIGN KEY(fact_id, project_id) REFERENCES facts(id, project_id) ON DELETE CASCADE,
        FOREIGN KEY(source_fact_id, project_id) REFERENCES facts(id, project_id) ON DELETE CASCADE,
        CHECK(fact_id <> source_fact_id)
    )""",
    "CREATE INDEX fact_sources_by_source ON fact_sources(project_id, source_fact_id)",
)
V2_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V2_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V3_SCHEMA_VERSION = 3
V3_SOURCE_ID = "rabbit:evidence-conditions:v3"
V3_MIGRATION_STATEMENTS = (
    """CREATE TABLE evidence_condition_versions (
        project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE
            CHECK(typeof(project_id) = 'text' AND length(CAST(project_id AS BLOB)) BETWEEN 1 AND 256),
        scope_id TEXT NOT NULL
            CHECK(typeof(scope_id) = 'text' AND length(scope_id) = 36
                  AND length(CAST(scope_id AS BLOB)) = 36
                  AND substr(scope_id, 1, 4) = 'ecs_'
                  AND substr(scope_id, 5) NOT GLOB '*[^0-9a-f]*'),
        generation INTEGER NOT NULL
            CHECK(typeof(generation) = 'integer' AND generation BETWEEN 1 AND 9007199254740991),
        scope_label TEXT NOT NULL
            CHECK(typeof(scope_label) = 'text'
                  AND length(CAST(scope_label AS BLOB)) BETWEEN 1 AND 256),
        event_seq INTEGER NOT NULL
            CHECK(typeof(event_seq) = 'integer' AND event_seq BETWEEN 1 AND 9007199254740991),
        PRIMARY KEY(project_id, scope_id, generation),
        UNIQUE(project_id, event_seq),
        FOREIGN KEY(project_id, event_seq) REFERENCES events(project_id, event_seq)
    ) WITHOUT ROWID""",
    """CREATE TABLE fact_condition_assertions (
        project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE
            CHECK(typeof(project_id) = 'text' AND length(CAST(project_id AS BLOB)) BETWEEN 1 AND 256),
        fact_id TEXT NOT NULL
            CHECK(typeof(fact_id) = 'text' AND length(CAST(fact_id AS BLOB)) BETWEEN 1 AND 256),
        event_seq INTEGER NOT NULL
            CHECK(typeof(event_seq) = 'integer' AND event_seq BETWEEN 1 AND 9007199254740991),
        scope_id TEXT,
        generation INTEGER,
        PRIMARY KEY(project_id, fact_id, event_seq),
        UNIQUE(project_id, event_seq),
        FOREIGN KEY(fact_id, project_id) REFERENCES facts(id, project_id) ON DELETE CASCADE,
        FOREIGN KEY(project_id, event_seq) REFERENCES events(project_id, event_seq),
        FOREIGN KEY(project_id, scope_id, generation)
            REFERENCES evidence_condition_versions(project_id, scope_id, generation),
        CHECK((scope_id IS NULL AND generation IS NULL) OR
              (typeof(scope_id) = 'text' AND length(scope_id) = 36
               AND length(CAST(scope_id AS BLOB)) = 36
               AND substr(scope_id, 1, 4) = 'ecs_'
               AND substr(scope_id, 5) NOT GLOB '*[^0-9a-f]*'
               AND typeof(generation) = 'integer'
               AND generation BETWEEN 1 AND 9007199254740991))
    ) WITHOUT ROWID""",
    "CREATE INDEX fact_condition_assertions_latest ON fact_condition_assertions(project_id, fact_id, event_seq DESC)",
    "CREATE INDEX evidence_condition_versions_head ON evidence_condition_versions(project_id, scope_id, generation DESC)",
    """CREATE TRIGGER evidence_condition_versions_insert_guard
        BEFORE INSERT ON evidence_condition_versions
        BEGIN
            SELECT CASE WHEN EXISTS (
                SELECT 1 FROM evidence_condition_versions
                WHERE project_id = NEW.project_id
                  AND ((scope_id = NEW.scope_id AND generation = NEW.generation)
                       OR event_seq = NEW.event_seq)
            ) THEN RAISE(ABORT, 'evidence condition versions are immutable') END;
            SELECT CASE WHEN NEW.generation = 1 AND (
                COALESCE((SELECT type FROM events
                          WHERE project_id = NEW.project_id AND event_seq = NEW.event_seq), '')
                    <> 'evidence.condition.bound'
                OR EXISTS (SELECT 1 FROM evidence_condition_versions
                           WHERE project_id = NEW.project_id AND scope_id = NEW.scope_id)
            ) THEN RAISE(ABORT, 'invalid first evidence condition version') END;
            SELECT CASE WHEN NEW.generation > 1 AND (
                COALESCE((SELECT type FROM events
                          WHERE project_id = NEW.project_id AND event_seq = NEW.event_seq), '')
                    <> 'evidence.condition.advanced'
                OR NOT EXISTS (
                    SELECT 1 FROM evidence_condition_versions
                    WHERE project_id = NEW.project_id
                      AND scope_id = NEW.scope_id
                      AND generation = NEW.generation - 1
                      AND scope_label = NEW.scope_label
                      AND event_seq < NEW.event_seq
                )
            ) THEN RAISE(ABORT, 'invalid evidence condition predecessor') END;
        END""",
    """CREATE TRIGGER fact_condition_assertions_insert_guard
        BEFORE INSERT ON fact_condition_assertions
        BEGIN
            SELECT CASE WHEN EXISTS (
                SELECT 1 FROM fact_condition_assertions
                WHERE project_id = NEW.project_id
                  AND ((fact_id = NEW.fact_id AND event_seq = NEW.event_seq)
                       OR event_seq = NEW.event_seq)
            ) THEN RAISE(ABORT, 'fact condition assertions are immutable') END;
            SELECT CASE WHEN
                (COALESCE((SELECT type FROM events
                           WHERE project_id = NEW.project_id AND event_seq = NEW.event_seq), '')
                    = 'evidence.condition.bound'
                 AND ((NEW.scope_id IS NULL OR NEW.generation IS NULL)
                      OR NOT EXISTS (
                          SELECT 1 FROM evidence_condition_versions
                          WHERE project_id = NEW.project_id
                            AND scope_id = NEW.scope_id
                            AND generation = NEW.generation
                            AND event_seq <= NEW.event_seq
                      )))
                OR
                (COALESCE((SELECT type FROM events
                           WHERE project_id = NEW.project_id AND event_seq = NEW.event_seq), '')
                    = 'evidence.condition.retracted'
                 AND (NEW.scope_id IS NOT NULL OR NEW.generation IS NOT NULL))
                OR
                COALESCE((SELECT type FROM events
                          WHERE project_id = NEW.project_id AND event_seq = NEW.event_seq), '')
                    NOT IN ('evidence.condition.bound', 'evidence.condition.retracted')
            THEN RAISE(ABORT, 'invalid fact condition assertion event') END;
        END""",
    """CREATE TRIGGER evidence_condition_versions_immutable
        BEFORE UPDATE ON evidence_condition_versions
        BEGIN SELECT RAISE(ABORT, 'evidence condition versions are immutable'); END""",
    """CREATE TRIGGER fact_condition_assertions_immutable
        BEFORE UPDATE ON fact_condition_assertions
        BEGIN SELECT RAISE(ABORT, 'fact condition assertions are immutable'); END""",
    """CREATE TRIGGER evidence_condition_versions_delete_guard
        BEFORE DELETE ON evidence_condition_versions
        WHEN EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'evidence condition versions are append-only'); END""",
    """CREATE TRIGGER fact_condition_assertions_delete_guard
        BEFORE DELETE ON fact_condition_assertions
        WHEN EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'fact condition assertions are append-only'); END""",
    """CREATE TRIGGER evidence_events_insert_guard
        BEFORE INSERT ON events
        WHEN EXISTS (
                 SELECT 1 FROM events
                 WHERE project_id = NEW.project_id AND event_seq = NEW.event_seq
                   AND (type IN ('evidence.condition.bound',
                                 'evidence.condition.advanced',
                                 'evidence.condition.retracted')
                        OR NEW.type IN ('evidence.condition.bound',
                                        'evidence.condition.advanced',
                                        'evidence.condition.retracted'))
             )
             OR (NEW.rowid != -1 AND EXISTS (
                 SELECT 1 FROM events
                 WHERE rowid = NEW.rowid
                   AND (type IN ('evidence.condition.bound',
                                 'evidence.condition.advanced',
                                 'evidence.condition.retracted')
                        OR NEW.type IN ('evidence.condition.bound',
                                        'evidence.condition.advanced',
                                        'evidence.condition.retracted'))
             ))
        BEGIN SELECT RAISE(ABORT, 'evidence events are immutable'); END""",
    """CREATE TRIGGER evidence_events_negative_one_guard
        AFTER INSERT ON events
        WHEN NEW.rowid = -1
             AND NEW.type IN ('evidence.condition.bound',
                              'evidence.condition.advanced',
                              'evidence.condition.retracted')
        BEGIN SELECT RAISE(ABORT, 'evidence events cannot use rowid -1'); END""",
    """CREATE TRIGGER evidence_events_update_guard
        BEFORE UPDATE ON events
        WHEN OLD.type IN ('evidence.condition.bound',
                          'evidence.condition.advanced',
                          'evidence.condition.retracted')
             OR NEW.type IN ('evidence.condition.bound',
                             'evidence.condition.advanced',
                             'evidence.condition.retracted')
             OR EXISTS (
                 SELECT 1 FROM events
                 WHERE rowid != OLD.rowid
                   AND type IN ('evidence.condition.bound',
                                'evidence.condition.advanced',
                                'evidence.condition.retracted')
                   AND ((project_id = NEW.project_id AND event_seq = NEW.event_seq)
                        OR rowid = NEW.rowid)
             )
        BEGIN SELECT RAISE(ABORT, 'evidence events are immutable'); END""",
    """CREATE TRIGGER evidence_events_delete_guard
        BEFORE DELETE ON events
        WHEN OLD.type IN ('evidence.condition.bound',
                          'evidence.condition.advanced',
                          'evidence.condition.retracted')
             AND EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'evidence events are append-only'); END""",
)
V3_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V3_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V4_SCHEMA_VERSION = 4
V4_SOURCE_ID = "rabbit:evidence-relations:v4"
V4_MIGRATION_STATEMENTS = (
    "CREATE TEMP TABLE v4_relation_event_preflight "
    "(accepted INTEGER NOT NULL CHECK (accepted = 0))",
    """INSERT INTO v4_relation_event_preflight (accepted)
        SELECT 1 FROM events
        WHERE type IN ('evidence.relation.conflict_candidate',
                       'evidence.relation.conflict_confirmed',
                       'evidence.relation.supersedes')
        LIMIT 1""",
    "DROP TABLE v4_relation_event_preflight",
    "DROP TRIGGER evidence_events_insert_guard",
    "DROP TRIGGER evidence_events_negative_one_guard",
    "DROP TRIGGER evidence_events_update_guard",
    "DROP TRIGGER evidence_events_delete_guard",
    """CREATE TRIGGER evidence_events_insert_guard
        BEFORE INSERT ON events
        WHEN EXISTS (
                 SELECT 1 FROM events
                 WHERE project_id = NEW.project_id AND event_seq = NEW.event_seq
                   AND (type IN ('evidence.condition.bound',
                                 'evidence.condition.advanced',
                                 'evidence.condition.retracted',
                                 'evidence.relation.conflict_candidate',
                                 'evidence.relation.conflict_confirmed',
                                 'evidence.relation.supersedes')
                        OR NEW.type IN ('evidence.condition.bound',
                                        'evidence.condition.advanced',
                                        'evidence.condition.retracted',
                                        'evidence.relation.conflict_candidate',
                                        'evidence.relation.conflict_confirmed',
                                        'evidence.relation.supersedes'))
             )
             OR (NEW.rowid != -1 AND EXISTS (
                 SELECT 1 FROM events
                 WHERE rowid = NEW.rowid
                   AND (type IN ('evidence.condition.bound',
                                 'evidence.condition.advanced',
                                 'evidence.condition.retracted',
                                 'evidence.relation.conflict_candidate',
                                 'evidence.relation.conflict_confirmed',
                                 'evidence.relation.supersedes')
                        OR NEW.type IN ('evidence.condition.bound',
                                        'evidence.condition.advanced',
                                        'evidence.condition.retracted',
                                        'evidence.relation.conflict_candidate',
                                        'evidence.relation.conflict_confirmed',
                                        'evidence.relation.supersedes'))
             ))
        BEGIN SELECT RAISE(ABORT, 'evidence events are immutable'); END""",
    """CREATE TRIGGER evidence_events_negative_one_guard
        AFTER INSERT ON events
        WHEN NEW.rowid = -1
             AND NEW.type IN ('evidence.condition.bound',
                              'evidence.condition.advanced',
                              'evidence.condition.retracted',
                              'evidence.relation.conflict_candidate',
                              'evidence.relation.conflict_confirmed',
                              'evidence.relation.supersedes')
        BEGIN SELECT RAISE(ABORT, 'evidence events cannot use rowid -1'); END""",
    """CREATE TRIGGER evidence_events_update_guard
        BEFORE UPDATE ON events
        WHEN OLD.type IN ('evidence.condition.bound',
                          'evidence.condition.advanced',
                          'evidence.condition.retracted',
                          'evidence.relation.conflict_candidate',
                          'evidence.relation.conflict_confirmed',
                          'evidence.relation.supersedes')
             OR NEW.type IN ('evidence.condition.bound',
                             'evidence.condition.advanced',
                             'evidence.condition.retracted',
                             'evidence.relation.conflict_candidate',
                             'evidence.relation.conflict_confirmed',
                             'evidence.relation.supersedes')
             OR EXISTS (
                 SELECT 1 FROM events
                 WHERE rowid != OLD.rowid
                   AND type IN ('evidence.condition.bound',
                                'evidence.condition.advanced',
                                'evidence.condition.retracted',
                                'evidence.relation.conflict_candidate',
                                'evidence.relation.conflict_confirmed',
                                'evidence.relation.supersedes')
                   AND ((project_id = NEW.project_id AND event_seq = NEW.event_seq)
                        OR rowid = NEW.rowid)
             )
        BEGIN SELECT RAISE(ABORT, 'evidence events are immutable'); END""",
    """CREATE TRIGGER evidence_events_delete_guard
        BEFORE DELETE ON events
        WHEN OLD.type IN ('evidence.condition.bound',
                          'evidence.condition.advanced',
                          'evidence.condition.retracted',
                          'evidence.relation.conflict_candidate',
                          'evidence.relation.conflict_confirmed',
                          'evidence.relation.supersedes')
             AND EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'evidence events are append-only'); END""",
    """CREATE INDEX evidence_relation_events_by_project
        ON events(project_id, event_seq)
        WHERE type IN ('evidence.relation.conflict_candidate',
                       'evidence.relation.conflict_confirmed',
                       'evidence.relation.supersedes')""",
)
V4_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V4_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V5_SCHEMA_VERSION = 5
V5_SOURCE_ID = "rabbit:model-conflict-candidate-storage-guard:v5"
_V5_MODEL_CONFLICT_EVENT_TYPE = "evidence.relation.model_conflict_candidate"
_V5_MARKED_PARENT_EVENT_TYPES = ("decision.applied", "decision.incomplete")
_V5_PROTECTED_EVENT_TYPES = (
    "evidence.condition.bound",
    "evidence.condition.advanced",
    "evidence.condition.retracted",
    "evidence.relation.conflict_candidate",
    "evidence.relation.conflict_confirmed",
    "evidence.relation.supersedes",
    _V5_MODEL_CONFLICT_EVENT_TYPE,
)


def _v5_sql_literals(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{value}'" for value in values)


def _v5_marker_predicate(row: str) -> str:
    return (
        f"{row}.type IN ({_v5_sql_literals(_V5_MARKED_PARENT_EVENT_TYPES)}) "
        f"AND CASE WHEN json_valid({row}.payload_json) "
        f"THEN json_type({row}.payload_json, '$.model_conflict_batch') = 'object' "
        "ELSE 0 END"
    )


V5_MARKED_PARENT_EVENTS_PREDICATE = _v5_marker_predicate("events")


def _v5_protected_row_predicate(row: str) -> str:
    marker_predicate = (
        V5_MARKED_PARENT_EVENTS_PREDICATE
        if row == "events"
        else _v5_marker_predicate(row)
    )
    return (
        f"({row}.type IN ({_v5_sql_literals(_V5_PROTECTED_EVENT_TYPES)}) "
        f"OR ({marker_predicate}))"
    )


V5_MIGRATION_STATEMENTS = (
    "CREATE TEMP TABLE v5_model_conflict_event_preflight "
    "(accepted INTEGER NOT NULL CHECK (accepted = 0))",
    f"""INSERT INTO v5_model_conflict_event_preflight (accepted)
        SELECT 1 FROM events
        WHERE events.type = '{_V5_MODEL_CONFLICT_EVENT_TYPE}'
           OR ({V5_MARKED_PARENT_EVENTS_PREDICATE})
        LIMIT 1""",
    "DROP TABLE v5_model_conflict_event_preflight",
    "DROP TRIGGER evidence_events_insert_guard",
    "DROP TRIGGER evidence_events_negative_one_guard",
    "DROP TRIGGER evidence_events_update_guard",
    "DROP TRIGGER evidence_events_delete_guard",
    f"""CREATE TRIGGER evidence_events_insert_guard
        BEFORE INSERT ON events
        WHEN EXISTS (
                 SELECT 1 FROM events
                 WHERE events.project_id = NEW.project_id
                   AND events.event_seq = NEW.event_seq
                   AND ({_v5_protected_row_predicate("events")}
                        OR {_v5_protected_row_predicate("NEW")})
             )
             OR (NEW.rowid != -1 AND EXISTS (
                 SELECT 1 FROM events
                 WHERE events.rowid = NEW.rowid
                   AND ({_v5_protected_row_predicate("events")}
                        OR {_v5_protected_row_predicate("NEW")})
             ))
        BEGIN SELECT RAISE(ABORT, 'evidence events are immutable'); END""",
    f"""CREATE TRIGGER evidence_events_negative_one_guard
        AFTER INSERT ON events
        WHEN NEW.rowid = -1
             AND {_v5_protected_row_predicate("NEW")}
        BEGIN SELECT RAISE(ABORT, 'evidence events cannot use rowid -1'); END""",
    f"""CREATE TRIGGER evidence_events_update_guard
        BEFORE UPDATE ON events
        WHEN {_v5_protected_row_predicate("OLD")}
             OR {_v5_protected_row_predicate("NEW")}
             OR EXISTS (
                 SELECT 1 FROM events
                 WHERE events.rowid != OLD.rowid
                   AND {_v5_protected_row_predicate("events")}
                   AND ((events.project_id = NEW.project_id
                         AND events.event_seq = NEW.event_seq)
                        OR events.rowid = NEW.rowid)
             )
        BEGIN SELECT RAISE(ABORT, 'evidence events are immutable'); END""",
    f"""CREATE TRIGGER evidence_events_delete_guard
        BEFORE DELETE ON events
        WHEN {_v5_protected_row_predicate("OLD")}
             AND EXISTS (
                 SELECT 1 FROM projects WHERE projects.id = OLD.project_id
             )
        BEGIN SELECT RAISE(ABORT, 'evidence events are append-only'); END""",
    f"""CREATE INDEX model_conflict_candidate_events_by_project
        ON events(project_id, event_seq)
        WHERE events.type = '{_V5_MODEL_CONFLICT_EVENT_TYPE}'""",
    f"""CREATE INDEX model_conflict_parent_events_by_project
        ON events(project_id, event_seq)
        WHERE {V5_MARKED_PARENT_EVENTS_PREDICATE}""",
)
V5_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V5_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V6_SCHEMA_VERSION = 6
V6_SOURCE_ID = "rabbit:model-terminal-events-by-execution:v6"
V6_MIGRATION_STATEMENTS = (
    """CREATE INDEX model_terminal_events_by_execution
        ON events(project_id, execution_id, event_seq)
        WHERE execution_id IS NOT NULL
          AND type IN ('decision.applied', 'decision.incomplete')""",
)
V6_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V6_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V7_SCHEMA_VERSION = 7
V7_SOURCE_ID = "rabbit:model-conflict-children-by-execution:v7"
V7_MIGRATION_STATEMENTS = (
    """CREATE INDEX model_conflict_children_by_execution
        ON events(project_id, execution_id, event_seq)
        WHERE execution_id IS NOT NULL
          AND type = 'evidence.relation.model_conflict_candidate'""",
)
V7_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V7_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V8_SCHEMA_VERSION = 8
V8_SOURCE_ID = "rabbit:events-by-execution:v8"
V8_MIGRATION_STATEMENTS = (
    """CREATE INDEX events_by_execution
        ON events(project_id, execution_id, event_seq)
        WHERE execution_id IS NOT NULL""",
)
V8_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V8_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V9_SCHEMA_VERSION = 9
V9_SOURCE_ID = "rabbit:vulnerability-public-identity:v9"
# The executor is intentionally one versioned product migration: it creates
# identity state, freezes the V8 enriched projection, and only then reprojects
# raw Finding display fields.
V9_MIGRATION_STATEMENTS = (
    "product_db.migrate_vulnerability_identity_material_v9:freeze-before-reproject:v3",
)
V9_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V9_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()

V10_SCHEMA_VERSION = 10
V10_SOURCE_ID = "rabbit:authority-commitment-event-cutover:v10"
V10_MIGRATION_STATEMENTS = (
    "preflight:project-event-sequence-integrity:v1",
    "ALTER TABLE projects ADD COLUMN authority_commitment_cutover_event_seq "
    "INTEGER NOT NULL DEFAULT 0 CHECK("
    "typeof(authority_commitment_cutover_event_seq) = 'integer' AND "
    "authority_commitment_cutover_event_seq >= 0 AND "
    "authority_commitment_cutover_event_seq <= event_seq)",
    "ALTER TABLE projects ADD COLUMN authority_commitment_cutover_status "
    "TEXT CHECK(authority_commitment_cutover_status IS NULL OR "
    "authority_commitment_cutover_status IN ('active', 'stopped', 'completed'))",
    "ALTER TABLE projects ADD COLUMN authority_commitment_cutover_project_epoch "
    "INTEGER CHECK(authority_commitment_cutover_project_epoch IS NULL OR ("
    "typeof(authority_commitment_cutover_project_epoch) = 'integer' AND "
    "authority_commitment_cutover_project_epoch >= 0 AND "
    "authority_commitment_cutover_project_epoch <= 9007199254740991))",
    "UPDATE projects SET authority_commitment_cutover_event_seq = event_seq, "
    "authority_commitment_cutover_status = status, "
    "authority_commitment_cutover_project_epoch = project_epoch",
)
V10_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V10_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V11_SCHEMA_VERSION = 11
V11_SOURCE_ID = "rabbit:decision-heartbeat-tip:v11"
V11_MIGRATION_STATEMENTS = (
    "ALTER TABLE executions ADD COLUMN decision_heartbeat_tip_json TEXT "
    "CHECK(decision_heartbeat_tip_json IS NULL OR (kind = 'decide' "
    "AND typeof(decision_heartbeat_tip_json) = 'text' "
    "AND length(CAST(decision_heartbeat_tip_json AS BLOB)) BETWEEN 1 AND 256))",
    # RFC 8785 sorts heartbeat_chain first in every valid V1 envelope. Leave
    # plain snapshots (and the Execute-specific null-snapshot envelopes) alone.
    """SELECT rowid AS execution_rowid, input_snapshot_sha256,
              CASE WHEN typeof(input_snapshot_json) = 'text'
                     AND length(CAST(input_snapshot_json AS BLOB)) <= 9437184
                   THEN CAST(input_snapshot_json AS BLOB) END AS envelope
       FROM executions WHERE kind = 'decide'
         AND input_snapshot_json GLOB '{"heartbeat_chain":*' ORDER BY rowid""",
    "UPDATE executions SET input_snapshot_json = ?, decision_heartbeat_tip_json = ? "
    "WHERE rowid = ?",
)
V11_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V11_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V12_SCHEMA_VERSION = 12
V12_SOURCE_ID = "rabbit:fact-test-record:v12"
# These limits are frozen for V12. The compact JSON array holds up to eight
# 128-byte Fact IDs; quotes and backslashes can double an ID's encoded length.
V12_MIGRATION_STATEMENTS = (
    "ALTER TABLE facts ADD COLUMN test_result TEXT CHECK(test_result IS NULL OR ("
    "test_result IN ('supported', 'not_observed', 'inconclusive', 'execution_error') AND "
    "kind IS CASE test_result WHEN 'not_observed' THEN 'negative_result' "
    "WHEN 'execution_error' THEN 'execution_error' ELSE 'observation' END))",
    "ALTER TABLE facts ADD COLUMN test_key TEXT CHECK(test_key IS NULL OR ("
    "typeof(test_key) = 'text' AND length(CAST(test_key AS BLOB)) BETWEEN 1 AND 64))",
    "ALTER TABLE facts ADD COLUMN test_question TEXT CHECK(test_question IS NULL OR ("
    "typeof(test_question) = 'text' AND length(CAST(test_question AS BLOB)) BETWEEN 1 AND 512))",
    "ALTER TABLE facts ADD COLUMN test_method TEXT CHECK(test_method IS NULL OR ("
    "typeof(test_method) = 'text' AND length(CAST(test_method AS BLOB)) BETWEEN 1 AND 512))",
    "ALTER TABLE facts ADD COLUMN test_condition_fact_ids TEXT CHECK("
    "(test_condition_fact_ids IS NULL AND test_key IS NULL AND test_question IS NULL AND test_method IS NULL) OR "
    "(test_key IS NOT NULL AND test_question IS NOT NULL AND CASE "
    "WHEN typeof(test_condition_fact_ids) = 'text' "
    "AND length(CAST(test_condition_fact_ids AS BLOB)) BETWEEN 2 AND 2073 "
    "AND json_valid(test_condition_fact_ids) THEN json_type(test_condition_fact_ids) = 'array' "
    "AND json_array_length(test_condition_fact_ids) <= 8 ELSE 0 END))",
)
V12_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V12_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V13_SCHEMA_VERSION = 13
V13_SOURCE_ID = "rabbit:step-test-identity:v13"
# Same storage bounds as the V12 Fact identity; Steps do not have a test result.
V13_MIGRATION_STATEMENTS = (
    "ALTER TABLE steps ADD COLUMN test_key TEXT CHECK(test_key IS NULL OR ("
    "typeof(test_key) = 'text' AND length(CAST(test_key AS BLOB)) BETWEEN 1 AND 64))",
    "ALTER TABLE steps ADD COLUMN test_question TEXT CHECK(test_question IS NULL OR ("
    "typeof(test_question) = 'text' AND length(CAST(test_question AS BLOB)) BETWEEN 1 AND 512))",
    "ALTER TABLE steps ADD COLUMN test_method TEXT CHECK(test_method IS NULL OR ("
    "typeof(test_method) = 'text' AND length(CAST(test_method AS BLOB)) BETWEEN 1 AND 512))",
    "ALTER TABLE steps ADD COLUMN test_condition_fact_ids TEXT CHECK("
    "(test_condition_fact_ids IS NULL AND test_key IS NULL AND test_question IS NULL AND test_method IS NULL) OR "
    "(test_key IS NOT NULL AND test_question IS NOT NULL AND CASE "
    "WHEN typeof(test_condition_fact_ids) = 'text' "
    "AND length(CAST(test_condition_fact_ids AS BLOB)) BETWEEN 2 AND 2073 "
    "AND json_valid(test_condition_fact_ids) THEN json_type(test_condition_fact_ids) = 'array' "
    "AND json_array_length(test_condition_fact_ids) <= 8 ELSE 0 END))",
)
V13_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V13_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V14_SCHEMA_VERSION = 14
V14_SOURCE_ID = "rabbit:project-review-overlay:v14"
# WITHOUT ROWID leaves no extra replacement path outside the guarded unique keys.
V14_MIGRATION_STATEMENTS = (
    """CREATE TABLE project_review (
        project_id TEXT NOT NULL PRIMARY KEY REFERENCES projects(id) ON DELETE CASCADE,
        review_revision INTEGER NOT NULL
            CHECK (typeof(review_revision) = 'integer' AND review_revision BETWEEN 0 AND 9007199254740991),
        state TEXT NOT NULL CHECK (state IN ('observed', 'held', 'under_review', 'closed')),
        coverage_started_utc TEXT NOT NULL
            CHECK (typeof(coverage_started_utc) = 'text' AND length(CAST(coverage_started_utc AS BLOB)) = 20),
        coverage_start_event_seq INTEGER NOT NULL
            CHECK (typeof(coverage_start_event_seq) = 'integer' AND coverage_start_event_seq BETWEEN 0 AND 9007199254740991),
        fresh_claims_since_coverage INTEGER NOT NULL
            CHECK (typeof(fresh_claims_since_coverage) = 'integer' AND fresh_claims_since_coverage BETWEEN 0 AND 9007199254740991),
        last_evaluated_utc TEXT NOT NULL
            CHECK (typeof(last_evaluated_utc) = 'text' AND length(CAST(last_evaluated_utc AS BLOB)) = 20
                   AND last_evaluated_utc >= coverage_started_utc),
        CHECK (state = 'observed' OR review_revision > 0)
    ) WITHOUT ROWID""",
    """CREATE TABLE project_review_records (
        project_id TEXT NOT NULL REFERENCES project_review(project_id) ON DELETE CASCADE,
        review_revision INTEGER NOT NULL
            CHECK (typeof(review_revision) = 'integer' AND review_revision BETWEEN 1 AND 9007199254740991),
        actor_id TEXT NOT NULL CHECK (typeof(actor_id) = 'text' AND length(CAST(actor_id AS BLOB)) BETWEEN 1 AND 256),
        recorded_at TEXT NOT NULL CHECK (typeof(recorded_at) = 'text' AND length(CAST(recorded_at AS BLOB)) = 20),
        kind TEXT NOT NULL
            CHECK (kind IN ('hold', 'review_started', 'criterion_verified', 'criterion_revoked', 'work_disposition', 'review_closed')),
        details_json TEXT NOT NULL
            CHECK (CASE WHEN typeof(details_json) = 'text' AND length(CAST(details_json AS BLOB)) BETWEEN 2 AND 4096
                         AND instr(CAST(details_json AS BLOB), x'00') = 0 AND json_valid(details_json)
                        THEN json_type(details_json) = 'object' ELSE 0 END),
        submission_key_sha256 TEXT CHECK (submission_key_sha256 IS NULL OR (
            typeof(submission_key_sha256) = 'text' AND length(submission_key_sha256) = 64
            AND length(CAST(submission_key_sha256 AS BLOB)) = 64 AND submission_key_sha256 NOT GLOB '*[^0-9a-f]*')),
        request_hash TEXT CHECK (request_hash IS NULL OR (
            typeof(request_hash) = 'text' AND length(request_hash) = 64
            AND length(CAST(request_hash AS BLOB)) = 64 AND request_hash NOT GLOB '*[^0-9a-f]*')),
        CHECK ((submission_key_sha256 IS NULL) = (request_hash IS NULL)),
        PRIMARY KEY (project_id, review_revision),
        UNIQUE (project_id, actor_id, submission_key_sha256)
    ) WITHOUT ROWID""",
    """CREATE TABLE project_review_holds (
        project_id TEXT NOT NULL,
        reason TEXT NOT NULL
            CHECK (reason IN ('no_verified_progress', 'context_capacity_exhausted', 'reconciliation_required',
                              'storage_high_water', 'review_state_invalid')),
        review_revision INTEGER NOT NULL
            CHECK (typeof(review_revision) = 'integer' AND review_revision BETWEEN 1 AND 9007199254740991),
        detected_at TEXT NOT NULL CHECK (typeof(detected_at) = 'text' AND length(CAST(detected_at AS BLOB)) = 20),
        project_epoch INTEGER NOT NULL
            CHECK (typeof(project_epoch) = 'integer' AND project_epoch BETWEEN 0 AND 9007199254740991),
        event_seq INTEGER NOT NULL CHECK (typeof(event_seq) = 'integer' AND event_seq BETWEEN 0 AND 9007199254740991),
        PRIMARY KEY (project_id, reason),
        UNIQUE (project_id, review_revision),
        FOREIGN KEY (project_id, review_revision) REFERENCES project_review_records(project_id, review_revision) ON DELETE CASCADE
    ) WITHOUT ROWID""",
    """CREATE TRIGGER project_review_insert_guard
        BEFORE INSERT ON project_review
        WHEN EXISTS (SELECT 1 FROM project_review WHERE project_id = NEW.project_id)
        BEGIN SELECT RAISE(ABORT, 'project review head already exists'); END""",
    # The latch verifies the audit and hold; this guard only permits the head's first transition.
    """CREATE TRIGGER project_review_update_guard
        BEFORE UPDATE ON project_review
        WHEN NOT (
            OLD.state IS 'observed' AND NEW.state IS 'held'
            AND OLD.review_revision IS 0 AND NEW.review_revision IS 1
            AND typeof(OLD.review_revision) = 'integer' AND typeof(NEW.review_revision) = 'integer'
            AND NEW.project_id IS OLD.project_id AND typeof(NEW.project_id) = typeof(OLD.project_id)
            AND NEW.coverage_started_utc IS OLD.coverage_started_utc
            AND typeof(NEW.coverage_started_utc) = typeof(OLD.coverage_started_utc)
            AND NEW.coverage_start_event_seq IS OLD.coverage_start_event_seq
            AND typeof(NEW.coverage_start_event_seq) = typeof(OLD.coverage_start_event_seq)
            AND NEW.fresh_claims_since_coverage IS OLD.fresh_claims_since_coverage
            AND typeof(NEW.fresh_claims_since_coverage) = typeof(OLD.fresh_claims_since_coverage)
            AND NEW.last_evaluated_utc >= OLD.last_evaluated_utc
        )
        BEGIN SELECT RAISE(ABORT, 'invalid project review head transition'); END""",
    """CREATE TRIGGER project_review_delete_guard
        BEFORE DELETE ON project_review
        WHEN EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'project review head is retained until project deletion'); END""",
    """CREATE TRIGGER project_review_records_insert_guard
        BEFORE INSERT ON project_review_records
        WHEN EXISTS (
            SELECT 1 FROM project_review_records WHERE project_id = NEW.project_id
              AND (review_revision = NEW.review_revision
                   OR (actor_id = NEW.actor_id AND submission_key_sha256 = NEW.submission_key_sha256))
        )
        BEGIN SELECT RAISE(ABORT, 'project review records are immutable'); END""",
    """CREATE TRIGGER project_review_records_immutable
        BEFORE UPDATE ON project_review_records
        BEGIN SELECT RAISE(ABORT, 'project review records are immutable'); END""",
    """CREATE TRIGGER project_review_records_delete_guard
        BEFORE DELETE ON project_review_records
        WHEN EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'project review records are retained until project deletion'); END""",
    """CREATE TRIGGER project_review_holds_insert_guard
        BEFORE INSERT ON project_review_holds
        WHEN EXISTS (
            SELECT 1 FROM project_review_holds WHERE project_id = NEW.project_id
              AND (reason = NEW.reason OR review_revision = NEW.review_revision)
        )
        BEGIN SELECT RAISE(ABORT, 'project review holds are immutable'); END""",
    """CREATE TRIGGER project_review_holds_immutable
        BEFORE UPDATE ON project_review_holds
        BEGIN SELECT RAISE(ABORT, 'project review holds are immutable'); END""",
    """CREATE TRIGGER project_review_holds_delete_guard
        BEFORE DELETE ON project_review_holds
        WHEN EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'project review holds are retained until project deletion'); END""",
)
V14_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V14_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V15_SCHEMA_VERSION = 15
V15_SOURCE_ID = "rabbit:project-review-ledger:v15"
V15_MIGRATION_STATEMENTS = (
    "DROP TRIGGER project_review_update_guard",
    "ALTER TABLE project_review_holds RENAME TO project_review_holds_v14",
    "ALTER TABLE project_review_records RENAME TO project_review_records_v14",
    # Rebuild the record enum and its dependent hold FK without rewriting any audit bytes.
    V14_MIGRATION_STATEMENTS[1].replace("'hold', 'review_started'", "'hold', 'claim_charged', 'review_started'"),
    V14_MIGRATION_STATEMENTS[2],
    "INSERT INTO project_review_records SELECT * FROM project_review_records_v14",
    "INSERT INTO project_review_holds SELECT * FROM project_review_holds_v14",
    "DROP TABLE project_review_holds_v14",
    "DROP TABLE project_review_records_v14",
    *V14_MIGRATION_STATEMENTS[6:],
    """CREATE TRIGGER project_review_records_legacy_hold_insert_guard
        BEFORE INSERT ON project_review_records
        WHEN NEW.kind = 'hold' AND CAST(NEW.details_json AS BLOB) IN (
            CAST('{"trigger":"claim_limit"}' AS BLOB), CAST('{"trigger":"elapsed_limit"}' AS BLOB)
        )
        BEGIN SELECT RAISE(ABORT, 'project review legacy hold cannot be appended'); END""",
    """CREATE TRIGGER project_review_update_guard
        BEFORE UPDATE ON project_review
        WHEN (
            NEW.project_id IS OLD.project_id
            AND NEW.coverage_started_utc IS OLD.coverage_started_utc
            AND NEW.coverage_start_event_seq IS OLD.coverage_start_event_seq
            AND typeof(NEW.review_revision) = 'integer' AND OLD.review_revision < 9007199254740991
            AND NEW.review_revision IS OLD.review_revision + 1
            AND typeof(NEW.fresh_claims_since_coverage) = 'integer'
            AND typeof(NEW.last_evaluated_utc) = 'text' AND NEW.last_evaluated_utc >= OLD.last_evaluated_utc
            AND EXISTS (
                SELECT 1 FROM project_review_records AS r
                WHERE r.project_id = NEW.project_id AND r.review_revision = NEW.review_revision
                  AND r.recorded_at IS NEW.last_evaluated_utc
                  AND (
                    (OLD.state = 'observed' AND NEW.state = 'observed' AND (
                        (r.kind = 'claim_charged' AND OLD.fresh_claims_since_coverage < 12
                         AND NEW.fresh_claims_since_coverage IS OLD.fresh_claims_since_coverage + 1)
                        OR (r.kind IN ('criterion_verified', 'criterion_revoked')
                            AND NEW.fresh_claims_since_coverage IS OLD.fresh_claims_since_coverage)
                    ))
                    OR (OLD.state IN ('observed', 'held') AND NEW.state = 'held'
                        AND NEW.fresh_claims_since_coverage IS OLD.fresh_claims_since_coverage
                        AND r.kind = 'hold' AND EXISTS (
                            SELECT 1 FROM project_review_holds AS h
                            WHERE h.project_id = r.project_id AND h.review_revision = r.review_revision
                              AND h.detected_at IS r.recorded_at
                              AND h.reason IN ('no_verified_progress', 'reconciliation_required')
                        ))
                  )
            )
        ) IS NOT TRUE
        BEGIN SELECT RAISE(ABORT, 'invalid project review head transition'); END""",
)
V15_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V15_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V16_SCHEMA_VERSION = 16
V16_SOURCE_ID = "rabbit:project-review-membership:v16"
V16_MIGRATION_STATEMENTS = (
    """CREATE TABLE project_review_membership (
        project_id TEXT NOT NULL PRIMARY KEY REFERENCES projects(id) ON DELETE CASCADE
            CHECK (typeof(project_id) = 'text' AND length(CAST(project_id AS BLOB)) BETWEEN 1 AND 256
                   AND instr(CAST(project_id AS BLOB), x'00') = 0),
        enrolled_at TEXT NOT NULL
            CHECK (typeof(enrolled_at) = 'text' AND length(CAST(enrolled_at AS BLOB)) = 20)
    ) WITHOUT ROWID""",
    """CREATE TRIGGER project_review_membership_insert_guard
        BEFORE INSERT ON project_review_membership
        WHEN EXISTS (SELECT 1 FROM project_review_membership WHERE project_id = NEW.project_id)
        BEGIN SELECT RAISE(ABORT, 'project review membership is immutable'); END""",
    """CREATE TRIGGER project_review_membership_immutable
        BEFORE UPDATE ON project_review_membership
        BEGIN SELECT RAISE(ABORT, 'project review membership is immutable'); END""",
    """CREATE TRIGGER project_review_membership_delete_guard
        BEFORE DELETE ON project_review_membership
        WHEN EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'project review membership is retained until project deletion'); END""",
    "CREATE INDEX project_review_unresolved_roots ON goals (project_id, id) "
    "WHERE parent_goal_id IS NULL AND status = 'active'",
)
V16_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V16_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V17_SCHEMA_VERSION = 17
V17_SOURCE_ID = "rabbit:project-review-operator-commands:v17"
V17_MIGRATION_STATEMENTS = (
    "DROP TRIGGER project_review_update_guard",
    """CREATE TRIGGER project_review_update_guard
        BEFORE UPDATE ON project_review
        WHEN (
            NEW.project_id IS OLD.project_id
            AND NEW.coverage_started_utc IS OLD.coverage_started_utc
            AND NEW.coverage_start_event_seq IS OLD.coverage_start_event_seq
            AND typeof(NEW.review_revision) = 'integer' AND OLD.review_revision < 9007199254740991
            AND NEW.review_revision IS OLD.review_revision + 1
            AND typeof(NEW.fresh_claims_since_coverage) = 'integer'
            AND typeof(NEW.last_evaluated_utc) = 'text' AND NEW.last_evaluated_utc >= OLD.last_evaluated_utc
            AND EXISTS (
                SELECT 1 FROM project_review_records AS r
                WHERE r.project_id = NEW.project_id AND r.review_revision = NEW.review_revision
                  AND r.recorded_at IS NEW.last_evaluated_utc
                  AND (
                    (OLD.state = 'observed' AND NEW.state = 'observed' AND (
                        (r.kind = 'claim_charged' AND OLD.fresh_claims_since_coverage < 12
                         AND NEW.fresh_claims_since_coverage IS OLD.fresh_claims_since_coverage + 1)
                        OR (r.kind IN ('criterion_verified', 'criterion_revoked')
                            AND NEW.fresh_claims_since_coverage IS OLD.fresh_claims_since_coverage)
                    ))
                    OR (OLD.state IN ('observed', 'held') AND NEW.state = 'held'
                        AND NEW.fresh_claims_since_coverage IS OLD.fresh_claims_since_coverage
                        AND r.kind = 'hold' AND EXISTS (
                            SELECT 1 FROM project_review_holds AS h
                            WHERE h.project_id = r.project_id AND h.review_revision = r.review_revision
                              AND h.detected_at IS r.recorded_at
                              AND h.reason IN ('no_verified_progress', 'reconciliation_required')
                        ))
                    OR (r.submission_key_sha256 IS NOT NULL
                        AND NEW.fresh_claims_since_coverage IS OLD.fresh_claims_since_coverage AND (
                            (OLD.state = 'held' AND NEW.state = 'under_review' AND r.kind = 'review_started')
                            OR (OLD.state = 'under_review' AND NEW.state = 'under_review'
                                AND r.kind IN ('criterion_verified', 'criterion_revoked', 'work_disposition'))
                            OR (OLD.state = 'under_review' AND NEW.state = 'closed' AND r.kind = 'review_closed')
                        ))
                  )
            )
        ) IS NOT TRUE
        BEGIN SELECT RAISE(ABORT, 'invalid project review head transition'); END""",
)
V17_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V17_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V18_SCHEMA_VERSION = 18
V18_SOURCE_ID = "rabbit:project-review-context-capacity:v18"
V18_MIGRATION_STATEMENTS = (
    V17_MIGRATION_STATEMENTS[0],
    V17_MIGRATION_STATEMENTS[1].replace(
        "h.reason IN ('no_verified_progress', 'reconciliation_required')",
        "h.reason IN ('no_verified_progress', 'reconciliation_required', 'context_capacity_exhausted')",
    ),
)
V18_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V18_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V19_SCHEMA_VERSION = 19
V19_SOURCE_ID = "rabbit:project-review-storage-high-water:v19"
V19_MIGRATION_STATEMENTS = (
    V18_MIGRATION_STATEMENTS[0],
    V18_MIGRATION_STATEMENTS[1].replace(
        "'reconciliation_required', 'context_capacity_exhausted')",
        "'reconciliation_required', 'context_capacity_exhausted', 'storage_high_water')",
    ),
)
V19_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V19_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V20_SCHEMA_VERSION = 20
V20_SOURCE_ID = "rabbit:project-review-clock-high-water:v20"
V20_MIGRATION_STATEMENTS = (
    """CREATE TABLE project_review_clock (
        project_id TEXT NOT NULL PRIMARY KEY REFERENCES project_review_membership(project_id) ON DELETE CASCADE,
        high_water_utc TEXT NOT NULL
            CHECK (typeof(high_water_utc) = 'text' AND length(CAST(high_water_utc AS BLOB)) = 20)
    ) WITHOUT ROWID""",
    # Preserve the last known time of covered instances; do not invent a migration-time sample or enroll anyone.
    "INSERT INTO project_review_clock (project_id, high_water_utc) "
    "SELECT m.project_id, r.last_evaluated_utc FROM project_review_membership m JOIN project_review r USING (project_id)",
    """CREATE TRIGGER project_review_clock_insert_guard BEFORE INSERT ON project_review_clock
        WHEN EXISTS (SELECT 1 FROM project_review_clock WHERE project_id = NEW.project_id)
        BEGIN SELECT RAISE(ABORT, 'project review clock cannot be replaced'); END""",
    """CREATE TRIGGER project_review_clock_update_guard BEFORE UPDATE ON project_review_clock
        WHEN NEW.project_id IS NOT OLD.project_id OR NEW.high_water_utc < OLD.high_water_utc
        BEGIN SELECT RAISE(ABORT, 'project review clock cannot move backward or change projects'); END""",
    """CREATE TRIGGER project_review_clock_delete_guard BEFORE DELETE ON project_review_clock
        WHEN EXISTS (SELECT 1 FROM projects WHERE id = OLD.project_id)
        BEGIN SELECT RAISE(ABORT, 'project review clock is retained until project deletion'); END""",
)
V20_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V20_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V21_SCHEMA_VERSION = 21
V21_SOURCE_ID = "rabbit:project-review-closed-retraction:v21"
_REVIEW_CLOSE_TRANSITION = "(OLD.state = 'under_review' AND NEW.state = 'closed' AND r.kind = 'review_closed')"
V21_MIGRATION_STATEMENTS = (
    V19_MIGRATION_STATEMENTS[0],
    V19_MIGRATION_STATEMENTS[1].replace(
        _REVIEW_CLOSE_TRANSITION,
        _REVIEW_CLOSE_TRANSITION + """
                            OR (OLD.state = 'closed' AND NEW.state = 'closed' AND r.kind = 'criterion_revoked'
                                AND json_type(r.details_json, '$.verified_revision') = 'integer'
                                AND json_extract(r.details_json, '$.verified_revision') BETWEEN 1 AND OLD.review_revision
                                AND json_type(r.details_json, '$.retraction_event_seq') = 'integer'
                                AND json_extract(r.details_json, '$.retraction_event_seq') BETWEEN 1 AND 9007199254740991)""",
    ),
)
V21_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V21_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V22_SCHEMA_VERSION = 22
V22_SOURCE_ID = "rabbit:automatic-step-retry:v22"
V22_MIGRATION_STATEMENTS = (
    """UPDATE steps AS s
       SET reconciliation_required = 0,
           generation = generation + 1
       WHERE s.reconciliation_required = 1
         AND s.to_fact_id IS NULL
         AND s.concluded_at IS NULL
         AND s.abandoned = 0
         AND s.worker IS NULL
         AND s.active_execution_id IS NULL
         AND typeof(s.generation) = 'integer'
         AND s.generation >= 1
         AND s.generation < 9007199254740991
         AND (SELECT COUNT(*) FROM executions attempts
              WHERE attempts.project_id = s.project_id
                AND attempts.step_id = s.id
                AND attempts.kind = 'execute') < 12
         AND (SELECT COUNT(*) FROM executions matching
              WHERE matching.project_id = s.project_id
                AND matching.step_id = s.id
                AND matching.kind = 'execute'
                AND matching.generation = s.generation - 1) = 1
         AND EXISTS (
             SELECT 1 FROM executions terminal
             WHERE terminal.project_id = s.project_id
               AND terminal.step_id = s.id
               AND terminal.kind = 'execute'
               AND terminal.generation = s.generation - 1
               AND terminal.status IN ('cancelled', 'expired')
         )
         AND NOT EXISTS (
             SELECT 1 FROM executions newer
             WHERE newer.project_id = s.project_id
               AND newer.step_id = s.id
               AND newer.kind = 'execute'
               AND newer.generation >= s.generation
         )""",
)
V22_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V22_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


V23_SCHEMA_VERSION = 23
LATEST_SCHEMA_VERSION = V23_SCHEMA_VERSION
V23_SOURCE_ID = "rabbit:consecutive-step-failure-circuit-breaker:v23"
V23_MIGRATION_STATEMENTS = (
    "ALTER TABLE steps ADD COLUMN outcome TEXT CHECK(outcome IS NULL OR outcome = 'failed')",
    "ALTER TABLE steps ADD COLUMN failure_reason TEXT",
    "ALTER TABLE steps ADD COLUMN failure_count INTEGER CHECK(failure_count IS NULL OR failure_count >= 3)",
)
V23_MIGRATION_CHECKSUM = hashlib.sha256(
    "\n".join(statement.strip() for statement in V23_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


@dataclass(frozen=True)
class Migration:
    version: int
    source_id: str
    checksum: str
    executor_name: str


MIGRATIONS = (
    Migration(R1_SCHEMA_VERSION, R1_SOURCE_COMMIT, R1_MIGRATION_CHECKSUM, "_execute_r1_migration"),
    Migration(V2_SCHEMA_VERSION, V2_SOURCE_ID, V2_MIGRATION_CHECKSUM, "_execute_v2_migration"),
    Migration(V3_SCHEMA_VERSION, V3_SOURCE_ID, V3_MIGRATION_CHECKSUM, "_execute_v3_migration"),
    Migration(V4_SCHEMA_VERSION, V4_SOURCE_ID, V4_MIGRATION_CHECKSUM, "_execute_v4_migration"),
    Migration(V5_SCHEMA_VERSION, V5_SOURCE_ID, V5_MIGRATION_CHECKSUM, "_execute_v5_migration"),
    Migration(V6_SCHEMA_VERSION, V6_SOURCE_ID, V6_MIGRATION_CHECKSUM, "_execute_v6_migration"),
    Migration(V7_SCHEMA_VERSION, V7_SOURCE_ID, V7_MIGRATION_CHECKSUM, "_execute_v7_migration"),
    Migration(V8_SCHEMA_VERSION, V8_SOURCE_ID, V8_MIGRATION_CHECKSUM, "_execute_v8_migration"),
    Migration(V9_SCHEMA_VERSION, V9_SOURCE_ID, V9_MIGRATION_CHECKSUM, "_execute_v9_migration"),
    Migration(V10_SCHEMA_VERSION, V10_SOURCE_ID, V10_MIGRATION_CHECKSUM, "_execute_v10_migration"),
    Migration(V11_SCHEMA_VERSION, V11_SOURCE_ID, V11_MIGRATION_CHECKSUM, "_execute_v11_migration"),
    Migration(V12_SCHEMA_VERSION, V12_SOURCE_ID, V12_MIGRATION_CHECKSUM, "_execute_v12_migration"),
    Migration(V13_SCHEMA_VERSION, V13_SOURCE_ID, V13_MIGRATION_CHECKSUM, "_execute_v13_migration"),
    Migration(V14_SCHEMA_VERSION, V14_SOURCE_ID, V14_MIGRATION_CHECKSUM, "_execute_v14_migration"),
    Migration(V15_SCHEMA_VERSION, V15_SOURCE_ID, V15_MIGRATION_CHECKSUM, "_execute_v15_migration"),
    Migration(V16_SCHEMA_VERSION, V16_SOURCE_ID, V16_MIGRATION_CHECKSUM, "_execute_v16_migration"),
    Migration(V17_SCHEMA_VERSION, V17_SOURCE_ID, V17_MIGRATION_CHECKSUM, "_execute_v17_migration"),
    Migration(V18_SCHEMA_VERSION, V18_SOURCE_ID, V18_MIGRATION_CHECKSUM, "_execute_v18_migration"),
    Migration(V19_SCHEMA_VERSION, V19_SOURCE_ID, V19_MIGRATION_CHECKSUM, "_execute_v19_migration"),
    Migration(V20_SCHEMA_VERSION, V20_SOURCE_ID, V20_MIGRATION_CHECKSUM, "_execute_v20_migration"),
    Migration(V21_SCHEMA_VERSION, V21_SOURCE_ID, V21_MIGRATION_CHECKSUM, "_execute_v21_migration"),
    Migration(V22_SCHEMA_VERSION, V22_SOURCE_ID, V22_MIGRATION_CHECKSUM, "_execute_v22_migration"),
    Migration(V23_SCHEMA_VERSION, V23_SOURCE_ID, V23_MIGRATION_CHECKSUM, "_execute_v23_migration"),
)


class SchemaMigrationError(RuntimeError):
    pass


def _migration_rows(conn: sqlite3.Connection) -> list[sqlite3.Row] | None:
    table = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'"
    ).fetchone()
    if table is None:
        return None
    return conn.execute(
        "SELECT version, applied_at, source_commit, migration_checksum FROM schema_migrations ORDER BY version"
    ).fetchall()


def _verify_migration_prefix(
    rows: list[sqlite3.Row] | None, *, require_latest: bool
) -> int:
    if rows is None:
        if require_latest:
            raise SchemaMigrationError(
                f"database migration {LATEST_SCHEMA_VERSION} is pending; run `cairn migrate --db-path ...`"
            )
        return 0
    if not rows:
        raise SchemaMigrationError("database migration history is missing version 1")
    seen: set[int] = set()
    for row in rows:
        version = row["version"]
        if version in seen:
            raise SchemaMigrationError(f"database migration history contains duplicate version {version}")
        seen.add(version)
    if len(rows) > len(MIGRATIONS):
        raise SchemaMigrationError("database migration history contains unknown versions")

    for index, row in enumerate(rows):
        version = row["version"]
        expected = MIGRATIONS[index]
        if version != expected.version:
            raise SchemaMigrationError(
                f"database migration history has a gap or unknown version: expected {expected.version}, found {version}"
            )
        if row["source_commit"] != expected.source_id:
            raise SchemaMigrationError(
                f"database migration {version} source identifier does not match this build"
            )
        if row["migration_checksum"] != expected.checksum:
            raise SchemaMigrationError(
                f"database migration {version} checksum does not match this build"
            )

    if require_latest and len(rows) != len(MIGRATIONS):
        raise SchemaMigrationError(
            f"database migration {MIGRATIONS[len(rows)].version} is pending; "
            "run `cairn migrate --db-path ...`"
        )
    return len(rows)


def configure(path: Path) -> None:
    """Select a migrated database without changing its schema."""
    global _db_path
    if _db_path is not None:
        return
    if not path.is_file():
        raise SchemaMigrationError(
            f"database does not exist at {path}; run `cairn migrate --db-path ...`"
        )
    try:
        with sqlite3.connect(str(path)) as conn:
            conn.row_factory = sqlite3.Row
            _verify_migration_prefix(_migration_rows(conn), require_latest=True)
    except sqlite3.Error as exc:
        raise SchemaMigrationError(f"cannot verify database migration: {exc}") from exc
    _db_path = path


def _run_legacy_migrations() -> None:
    with get_conn() as conn:
        conn.executescript(SCHEMA)
        _ensure_settings_columns(conn)
        _ensure_project_columns(conn)
        _ensure_goal_columns(conn)
        _ensure_finding_columns(conn)
        _migrate_intents_to_steps(conn)
        _migrate_legacy_goal_facts(conn)
        _migrate_completion_steps(conn)
        _drop_legacy_intent_tables(conn)


def _execute_r1_migration(conn: sqlite3.Connection) -> None:
    for statement in R1_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v2_migration(conn: sqlite3.Connection) -> None:
    for statement in V2_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v3_migration(conn: sqlite3.Connection) -> None:
    for statement in V3_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v4_migration(conn: sqlite3.Connection) -> None:
    for statement in V4_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v5_migration(conn: sqlite3.Connection) -> None:
    for statement in V5_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v6_migration(conn: sqlite3.Connection) -> None:
    for statement in V6_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v7_migration(conn: sqlite3.Connection) -> None:
    for statement in V7_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v8_migration(conn: sqlite3.Connection) -> None:
    for statement in V8_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v9_migration(conn: sqlite3.Connection) -> None:
    from cairn.server.product_db import migrate_vulnerability_identity_material_v9

    migrate_vulnerability_identity_material_v9(conn)


def _execute_v10_migration(conn: sqlite3.Connection) -> None:
    invalid = conn.execute(
        "SELECT p.id FROM projects p WHERE "
        "typeof(p.event_seq) != 'integer' OR p.event_seq < 0 OR p.event_seq > ? OR "
        "p.event_seq != COALESCE((SELECT MAX(e.event_seq) FROM events e "
        "WHERE e.project_id = p.id), 0) OR EXISTS("
        "SELECT 1 FROM events e WHERE e.project_id = p.id AND ("
        "typeof(e.event_seq) != 'integer' OR e.event_seq < 1 OR e.event_seq > ?)) "
        "ORDER BY p.id LIMIT 1",
        (2**53 - 1, 2**53 - 1),
    ).fetchone()
    if invalid is not None:
        raise SchemaMigrationError(
            f"project {invalid['id']} has inconsistent event sequence history"
        )
    for statement in V10_MIGRATION_STATEMENTS[1:]:
        conn.execute(statement)


def _execute_v11_migration(conn: sqlite3.Connection) -> None:
    from cairn.server.heartbeat_authority import (
        decode_execution_heartbeat_storage, encode_decision_heartbeat_tip,
    )

    add_column, legacy_envelopes, store_split = V11_MIGRATION_STATEMENTS
    conn.execute(add_column)
    for row in conn.execute(legacy_envelopes):
        try:
            if type(row["envelope"]) is not bytes:
                raise ValueError("invalid envelope storage")
            snapshot, tip = decode_execution_heartbeat_storage(
                row["envelope"].decode("utf-8"), allow_legacy_snapshot=True,
            )
            if (
                snapshot is None or tip is None or len(snapshot) > 8 * 1024 * 1024
                or hashlib.sha256(snapshot).hexdigest() != row["input_snapshot_sha256"]
            ):
                raise ValueError("invalid embedded snapshot commitment")
            tip_json = encode_decision_heartbeat_tip(tip)
        except (RecursionError, TypeError, UnicodeError, ValueError) as exc:
            raise SchemaMigrationError(
                f"invalid Decision heartbeat envelope in execution row {row['execution_rowid']}"
            ) from exc
        updated = conn.execute(store_split, (snapshot.decode("utf-8"), tip_json, row["execution_rowid"]))
        if updated.rowcount != 1 or conn.execute(
            "SELECT 1 FROM executions WHERE rowid = ? AND typeof(input_snapshot_json) = 'text' "
            "AND CAST(input_snapshot_json AS BLOB) = ? AND decision_heartbeat_tip_json = ? "
            "AND typeof(input_snapshot_sha256) = 'text' AND input_snapshot_sha256 = ?",
            (row["execution_rowid"], snapshot, tip_json, row["input_snapshot_sha256"]),
        ).fetchone() is None:
            raise SchemaMigrationError("Decision heartbeat envelope was not migrated")


def _execute_v12_migration(conn: sqlite3.Connection) -> None:
    for statement in V12_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v13_migration(conn: sqlite3.Connection) -> None:
    for statement in V13_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v14_migration(conn: sqlite3.Connection) -> None:
    for statement in V14_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v15_migration(conn: sqlite3.Connection) -> None:
    for statement in V15_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v16_migration(conn: sqlite3.Connection) -> None:
    for statement in V16_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v17_migration(conn: sqlite3.Connection) -> None:
    for statement in V17_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v18_migration(conn: sqlite3.Connection) -> None:
    for statement in V18_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v19_migration(conn: sqlite3.Connection) -> None:
    for statement in V19_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v20_migration(conn: sqlite3.Connection) -> None:
    for statement in V20_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v21_migration(conn: sqlite3.Connection) -> None:
    for statement in V21_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v22_migration(conn: sqlite3.Connection) -> None:
    for statement in V22_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _execute_v23_migration(conn: sqlite3.Connection) -> None:
    for statement in V23_MIGRATION_STATEMENTS:
        conn.execute(statement)


def _apply_migration(path: Path, migration: Migration) -> None:
    conn = sqlite3.connect(str(path), isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        conn.execute("BEGIN IMMEDIATE")
        prefix = _migration_rows(conn)
        applied_count = _verify_migration_prefix(prefix, require_latest=False)
        if applied_count != migration.version - 1:
            raise SchemaMigrationError(
                f"cannot apply migration {migration.version} after version {applied_count}"
            )
        globals()[migration.executor_name](conn)
        entry = (
            migration.version, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            migration.source_id, migration.checksum,
        )
        conn.execute(
            "INSERT INTO schema_migrations (version, applied_at, source_commit, migration_checksum) "
            "VALUES (?, ?, ?, ?)", entry,
        )
        history = _migration_rows(conn)
        if not history or history[:-1] != (prefix or []) or tuple(history[-1]) != entry:
            raise SchemaMigrationError(f"migration {migration.version} history was not recorded exactly")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def migrate(path: Path) -> bool:
    """Apply each pending migration explicitly and in version order."""
    global _db_path
    path = path.expanduser()
    if _db_path is not None and _db_path != path:
        raise SchemaMigrationError(f"database is already configured at {_db_path}")
    path.parent.mkdir(parents=True, exist_ok=True)

    applied_count = 0
    if path.exists():
        try:
            with sqlite3.connect(str(path)) as conn:
                conn.row_factory = sqlite3.Row
                applied_count = _verify_migration_prefix(
                    _migration_rows(conn), require_latest=False
                )
        except sqlite3.Error as exc:
            raise SchemaMigrationError(f"cannot inspect database migration: {exc}") from exc

    _db_path = path
    try:
        if applied_count == 0:
            _run_legacy_migrations()
            from cairn.server import auth_db, product_db

            auth_db.configure_auth_db()
            product_db.configure_product_db()
        for migration in MIGRATIONS[applied_count:]:
            _apply_migration(path, migration)
    except Exception:
        _db_path = None
        raise
    return applied_count < len(MIGRATIONS)


def _ensure_settings_columns(conn: sqlite3.Connection) -> None:
    existing = {row["name"] for row in conn.execute("PRAGMA table_info(settings)")}
    for name, ddl in SETTINGS_ADDITIONAL_COLUMNS.items():
        if name not in existing:
            conn.execute(f"ALTER TABLE settings ADD COLUMN {name} {ddl}")

    # Preserve customized legacy values on the first Cairn-Y migration.  The
    # old columns remain only so an older binary can still open a backup.
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(settings)")}
    if "intent_timeout" in columns:
        conn.execute(
            "UPDATE settings SET step_timeout = intent_timeout "
            "WHERE step_timeout = 15 AND intent_timeout != 15"
        )
    if "reason_timeout" in columns:
        conn.execute(
            "UPDATE settings SET decide_timeout = reason_timeout "
            "WHERE decide_timeout = 15 AND reason_timeout != 15"
        )


def _ensure_project_columns(conn: sqlite3.Connection) -> None:
    """Add missing columns from older schema versions."""
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(projects)")}

    # Add bootstrap_enabled if missing
    if "bootstrap_enabled" not in columns:
        conn.execute("ALTER TABLE projects ADD COLUMN bootstrap_enabled INTEGER NOT NULL DEFAULT 1")
        if "bootstrap_mode" in columns:
            conn.execute(
                "UPDATE projects SET bootstrap_enabled = CASE WHEN bootstrap_mode = 'disabled' THEN 0 ELSE 1 END"
            )

    # Migrate reason_* columns to decide_* if they exist
    decide_columns = {
        "decide_worker": "TEXT",
        "decide_trigger": "TEXT",
        "decide_started_at": "TEXT",
        "decide_last_heartbeat_at": "TEXT",
    }
    for name, sql_type in decide_columns.items():
        if name not in columns:
            conn.execute(f"ALTER TABLE projects ADD COLUMN {name} {sql_type}")
    if "reason_worker" in columns:
        conn.execute(
            "UPDATE projects SET "
            "decide_worker = COALESCE(decide_worker, reason_worker), "
            "decide_trigger = COALESCE(decide_trigger, reason_trigger), "
            "decide_started_at = COALESCE(decide_started_at, reason_started_at), "
            "decide_last_heartbeat_at = COALESCE(decide_last_heartbeat_at, reason_last_heartbeat_at)"
        )


def _ensure_goal_columns(conn: sqlite3.Connection) -> None:
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(goals)")}
    if "completion_description" not in columns:
        conn.execute("ALTER TABLE goals ADD COLUMN completion_description TEXT")
    if "completed_by" not in columns:
        conn.execute("ALTER TABLE goals ADD COLUMN completed_by TEXT")


def _ensure_finding_columns(conn: sqlite3.Connection) -> None:
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(findings)")}
    if "kind" not in columns:
        conn.execute("ALTER TABLE findings ADD COLUMN kind TEXT NOT NULL DEFAULT 'finding'")
    if "data_json" not in columns:
        conn.execute("ALTER TABLE findings ADD COLUMN data_json TEXT NOT NULL DEFAULT '{}'")


def _migrate_intents_to_steps(conn: sqlite3.Connection) -> None:
    """Migrate the legacy Intent tables after the new schema is created.

    ``SCHEMA`` creates ``steps`` before this function runs, so checking only
    whether the table exists would make every legacy migration a no-op.  An
    empty steps table is the state produced by ``SCHEMA`` on a legacy database;
    a non-empty one means the migration has already been applied.
    """
    tables = {
        row["name"] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    if "intents" not in tables:
        return

    conn.execute("""\
        CREATE TABLE IF NOT EXISTS steps (
            id TEXT NOT NULL,
            project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
            to_fact_id TEXT,
            description TEXT NOT NULL,
            goal_id TEXT,
            priority INTEGER NOT NULL DEFAULT 0,
            creator TEXT NOT NULL,
            worker TEXT,
            last_heartbeat_at TEXT,
            created_at TEXT NOT NULL,
            concluded_at TEXT,
            abandoned INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (id, project_id)
        )
    """)
    conn.execute("""\
        CREATE TABLE IF NOT EXISTS step_sources (
            step_id TEXT NOT NULL,
            project_id TEXT NOT NULL,
            fact_id TEXT NOT NULL,
            PRIMARY KEY (step_id, project_id, fact_id),
            FOREIGN KEY (step_id, project_id) REFERENCES steps(id, project_id) ON DELETE CASCADE
        )
    """)

    # Copy data.  ``INSERT OR IGNORE`` makes the migration idempotent and also
    # repairs a partially migrated database instead of treating any existing
    # row as proof that all legacy rows were copied.
    conn.execute("""\
        INSERT OR IGNORE INTO steps (id, project_id, to_fact_id, description, goal_id, priority,
                                     creator, worker, last_heartbeat_at, created_at, concluded_at, abandoned)
        SELECT i.id, i.project_id, i.to_fact_id, i.description, NULL, 0,
               i.creator, i.worker, i.last_heartbeat_at, i.created_at, i.concluded_at, 0
        FROM intents i
        JOIN projects p ON p.id = i.project_id
        WHERE i.to_fact_id IS NULL OR i.to_fact_id != 'goal'
    """)
    if "intent_sources" in tables:
        conn.execute("""\
            INSERT OR IGNORE INTO step_sources (step_id, project_id, fact_id)
            SELECT src.intent_id, src.project_id, src.fact_id
            FROM intent_sources src
            JOIN steps s ON s.id = src.intent_id AND s.project_id = src.project_id
            JOIN intents i ON i.id = src.intent_id AND i.project_id = src.project_id
            WHERE i.to_fact_id IS NULL OR i.to_fact_id != 'goal'
        """)


def _migrate_legacy_goal_facts(conn: sqlite3.Connection) -> None:
    """Turn Cairn's special ``goal`` Fact and completion Intent into FGS Goal state."""
    legacy_goals = conn.execute(
        "SELECT f.project_id, f.description, p.status, p.created_at "
        "FROM facts f JOIN projects p ON p.id = f.project_id WHERE f.id = 'goal'"
    ).fetchall()
    if not legacy_goals:
        return

    for legacy in legacy_goals:
        project_id = legacy["project_id"]
        existing = conn.execute(
            "SELECT id FROM goals WHERE project_id = ? AND parent_goal_id IS NULL ORDER BY created_at LIMIT 1",
            (project_id,),
        ).fetchone()
        goal_id = existing["id"] if existing is not None else "g001"
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        completion = None
        if "intents" in tables:
            completion = conn.execute(
                "SELECT * FROM intents WHERE project_id = ? AND to_fact_id = 'goal' ORDER BY concluded_at LIMIT 1",
                (project_id,),
            ).fetchone()
        completed_at = completion["concluded_at"] if completion is not None else None
        completed_by = completion["worker"] if completion is not None else None
        completion_description = completion["description"] if completion is not None else None
        status = "completed" if legacy["status"] == "completed" or completion is not None else "active"
        if existing is None:
            conn.execute(
                "INSERT INTO goals (id, project_id, description, parent_goal_id, status, priority, created_at, "
                "completed_at, completion_description, completed_by) "
                "VALUES (?, ?, ?, NULL, ?, 0, ?, ?, ?, ?)",
                (goal_id, project_id, legacy["description"], status, legacy["created_at"],
                 completed_at, completion_description, completed_by),
            )
        if completion is not None and "intent_sources" in tables:
            rows = conn.execute(
                "SELECT fact_id FROM intent_sources WHERE intent_id = ? AND project_id = ?",
                (completion["id"], project_id),
            ).fetchall()
            for row in rows:
                conn.execute(
                    "INSERT OR IGNORE INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, ?)",
                    (goal_id, project_id, row["fact_id"]),
                )
        conn.execute("DELETE FROM facts WHERE id = 'goal' AND project_id = ?", (project_id,))
        conn.execute(
            "INSERT INTO scoped_counters (project_id, kind, value) VALUES (?, 'goal', 1) "
            "ON CONFLICT(project_id, kind) DO UPDATE SET value = MAX(value, 1)",
            (project_id,),
        )


def _migrate_completion_steps(conn: sqlite3.Connection) -> None:
    """Remove early Cairn-Y synthetic completion Steps and retain their Goal evidence."""
    rows = conn.execute(
        "SELECT * FROM steps WHERE goal_id IS NOT NULL AND to_fact_id IS NULL "
        "AND concluded_at IS NOT NULL AND abandoned = 0"
    ).fetchall()
    for step in rows:
        goal = conn.execute(
            "SELECT 1 FROM goals WHERE id = ? AND project_id = ? AND status = 'completed'",
            (step["goal_id"], step["project_id"]),
        ).fetchone()
        if goal is None:
            continue
        sources = conn.execute(
            "SELECT fact_id FROM step_sources WHERE step_id = ? AND project_id = ?",
            (step["id"], step["project_id"]),
        ).fetchall()
        for source in sources:
            conn.execute(
                "INSERT OR IGNORE INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, ?)",
                (step["goal_id"], step["project_id"], source["fact_id"]),
            )
        conn.execute(
            "UPDATE goals SET completion_description = COALESCE(completion_description, ?), "
            "completed_by = COALESCE(completed_by, ?) WHERE id = ? AND project_id = ?",
            (step["description"], step["worker"] or step["creator"], step["goal_id"], step["project_id"]),
        )
        conn.execute("DELETE FROM steps WHERE id = ? AND project_id = ?", (step["id"], step["project_id"]))


def _drop_legacy_intent_tables(conn: sqlite3.Connection) -> None:
    """Remove the migrated Cairn state tables so Steps stay authoritative."""
    conn.execute("DROP TABLE IF EXISTS intent_sources")
    conn.execute("DROP TABLE IF EXISTS intents")


@contextmanager
def get_conn() -> Generator[sqlite3.Connection, None, None]:
    assert _db_path is not None
    conn = sqlite3.connect(str(_db_path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
