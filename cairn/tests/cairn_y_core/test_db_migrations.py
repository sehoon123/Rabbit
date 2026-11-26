from __future__ import annotations

import sqlite3

import pytest

from cairn.server import db


def test_migrate_adds_bootstrap_enabled_to_legacy_projects_table(tmp_path, monkeypatch) -> None:
    path = tmp_path / "legacy.db"
    with sqlite3.connect(path) as conn:
        conn.execute(
            """
            CREATE TABLE projects (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL,
                reason_worker TEXT,
                reason_trigger TEXT,
                reason_started_at TEXT,
                reason_last_heartbeat_at TEXT
            )
            """
        )
        conn.execute(
            "INSERT INTO projects (id, title, created_at) VALUES ('proj_001', 'legacy', '2026-01-01T00:00:00Z')"
        )

    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)

    with db.get_conn() as conn:
        row = conn.execute("SELECT bootstrap_enabled FROM projects WHERE id = 'proj_001'").fetchone()
    assert row["bootstrap_enabled"] == 1


def test_migrate_maps_disabled_bootstrap_mode_to_false(tmp_path, monkeypatch) -> None:
    path = tmp_path / "intermediate.db"
    with sqlite3.connect(path) as conn:
        conn.execute(
            """
            CREATE TABLE projects (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'active',
                bootstrap_mode TEXT NOT NULL DEFAULT 'auto',
                created_at TEXT NOT NULL,
                reason_worker TEXT,
                reason_trigger TEXT,
                reason_started_at TEXT,
                reason_last_heartbeat_at TEXT
            )
            """
        )
        conn.execute(
            "INSERT INTO projects (id, title, bootstrap_mode, created_at) VALUES ('proj_001', 'disabled', 'disabled', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO projects (id, title, bootstrap_mode, created_at) VALUES ('proj_002', 'enabled', 'enabled', '2026-01-01T00:00:00Z')"
        )

    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)

    with db.get_conn() as conn:
        rows = conn.execute("SELECT id, bootstrap_enabled FROM projects ORDER BY id").fetchall()
    assert [(row["id"], row["bootstrap_enabled"]) for row in rows] == [
        ("proj_001", 0),
        ("proj_002", 1),
    ]


def test_migrate_converts_legacy_intents_after_new_schema_creation(tmp_path, monkeypatch) -> None:
    path = tmp_path / "legacy-intents.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(
            """
            CREATE TABLE projects (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL,
                reason_worker TEXT,
                reason_trigger TEXT,
                reason_started_at TEXT,
                reason_last_heartbeat_at TEXT
            );
            CREATE TABLE facts (
                id TEXT NOT NULL,
                project_id TEXT NOT NULL,
                description TEXT NOT NULL,
                PRIMARY KEY (id, project_id)
            );
            CREATE TABLE intents (
                id TEXT NOT NULL,
                project_id TEXT NOT NULL,
                to_fact_id TEXT,
                description TEXT NOT NULL,
                creator TEXT NOT NULL,
                worker TEXT,
                last_heartbeat_at TEXT,
                created_at TEXT NOT NULL,
                concluded_at TEXT,
                PRIMARY KEY (id, project_id)
            );
            CREATE TABLE intent_sources (
                intent_id TEXT NOT NULL,
                project_id TEXT NOT NULL,
                fact_id TEXT NOT NULL,
                PRIMARY KEY (intent_id, project_id, fact_id)
            );
            CREATE TABLE hints (
                id TEXT NOT NULL,
                project_id TEXT NOT NULL,
                content TEXT NOT NULL,
                creator TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (id, project_id)
            );
            CREATE TABLE counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE settings (intent_timeout INTEGER NOT NULL, reason_timeout INTEGER NOT NULL);
            INSERT INTO projects (id, title, created_at) VALUES ('proj_001', 'legacy', '2026-01-01T00:00:00Z');
            INSERT INTO intents (id, project_id, description, creator, created_at)
                VALUES ('i001', 'proj_001', 'legacy step', 'reasoner', '2026-01-01T00:00:01Z');
            INSERT INTO intent_sources (intent_id, project_id, fact_id)
                VALUES ('i001', 'proj_001', 'origin');
            INSERT INTO intents (id, project_id, description, creator, created_at)
                VALUES ('i_orphan', 'missing_project', 'stale step', 'reasoner', '2026-01-01T00:00:02Z');
            INSERT INTO intent_sources (intent_id, project_id, fact_id)
                VALUES ('i_orphan', 'missing_project', 'origin');
            """
        )

    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)

    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT id, project_id, description FROM steps WHERE id = 'i001'"
        ).fetchone()
        source = conn.execute(
            "SELECT step_id, project_id, fact_id FROM step_sources WHERE step_id = 'i001'"
        ).fetchone()
        orphan_step = conn.execute("SELECT 1 FROM steps WHERE id = 'i_orphan'").fetchone()
        orphan_source = conn.execute("SELECT 1 FROM step_sources WHERE step_id = 'i_orphan'").fetchone()
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
    assert tuple(step) == ("i001", "proj_001", "legacy step")
    assert tuple(source) == ("i001", "proj_001", "origin")
    assert orphan_step is None
    assert orphan_source is None
    assert "intents" not in tables
    assert "intent_sources" not in tables


def test_migrate_converts_legacy_goal_fact_and_completion_intent(tmp_path, monkeypatch) -> None:
    path = tmp_path / "legacy-completed.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(
            """
            CREATE TABLE projects (
                id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL,
                bootstrap_enabled INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL,
                reason_worker TEXT, reason_trigger TEXT, reason_started_at TEXT, reason_last_heartbeat_at TEXT
            );
            CREATE TABLE facts (id TEXT NOT NULL, project_id TEXT NOT NULL, description TEXT NOT NULL,
                                PRIMARY KEY (id, project_id));
            CREATE TABLE intents (
                id TEXT NOT NULL, project_id TEXT NOT NULL, to_fact_id TEXT, description TEXT NOT NULL,
                creator TEXT NOT NULL, worker TEXT, last_heartbeat_at TEXT, created_at TEXT NOT NULL,
                concluded_at TEXT, PRIMARY KEY (id, project_id)
            );
            CREATE TABLE intent_sources (
                intent_id TEXT NOT NULL, project_id TEXT NOT NULL, fact_id TEXT NOT NULL,
                PRIMARY KEY (intent_id, project_id, fact_id)
            );
            CREATE TABLE settings (intent_timeout INTEGER NOT NULL, reason_timeout INTEGER NOT NULL);
            CREATE TABLE counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE scoped_counters (project_id TEXT NOT NULL, kind TEXT NOT NULL, value INTEGER NOT NULL,
                                          PRIMARY KEY (project_id, kind));
            INSERT INTO projects VALUES ('proj_001', 'legacy', 'completed', 1, '2026-01-01T00:00:00Z',
                                         NULL, NULL, NULL, NULL);
            INSERT INTO facts VALUES ('origin', 'proj_001', 'start');
            INSERT INTO facts VALUES ('goal', 'proj_001', 'recover flag');
            INSERT INTO facts VALUES ('f001', 'proj_001', 'flag{ok}');
            INSERT INTO intents VALUES ('i001', 'proj_001', 'goal', 'flag proves completion', 'reasoner',
                                        'reasoner', '2026-01-01T00:01:00Z', '2026-01-01T00:01:00Z',
                                        '2026-01-01T00:01:00Z');
            INSERT INTO intent_sources VALUES ('i001', 'proj_001', 'f001');
            """
        )

    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)

    with db.get_conn() as conn:
        goal = conn.execute("SELECT * FROM goals WHERE project_id = 'proj_001'").fetchone()
        source = conn.execute("SELECT * FROM goal_sources WHERE project_id = 'proj_001'").fetchone()
        facts = conn.execute("SELECT id FROM facts WHERE project_id = 'proj_001' ORDER BY id").fetchall()
        steps = conn.execute("SELECT id FROM steps WHERE project_id = 'proj_001'").fetchall()
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }

    assert goal["id"] == "g001"
    assert goal["description"] == "recover flag"
    assert goal["status"] == "completed"
    assert goal["completion_description"] == "flag proves completion"
    assert goal["completed_by"] == "reasoner"
    assert source["fact_id"] == "f001"
    assert [row["id"] for row in facts] == ["f001", "origin"]
    assert steps == []
    assert "intents" not in tables
    assert "intent_sources" not in tables


def test_r1_migration_records_pinned_identity_and_reapply_is_noop(tmp_path, monkeypatch) -> None:
    path = tmp_path / "r1.db"
    monkeypatch.setattr(db, "_db_path", None)

    assert db.migrate(path) is True
    with db.get_conn() as conn:
        first = conn.execute("SELECT * FROM schema_migrations").fetchone()
        schema_before = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type IN ('table', 'index') ORDER BY name"
        ).fetchall()
        columns = {
            table: {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
            for table in ("projects", "steps", "facts", "findings")
        }

    assert {"schema_migrations", "executions", "events", "receipts", "artifacts", "fact_artifacts"} <= {
        row["name"] for row in schema_before
    }
    assert {"protocol_mode", "project_epoch", "knowledge_revision", "planning_revision", "event_seq"} <= columns["projects"]
    assert {"generation", "active_execution_id", "reconciliation_required"} <= columns["steps"]
    assert {"producer_step_id", "producer_execution_id", "kind", "created_at"} <= columns["facts"]
    assert {"verification_status", "verification_basis", "latest_verification_event_seq"} <= columns["findings"]
    assert dict(first) == {
        "version": db.R1_SCHEMA_VERSION,
        "applied_at": first["applied_at"],
        "source_commit": "bbb66eb8197fb667089509463a3a523abc9b15aa",
        "migration_checksum": db.R1_MIGRATION_CHECKSUM,
    }
    assert len(first["migration_checksum"]) == 64
    assert db.migrate(path) is False

    with db.get_conn() as conn:
        second = conn.execute("SELECT * FROM schema_migrations").fetchone()
        schema_after = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type IN ('table', 'index') ORDER BY name"
        ).fetchall()
    assert dict(second) == dict(first)
    assert [tuple(row) for row in schema_after] == [tuple(row) for row in schema_before]


def test_r1_checksum_mismatch_fails_closed(tmp_path, monkeypatch) -> None:
    path = tmp_path / "checksum.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE schema_migrations SET migration_checksum = ?", ("0" * 64,))

    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="checksum"):
        db.migrate(path)

    with sqlite3.connect(path) as conn:
        row = conn.execute("SELECT migration_checksum FROM schema_migrations").fetchone()
    assert row == ("0" * 64,)


def test_r1_failure_rolls_back_all_r1_schema_and_version_row(tmp_path, monkeypatch) -> None:
    path = tmp_path / "rollback.db"
    monkeypatch.setattr(db, "_db_path", None)

    def fail_mid_migration(conn: sqlite3.Connection) -> None:
        for statement in db.R1_MIGRATION_STATEMENTS[:6]:
            conn.execute(statement)
        raise RuntimeError("injected R1 failure")

    monkeypatch.setattr(db, "_execute_r1_migration", fail_mid_migration)
    with pytest.raises(RuntimeError, match="injected R1 failure"):
        db.migrate(path)

    with sqlite3.connect(path) as conn:
        project_columns = {row[1] for row in conn.execute("PRAGMA table_info(projects)")}
        tables = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
    assert "protocol_mode" not in project_columns
    assert "schema_migrations" not in tables
    assert "executions" not in tables


def _seed_r1_legacy_database(path) -> None:
    with sqlite3.connect(path) as conn:
        conn.executescript(db.SCHEMA)
        conn.execute(
            "INSERT INTO projects (id, title, status, bootstrap_enabled, created_at, decide_worker, "
            "decide_trigger, decide_started_at, decide_last_heartbeat_at) "
            "VALUES ('proj_009', 'preserved', 'active', 1, '2026-01-01T00:00:00Z', "
            "'decider', 'new-fact', '2026-01-01T00:00:01Z', '2026-01-01T00:00:02Z')"
        )
        conn.execute(
            "INSERT INTO facts (id, project_id, description) "
            "VALUES ('origin', 'proj_009', 'keep this content')"
        )
        conn.execute(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at) "
            "VALUES ('g007', 'proj_009', 'keep this goal', 'active', 0, '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO steps (id, project_id, description, goal_id, creator, worker, "
            "last_heartbeat_at, created_at) VALUES ('s005', 'proj_009', 'keep this step', "
            "'g007', 'decider', 'executor', '2026-01-01T00:00:03Z', '2026-01-01T00:00:02Z')"
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) "
            "VALUES ('s005', 'proj_009', 'origin')"
        )
        conn.execute(
            "INSERT INTO findings (id, project_id, title, description, severity, kind, data_json, fact_id, created_at) "
            "VALUES ('v004', 'proj_009', 'keep finding', 'keep details', 'high', "
            "'vulnerability', '{\"reference\":\"keep\"}', 'origin', '2026-01-01T00:00:04Z')"
        )
        conn.executescript(
            """
            CREATE TABLE vulnerabilities (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
                fact_id TEXT NOT NULL,
                finding_id TEXT,
                title TEXT NOT NULL,
                description TEXT NOT NULL,
                severity TEXT NOT NULL CHECK(severity IN ('critical', 'high', 'medium', 'low')),
                discovered_at TEXT NOT NULL,
                source_intent_id TEXT,
                source_intent_description TEXT,
                source_worker TEXT,
                source_fact_ids_json TEXT NOT NULL DEFAULT '[]',
                evidence_json TEXT NOT NULL DEFAULT '[]',
                proof_packets_json TEXT NOT NULL DEFAULT '[]',
                process_json TEXT NOT NULL DEFAULT '[]',
                status TEXT NOT NULL DEFAULT 'confirmed' CHECK(status IN ('confirmed', 'ignored')),
                UNIQUE(project_id, finding_id)
            );
            INSERT INTO vulnerabilities
                (id, project_id, fact_id, finding_id, title, description, severity, discovered_at, status)
            VALUES ('product-v004', 'proj_009', 'origin', 'v004', 'keep finding', 'keep details',
                    'high', '2026-01-01T00:00:04Z', 'confirmed');
            """
        )


def test_r1_migration_preserves_graph_and_quarantines_legacy_state(tmp_path, monkeypatch) -> None:
    path = tmp_path / "legacy-r1.db"
    _seed_r1_legacy_database(path)
    monkeypatch.setattr(db, "_db_path", None)

    db.migrate(path)

    with db.get_conn() as conn:
        project = conn.execute("SELECT * FROM projects WHERE id = 'proj_009'").fetchone()
        fact = conn.execute("SELECT id, description FROM facts WHERE project_id = 'proj_009'").fetchone()
        goal = conn.execute("SELECT id, description FROM goals WHERE project_id = 'proj_009'").fetchone()
        step = conn.execute("SELECT * FROM steps WHERE project_id = 'proj_009'").fetchone()
        source = conn.execute("SELECT * FROM step_sources WHERE project_id = 'proj_009'").fetchone()
        finding = conn.execute("SELECT * FROM findings WHERE project_id = 'proj_009'").fetchone()
        review = conn.execute(
            "SELECT status FROM vulnerabilities WHERE project_id = 'proj_009' AND finding_id = 'v004'"
        ).fetchone()
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
        foreign_keys = conn.execute("PRAGMA foreign_key_check").fetchall()

    assert (project["id"], project["title"], project["protocol_mode"], project["status"]) == (
        "proj_009", "preserved", "legacy", "stopped"
    )
    assert project["decide_worker"] is None
    assert project["decide_trigger"] is None
    assert project["decide_started_at"] is None
    assert project["decide_last_heartbeat_at"] is None
    assert tuple(fact) == ("origin", "keep this content")
    assert tuple(goal) == ("g007", "keep this goal")
    assert (step["id"], step["description"], step["goal_id"]) == (
        "s005", "keep this step", "g007"
    )
    assert step["worker"] is None
    assert step["last_heartbeat_at"] is None
    assert tuple(source) == ("s005", "proj_009", "origin")
    assert (finding["id"], finding["data_json"]) == (
        "v004", '{"reference":"keep"}'
    )
    assert (finding["verification_status"], finding["verification_basis"]) == (
        "candidate", "legacy_import"
    )
    assert review["status"] == "confirmed"
    assert integrity == "ok"
    assert foreign_keys == []


def test_startup_rejects_pending_migration_without_schema_changes(tmp_path, monkeypatch) -> None:
    path = tmp_path / "pending.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE marker (value TEXT)")
        before = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'table' ORDER BY name"
        ).fetchall()

    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="pending"):
        db.configure(path)

    with sqlite3.connect(path) as conn:
        after = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'table' ORDER BY name"
        ).fetchall()
    assert after == before
