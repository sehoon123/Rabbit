from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid

import pytest

from cairn.server import automation, db
from cairn.server.finding_projection import sync_project_findings
from cairn.server.models import DecideClaimRequest, HeartbeatRequest
from cairn.server.project_review import (
    ElapsedProgressTrip, ReconciliationBasis, charge_fresh_claim, record_no_verified_progress_hold, record_review_hold,
)
from conftest import (
    rewind_v12_test_fact_schema,
    rewind_v13_test_step_schema,
    rewind_v14_test_project_review_schema,
    rewind_v16_test_project_review_membership,
    rewind_v17_test_project_review_operator_commands,
    rewind_v18_test_project_review_context_capacity,
    rewind_v19_test_project_review_storage_high_water,
    rewind_v21_test_project_review_closed_retraction,
)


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


def test_fresh_migration_records_ordered_v1_through_v23_and_reapply_is_noop(tmp_path, monkeypatch) -> None:
    assert db.V13_SCHEMA_VERSION == 13
    assert db.V14_SCHEMA_VERSION == 14
    assert db.V15_SCHEMA_VERSION == 15
    assert db.V16_SCHEMA_VERSION == 16
    assert db.V17_SCHEMA_VERSION == 17
    assert db.V18_SCHEMA_VERSION == 18
    assert db.V19_SCHEMA_VERSION == 19
    assert db.V20_SCHEMA_VERSION == 20
    assert db.V21_SCHEMA_VERSION == 21
    assert db.V22_SCHEMA_VERSION == 22
    assert db.V23_SCHEMA_VERSION == db.LATEST_SCHEMA_VERSION == 23
    assert db.R1_MIGRATION_CHECKSUM == (
        "da05d92a4f2c35b101f71ee0696029f884ccc6fe5b99372580f7a45fbd672f6a"
    )
    assert db.V2_SOURCE_ID == "rabbit:s2:fact-sources:v2"
    assert db.V2_MIGRATION_CHECKSUM == (
        "50517195115e2d49ef89296f63e72a7b96d08b1072a11f22311ad26150d18ee3"
    )
    assert db.V3_SOURCE_ID == "rabbit:evidence-conditions:v3"
    assert db.V3_MIGRATION_CHECKSUM == (
        "44174f187cb122016ca4c7859ab02c69ec8deee844e4fe36f1392454594cc599"
    )
    assert db.V4_SOURCE_ID == "rabbit:evidence-relations:v4"
    assert db.V4_MIGRATION_CHECKSUM == (
        "9653a6af3dda4384d96360db0f27894fa68f76937cc4dcb86f339afcc395822e"
    )
    assert db.V5_SOURCE_ID == "rabbit:model-conflict-candidate-storage-guard:v5"
    assert len(db.V5_MIGRATION_STATEMENTS) == 13
    assert db.V5_MIGRATION_CHECKSUM == (
        "d3ff9f1cd56a637ad84ddbd0cbaaba18940dea766ecfd0c312726ff0f507598f"
    )
    assert db.V6_SOURCE_ID == "rabbit:model-terminal-events-by-execution:v6"
    assert len(db.V6_MIGRATION_STATEMENTS) == 1
    assert db.V6_MIGRATION_CHECKSUM == (
        "8f079824501c2436bc6e9740a08db0caa35f5dcd3b50798bc0b157bb3d9b978a"
    )
    assert db.V7_SOURCE_ID == "rabbit:model-conflict-children-by-execution:v7"
    assert len(db.V7_MIGRATION_STATEMENTS) == 1
    assert db.V7_MIGRATION_CHECKSUM == (
        "5e03cb5a7a5a62d2d3012ec1a0004057b8b798cedc76cd19222799d07f122835"
    )
    assert db.V8_SOURCE_ID == "rabbit:events-by-execution:v8"
    assert len(db.V8_MIGRATION_STATEMENTS) == 1
    assert db.V8_MIGRATION_CHECKSUM == (
        "bc652afee206a98f7392dc9b8ba90b472ac58e7aeb4b4b6fc220c2eba252a5e3"
    )
    assert db.V9_SOURCE_ID == "rabbit:vulnerability-public-identity:v9"
    assert len(db.V9_MIGRATION_STATEMENTS) == 1
    assert db.V9_MIGRATION_CHECKSUM == (
        "64e06ae4b08590342b1c1c94ba206d3f9c2abd968650e2707c8f1d74a74c6896"
    )
    assert db.V10_SOURCE_ID == "rabbit:authority-commitment-event-cutover:v10"
    assert len(db.V10_MIGRATION_STATEMENTS) == 5
    assert db.V10_MIGRATION_CHECKSUM == (
        "5a93779537dc87ea683d98e55f95096edfeb16db371ca8da2b776cf81275160d"
    )
    assert db.V11_SOURCE_ID == "rabbit:decision-heartbeat-tip:v11"
    assert db.V11_MIGRATION_CHECKSUM == (
        "d0394725bc20bdab6bf19dfbe75a61b8c8f987127b61bdeb1b4a99f529151d14"
    )
    assert db.V12_SOURCE_ID == "rabbit:fact-test-record:v12"
    assert db.V12_MIGRATION_CHECKSUM == (
        "fda99bb55c37ec694e904d21348ebcb1c34d7f5f4cafc5910e7d9378fb53bcbb"
    )
    assert db.V13_SOURCE_ID == "rabbit:step-test-identity:v13"
    assert db.V13_MIGRATION_CHECKSUM == (
        "f2f6f8d6015f9b991a47610a8872541eb5ad51982c2c6612aacf4cd00219d9d2"
    )
    assert db.V14_SOURCE_ID == "rabbit:project-review-overlay:v14"
    assert len(db.V14_MIGRATION_STATEMENTS) == 12
    assert db.V14_MIGRATION_CHECKSUM == (
        "70f7863e65b6edb713386948f596620922af62537f345d14bbd0ec6fb323ec90"
    )
    assert db.V15_SOURCE_ID == "rabbit:project-review-ledger:v15"
    assert len(db.V15_MIGRATION_STATEMENTS) == 17
    assert db.V15_MIGRATION_CHECKSUM == (
        "add50e3bd86ac4b972a562d9c97824d5dcc38c7876e555d0cd1c1e16e864faf9"
    )
    assert db.V16_SOURCE_ID == "rabbit:project-review-membership:v16"
    assert len(db.V16_MIGRATION_STATEMENTS) == 5
    assert db.V16_MIGRATION_CHECKSUM == (
        "a30f0611d959f820fd8b2cc01c2c1061cc4747f7d758837c4a5a4070b632a169"
    )
    assert db.V17_SOURCE_ID == "rabbit:project-review-operator-commands:v17"
    assert len(db.V17_MIGRATION_STATEMENTS) == 2
    assert db.V17_MIGRATION_CHECKSUM == (
        "af99fb069e92684ebfc371719c1162b7bc355aecb8e90437ca514ceecfd9d7a0"
    )
    assert db.V18_SOURCE_ID == "rabbit:project-review-context-capacity:v18"
    assert len(db.V18_MIGRATION_STATEMENTS) == 2
    assert db.V18_MIGRATION_CHECKSUM == (
        "3b8e8dfe7c9154da65413e4127f97659cb289157bb41885538e74147812cfc56"
    )
    assert db.V19_SOURCE_ID == "rabbit:project-review-storage-high-water:v19"
    assert len(db.V19_MIGRATION_STATEMENTS) == 2
    assert db.V19_MIGRATION_CHECKSUM == (
        "e6844206e20f5cdab588db3ac99aea2778d8c237953e96bf73a890f4b770b458"
    )
    assert db.V20_SOURCE_ID == "rabbit:project-review-clock-high-water:v20"
    assert len(db.V20_MIGRATION_STATEMENTS) == 5
    assert db.V20_MIGRATION_CHECKSUM == (
        "ea3172d1a2d134605c4da7aebd5e7a3fa76f6babfc460726a34da90a1fbec1c4"
    )
    assert db.V21_SOURCE_ID == "rabbit:project-review-closed-retraction:v21"
    assert len(db.V21_MIGRATION_STATEMENTS) == 2
    assert db.V21_MIGRATION_CHECKSUM == (
        "2e7cae59eb30acc43c115d4df62157fdf1e880ef0ff8cb045a7f157ec1aab7dd"
    )
    assert db.V22_SOURCE_ID == "rabbit:automatic-step-retry:v22"
    assert len(db.V22_MIGRATION_STATEMENTS) == 1
    assert db.V22_MIGRATION_CHECKSUM == (
        "cf1d106f94b565db5dccc2da66ec0a5abcaf9026cf944bf13e010d45ef83b50c"
    )
    assert db.V23_SOURCE_ID == "rabbit:consecutive-step-failure-circuit-breaker:v23"
    assert len(db.V23_MIGRATION_STATEMENTS) == 3
    assert db.V23_MIGRATION_CHECKSUM == (
        "d47cf408f89243d47650101ccb01ebe95bdcc2495ba86cfb36bb53a69b1362b7"
    )
    path = tmp_path / "v23.db"
    monkeypatch.setattr(db, "_db_path", None)

    assert db.migrate(path) is True
    with db.get_conn() as conn:
        first = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        schema_before = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type IN ('table', 'index', 'trigger') ORDER BY name"
        ).fetchall()
        columns = {
            table: {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
            for table in ("projects", "steps", "facts", "findings", "executions")
        }

    assert {
        "schema_migrations", "executions", "events", "receipts", "artifacts",
        "fact_artifacts", "fact_sources", "evidence_condition_versions",
        "fact_condition_assertions", "project_review", "project_review_records", "project_review_holds",
        "project_review_membership", "project_review_unresolved_roots", "project_review_clock",
    } <= {row["name"] for row in schema_before}
    assert "fact_sources_by_source" in {row["name"] for row in schema_before}
    assert {
        "protocol_mode", "project_epoch", "knowledge_revision", "planning_revision",
        "event_seq", "authority_commitment_cutover_event_seq",
        "authority_commitment_cutover_status",
        "authority_commitment_cutover_project_epoch",
    } <= columns["projects"]
    assert {
        "generation", "active_execution_id", "reconciliation_required",
        "outcome", "failure_reason", "failure_count",
        "test_key", "test_question", "test_method", "test_condition_fact_ids",
    } <= columns["steps"]
    assert "test_result" not in columns["steps"]
    assert "decision_heartbeat_tip_json" in columns["executions"]
    assert {
        "producer_step_id", "producer_execution_id", "kind", "created_at",
        "test_result", "test_key", "test_question", "test_method", "test_condition_fact_ids",
    } <= columns["facts"]
    assert {"verification_status", "verification_basis", "latest_verification_event_seq"} <= columns["findings"]
    assert [(row["version"], row["source_commit"], row["migration_checksum"]) for row in first] == [
        (db.R1_SCHEMA_VERSION, db.R1_SOURCE_COMMIT, db.R1_MIGRATION_CHECKSUM),
        (db.V2_SCHEMA_VERSION, db.V2_SOURCE_ID, db.V2_MIGRATION_CHECKSUM),
        (db.V3_SCHEMA_VERSION, db.V3_SOURCE_ID, db.V3_MIGRATION_CHECKSUM),
        (db.V4_SCHEMA_VERSION, db.V4_SOURCE_ID, db.V4_MIGRATION_CHECKSUM),
        (db.V5_SCHEMA_VERSION, db.V5_SOURCE_ID, db.V5_MIGRATION_CHECKSUM),
        (db.V6_SCHEMA_VERSION, db.V6_SOURCE_ID, db.V6_MIGRATION_CHECKSUM),
        (db.V7_SCHEMA_VERSION, db.V7_SOURCE_ID, db.V7_MIGRATION_CHECKSUM),
        (db.V8_SCHEMA_VERSION, db.V8_SOURCE_ID, db.V8_MIGRATION_CHECKSUM),
        (db.V9_SCHEMA_VERSION, db.V9_SOURCE_ID, db.V9_MIGRATION_CHECKSUM),
        (db.V10_SCHEMA_VERSION, db.V10_SOURCE_ID, db.V10_MIGRATION_CHECKSUM),
        (db.V11_SCHEMA_VERSION, db.V11_SOURCE_ID, db.V11_MIGRATION_CHECKSUM),
        (db.V12_SCHEMA_VERSION, db.V12_SOURCE_ID, db.V12_MIGRATION_CHECKSUM),
        (db.V13_SCHEMA_VERSION, db.V13_SOURCE_ID, db.V13_MIGRATION_CHECKSUM),
        (db.V14_SCHEMA_VERSION, db.V14_SOURCE_ID, db.V14_MIGRATION_CHECKSUM),
        (db.V15_SCHEMA_VERSION, db.V15_SOURCE_ID, db.V15_MIGRATION_CHECKSUM),
        (db.V16_SCHEMA_VERSION, db.V16_SOURCE_ID, db.V16_MIGRATION_CHECKSUM),
        (db.V17_SCHEMA_VERSION, db.V17_SOURCE_ID, db.V17_MIGRATION_CHECKSUM),
        (db.V18_SCHEMA_VERSION, db.V18_SOURCE_ID, db.V18_MIGRATION_CHECKSUM),
        (db.V19_SCHEMA_VERSION, db.V19_SOURCE_ID, db.V19_MIGRATION_CHECKSUM),
        (db.V20_SCHEMA_VERSION, db.V20_SOURCE_ID, db.V20_MIGRATION_CHECKSUM),
        (db.V21_SCHEMA_VERSION, db.V21_SOURCE_ID, db.V21_MIGRATION_CHECKSUM),
        (db.V22_SCHEMA_VERSION, db.V22_SOURCE_ID, db.V22_MIGRATION_CHECKSUM),
        (db.V23_SCHEMA_VERSION, db.V23_SOURCE_ID, db.V23_MIGRATION_CHECKSUM),
    ]
    assert all(len(row["migration_checksum"]) == 64 for row in first)
    assert db.migrate(path) is False

    with db.get_conn() as conn:
        second = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        schema_after = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type IN ('table', 'index', 'trigger') ORDER BY name"
        ).fetchall()
    assert [dict(row) for row in second] == [dict(row) for row in first]
    assert [tuple(row) for row in schema_after] == [tuple(row) for row in schema_before]


@pytest.fixture
def v21_automatic_retry_db(tmp_path, monkeypatch):
    path = tmp_path / "automatic-retry-v21.db"
    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V21_SCHEMA_VERSION])
        assert db.migrate(path)
    return path


def _insert_v21_retry_candidate(
    conn: sqlite3.Connection, name: str, *, generation: int = 2,
    step_overrides: dict[str, object] | None = None, attempts: int = 1,
    ambiguous: bool = False,
) -> None:
    conn.execute(
        "INSERT INTO projects (id, title, created_at) VALUES (?, ?, '2026-01-01T00:00:00Z')",
        (name, name),
    )
    fields: dict[str, object] = {
        "worker": None, "active_execution_id": None, "concluded_at": None,
        "abandoned": 0, "reconciliation_required": 1,
    }
    fields.update(step_overrides or {})
    conn.execute(
        "INSERT INTO steps (id, project_id, description, creator, created_at, generation, "
        "worker, active_execution_id, concluded_at, abandoned, reconciliation_required) "
        "VALUES ('s1', ?, 'retry', 'test', '2026-01-01T00:00:00Z', ?, ?, ?, ?, ?, ?)",
        (name, generation, fields["worker"], fields["active_execution_id"],
         fields["concluded_at"], fields["abandoned"], fields["reconciliation_required"]),
    )
    for index in range(attempts):
        execution_generation = generation - attempts + index
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES (?, ?, 'execute', 's1', 'worker', 'service:dispatcher', 0, ?, 'cancelled', 0)",
            (f"{name}-e{index}", name, execution_generation),
        )
    if ambiguous:
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES (?, ?, 'execute', 's1', 'worker', 'service:dispatcher', 0, ?, 'expired', 0)",
            (f"{name}-ambiguous", name, generation - 1),
        )


def test_v22_releases_well_formed_v21_quarantine_at_second_fence(
    v21_automatic_retry_db, monkeypatch,
) -> None:
    path = v21_automatic_retry_db
    with sqlite3.connect(path) as conn:
        _insert_v21_retry_candidate(conn, "eligible")
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id='eligible'"
        ).fetchone() == (3, 0)


@pytest.mark.parametrize("case", ["active", "concluded", "abandoned", "ambiguous", "overflow", "exhausted"])
def test_v22_leaves_ineligible_v21_quarantines_unchanged(
    v21_automatic_retry_db, monkeypatch, case,
) -> None:
    path = v21_automatic_retry_db
    generation = 2**53 - 1 if case == "overflow" else 13 if case == "exhausted" else 2
    overrides = {
        "active": {"worker": "worker", "active_execution_id": "active-execution"},
        "concluded": {"concluded_at": "2026-01-01T00:00:01Z"},
        "abandoned": {"abandoned": 1},
    }.get(case)
    with sqlite3.connect(path) as conn:
        _insert_v21_retry_candidate(
            conn, case, generation=generation, step_overrides=overrides,
            attempts=12 if case == "exhausted" else 1,
            ambiguous=case == "ambiguous",
        )
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id=?", (case,),
        ).fetchone() == (generation, 1)


def test_v22_migration_leaves_exhausted_budget_rows_quarantined(
    v21_automatic_retry_db, monkeypatch,
) -> None:
    """The migration-time statement keeps its original checksum contract.

    The V22 migration auto-released only rows with fewer than 12 prior
    execute attempts; exhausted rows stayed quarantined for the (now
    removed) runtime budget. The runtime retry admission no longer
    enforces a budget, but the applied migration statement itself must
    not change, or the startup checksum validation fails against every
    database that already ran V22.
    """
    path = v21_automatic_retry_db
    with sqlite3.connect(path) as conn:
        _insert_v21_retry_candidate(conn, "exhausted_legacy", generation=13, attempts=12)
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id=?",
            ("exhausted_legacy",),
        ).fetchone() == (13, 1)


def test_v22_retry_release_executor_is_idempotent(v21_automatic_retry_db) -> None:
    with sqlite3.connect(v21_automatic_retry_db) as conn:
        conn.row_factory = sqlite3.Row
        _insert_v21_retry_candidate(conn, "idempotent")
        db._execute_v22_migration(conn)
        first = conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id='idempotent'"
        ).fetchone()
        db._execute_v22_migration(conn)
        second = conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id='idempotent'"
        ).fetchone()
    assert tuple(first) == tuple(second) == (3, 0)


@pytest.fixture
def v13_project_review_db(tmp_path, monkeypatch):
    path = tmp_path / "project-review-v13.db"
    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V13_SCHEMA_VERSION])
        assert db.migrate(path)
    return path


def test_v14_project_review_upgrade_preserves_v13_authority(v13_project_review_db, monkeypatch) -> None:
    path = v13_project_review_db
    # Mint the real receipt with current code, then reconstruct the historical schema prefix.
    assert db.migrate(path)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) VALUES ('p', 'Café', '2026-01-01T00:00:00Z')"
        )
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('origin', 'p', 'fixture')")
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at, reconciliation_required, "
            "test_key, test_question, test_method, test_condition_fact_ids) "
            "VALUES ('s001', 'p', 'Read fixture', 'operator', '2026-01-01T00:00:00Z', 1, "
            "'read', 'Recorded?', 'Inspect existing evidence', '[]')"
        )
        conn.execute("INSERT INTO step_sources VALUES ('s001', 'p', 'origin')")

    def claim():
        return automation.claim_decision(
            project_id="p", actor_id="test", submission_key="claim",
            body=DecideClaimRequest(worker="planner", trigger="manual"),
        )

    original = claim()
    assert not original.replayed
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        rewind_v14_test_project_review_schema(conn)
    history_sql = "SELECT * FROM schema_migrations ORDER BY version"
    schema_sql = "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"

    def authority_rows(conn):
        queries = {
            table: f"SELECT * FROM {table} ORDER BY rowid"
            for table in ("projects", "steps", "facts", "step_sources", "goals", "events", "counters", "scoped_counters")
        }
        queries["executions"] = "SELECT *, CAST(input_snapshot_json AS BLOB) FROM executions ORDER BY rowid"
        queries["receipts"] = (
            "SELECT *, CAST(response_body_json AS BLOB), CAST(response_meta_json AS BLOB) FROM receipts ORDER BY rowid"
        )
        return {table: conn.execute(sql).fetchall() for table, sql in queries.items()}

    with sqlite3.connect(path) as conn:
        before = authority_rows(conn)
        history_before = conn.execute(history_sql).fetchall()
        schema_before = conn.execute(schema_sql).fetchall()
        snapshot, digest = conn.execute(
            "SELECT CAST(input_snapshot_json AS BLOB), input_snapshot_sha256 FROM executions "
            "WHERE kind = 'decide' AND status = 'claimed'"
        ).fetchone()
        assert snapshot and hashlib.sha256(snapshot).hexdigest() == digest
        assert conn.execute("SELECT type FROM events ORDER BY event_seq").fetchall() == [("decision.claimed",)]
        assert len(before["receipts"]) == 1
    assert [row[0] for row in history_before] == list(range(1, 14))

    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 14 is pending"):
        db.configure(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert authority_rows(conn) == before
        assert conn.execute(history_sql).fetchall() == history_before
        assert conn.execute(schema_sql).fetchall() == schema_before

    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V14_SCHEMA_VERSION])
        assert db.migrate(path) is True
    with sqlite3.connect(path) as conn:
        assert authority_rows(conn) == before
        history_after = conn.execute(history_sql).fetchall()
        assert history_after[:-1] == history_before
        assert history_after[-1][0] == 14
        for table in ("project_review", "project_review_records", "project_review_holds"):
            assert conn.execute(f"SELECT * FROM {table}").fetchall() == []

    replay = claim()
    assert replay.replayed and replay.project == original.project and replay.metadata == original.metadata
    with sqlite3.connect(path) as conn:
        assert authority_rows(conn) == before


def test_v14_project_review_migration_rolls_back_on_history_failure(v13_project_review_db, monkeypatch) -> None:
    monkeypatch.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V14_SCHEMA_VERSION])
    path = v13_project_review_db
    history_sql = "SELECT * FROM schema_migrations ORDER BY version"
    schema_sql = "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
    with sqlite3.connect(path) as conn:
        conn.execute(
            "CREATE TRIGGER skip_v14 BEFORE INSERT ON schema_migrations WHEN NEW.version = 14 "
            "BEGIN SELECT RAISE(IGNORE); END"
        )
        history_before = conn.execute(history_sql).fetchall()
        schema_before = conn.execute(schema_sql).fetchall()

    with pytest.raises(db.SchemaMigrationError, match="migration 14 history was not recorded exactly"):
        db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute(history_sql).fetchall() == history_before
        assert conn.execute(schema_sql).fetchall() == schema_before
        conn.execute("DROP TRIGGER skip_v14")

    assert db.migrate(path) is True
    assert db.migrate(path) is False
    with sqlite3.connect(path) as conn:
        history_after = conn.execute(history_sql).fetchall()
    assert history_after[:-1] == history_before
    assert history_after[-1][0] == 14


@pytest.fixture
def v14_project_review_db(v13_project_review_db, monkeypatch):
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V14_SCHEMA_VERSION])
        assert db.migrate(v13_project_review_db)
    return v13_project_review_db


def test_v15_project_review_upgrade_preserves_v14_authority_and_latch(v14_project_review_db, monkeypatch) -> None:
    path = v14_project_review_db
    assert db.migrate(path)
    coverage, detected = "2026-01-01T00:00:00Z", "2026-01-01T00:30:00Z"
    with db.get_conn() as conn:
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'Café', ?)", (coverage,))
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('origin', 'p', 'fixture')")

    def claim():
        return automation.claim_decision(
            project_id="p", actor_id="test", submission_key="claim",
            body=DecideClaimRequest(worker="planner", trigger="manual"),
        )

    original = claim()
    assert not original.replayed
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        rewind_v14_test_project_review_schema(conn)
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V14_SCHEMA_VERSION])
        assert db.migrate(path)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("INSERT INTO project_review VALUES ('p', 0, 'observed', ?, 1, 12, ?)", (coverage, coverage))
        assert record_no_verified_progress_hold(conn, project_id="p", detected_at=detected, trigger="claim_limit") == "recorded"

    tables = ("projects", "facts", "events", "executions", "receipts", "project_review", "project_review_records", "project_review_holds")

    def raw_rows(conn):
        conn.text_factory = bytes
        return {table: conn.execute(f"SELECT * FROM {table}").fetchall() for table in tables}

    with sqlite3.connect(path) as conn:
        history = conn.execute("SELECT * FROM schema_migrations ORDER BY version").fetchall()
        assert [row[0] for row in history] == list(range(1, 15))
        before = raw_rows(conn)
        assert before["project_review"] == [(b"p", 1, b"held", coverage.encode(), 1, 12, detected.encode())]
        assert before["project_review_records"] == [(
            b"p", 1, b"system:project-review", detected.encode(), b"hold", b'{"trigger":"claim_limit"}', None, None,
        )]
        assert before["project_review_holds"] == [(b"p", b"no_verified_progress", 1, detected.encode(), 0, 1)]
        assert len(before["executions"]) == len(before["receipts"]) == len(before["events"]) == 1
    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 15 is pending"):
        db.configure(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT * FROM schema_migrations ORDER BY version").fetchall() == history
        assert raw_rows(conn) == before

    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V15_SCHEMA_VERSION])
        assert db.migrate(path)
        assert not db.migrate(path)
    replay = claim()
    assert replay.replayed and replay.project == original.project and replay.metadata == original.metadata
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT * FROM schema_migrations ORDER BY version").fetchall()[:-1] == history
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        assert raw_rows(conn) == before
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert record_review_hold(
            conn, project_id="p", reason="reconciliation_required", detected_at="2026-01-01T00:31:00Z",
            basis=ReconciliationBasis(1, False),
        ) == "recorded"
        assert record_review_hold(
            conn, project_id="p", reason="no_verified_progress", detected_at=detected,
            basis=ElapsedProgressTrip("2026-01-01T04:00:00Z", "2026-01-01T04:00:00Z", "fixture-root", coverage, "observation_age"),
        ) == "already_held"
        assert tuple(conn.execute("SELECT state, review_revision, fresh_claims_since_coverage FROM project_review").fetchone()) == (
            "held", 2, 12,
        )
        assert conn.execute("SELECT details_json FROM project_review_records WHERE review_revision = 1").fetchone()[0] == (
            '{"trigger":"claim_limit"}'
        )


def test_v15_project_review_migration_rolls_back_on_history_failure(v14_project_review_db) -> None:
    path = v14_project_review_db
    history = "SELECT * FROM schema_migrations ORDER BY version"
    schema = "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
    with sqlite3.connect(path) as conn:
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'fixture', '2026-01-01T00:00:00Z')")
        conn.execute("INSERT INTO project_review VALUES ('p', 0, 'observed', '2026-01-01T00:00:00Z', 0, 0, '2026-01-01T00:00:00Z')")
        conn.execute("CREATE TRIGGER skip_v15 BEFORE INSERT ON schema_migrations WHEN NEW.version = 15 BEGIN SELECT RAISE(IGNORE); END")
        history_before, schema_before = conn.execute(history).fetchall(), conn.execute(schema).fetchall()
        head_before = conn.execute("SELECT * FROM project_review").fetchall()

    with pytest.raises(db.SchemaMigrationError, match="migration 15 history was not recorded exactly"):
        db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute(history).fetchall() == history_before
        assert conn.execute(schema).fetchall() == schema_before
        assert conn.execute("SELECT * FROM project_review").fetchall() == head_before
        conn.execute("DROP TRIGGER skip_v15")
    assert db.migrate(path)
    assert not db.migrate(path)


def test_v16_project_review_membership_upgrade_preserves_v15_without_enrolling(tmp_path, monkeypatch) -> None:
    path = tmp_path / "membership.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    history = "SELECT * FROM schema_migrations ORDER BY version"
    schema = "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        rewind_v16_test_project_review_membership(conn)
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'Fixture', '2026-01-01T00:00:00Z')")
        conn.execute("INSERT INTO project_review VALUES ('p', 0, 'observed', '2026-01-01T00:00:00Z', 0, 0, '2026-01-01T00:00:00Z')")
        conn.execute("CREATE TRIGGER skip_v16 BEFORE INSERT ON schema_migrations WHEN NEW.version = 16 BEGIN SELECT RAISE(IGNORE); END")
        history_before = [tuple(row) for row in conn.execute(history)]
        schema_before = [tuple(row) for row in conn.execute(schema)]
        head_before = [tuple(row) for row in conn.execute("SELECT * FROM project_review")]
    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 16 is pending"):
        db.configure(path)
    with pytest.raises(db.SchemaMigrationError, match="migration 16 history was not recorded exactly"):
        db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(history).fetchall() == history_before
        assert conn.execute(schema).fetchall() == schema_before
        assert conn.execute("SELECT * FROM project_review").fetchall() == head_before
        conn.execute("DROP TRIGGER skip_v16")
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V16_SCHEMA_VERSION])
        assert db.migrate(path)
        assert not db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(history).fetchall()[:-1] == history_before
        assert conn.execute("SELECT * FROM project_review").fetchall() == head_before
        assert conn.execute("SELECT * FROM project_review_membership").fetchall() == []


def test_v17_review_head_guard_upgrade_preserves_held_prefix_and_rolls_back_on_failure(tmp_path, monkeypatch) -> None:
    path = tmp_path / "operator-review.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    at = "2026-01-01T00:00:00Z"
    detected = "2026-01-01T04:00:01Z"
    history = "SELECT * FROM schema_migrations ORDER BY version"
    schema = "SELECT type, name, sql FROM sqlite_master WHERE name != 'project_review_update_guard' ORDER BY type, name"
    retained = ("projects", "events", "receipts", "project_review_membership", "project_review",
                "project_review_records", "project_review_holds")

    def rows(conn):
        return {table: [tuple(row) for row in conn.execute(f"SELECT * FROM {table}")] for table in retained}

    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        rewind_v17_test_project_review_operator_commands(conn)
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'fixture', ?)", (at,))
        conn.execute("INSERT INTO project_review_membership VALUES ('p', ?)", (at,))
        conn.execute("INSERT INTO project_review VALUES ('p', 0, 'observed', ?, 0, 0, ?)", (at, at))
        record_review_hold(conn, project_id="p", reason="no_verified_progress", detected_at=detected,
                           basis=ElapsedProgressTrip("2026-01-01T04:00:00Z", detected, "g001", at, "observation_age"))
        before = rows(conn)
        history_before = [tuple(row) for row in conn.execute(history)]
        schema_before = [tuple(row) for row in conn.execute(schema)]
        conn.execute("CREATE TRIGGER skip_v17 BEFORE INSERT ON schema_migrations WHEN NEW.version = 17 "
                     "BEGIN SELECT RAISE(IGNORE); END")
    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 17 is pending"):
        db.configure(path)
    with pytest.raises(db.SchemaMigrationError, match="migration 17 history was not recorded exactly"):
        db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT sql FROM sqlite_master WHERE name = 'project_review_update_guard'").fetchone()[0] == (
            db.V15_MIGRATION_STATEMENTS[-1]
        )
        assert conn.execute(history).fetchall() == history_before
        assert rows(conn) == before
        conn.execute("DROP TRIGGER skip_v17")
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V17_SCHEMA_VERSION])
        assert db.migrate(path)
        assert not db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(history).fetchall()[:-1] == history_before
        assert conn.execute(schema).fetchall() == schema_before
        assert rows(conn) == before
        # No direct jump to closed, even with a matching record at the next revision.
        conn.execute("INSERT INTO project_review_records VALUES ('p', 2, 'user:1', ?, 'review_closed', ?, ?, ?)",
                     (detected, '{"disposition":"skipped review"}', "a" * 64, "b" * 64))
        with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
            conn.execute("UPDATE project_review SET state = 'closed', review_revision = 2 WHERE project_id = 'p'")
        conn.rollback()


def test_v18_capacity_guard_upgrade_is_atomic_and_only_enables_capacity_reason(tmp_path, monkeypatch) -> None:
    path = tmp_path / "capacity-review.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    at = "2026-01-01T00:00:00Z"
    history = "SELECT * FROM schema_migrations ORDER BY version"
    guard = "SELECT sql FROM sqlite_master WHERE name = 'project_review_update_guard'"
    schema = "SELECT type, name, sql FROM sqlite_master WHERE name != 'project_review_update_guard' ORDER BY type, name"

    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        rewind_v18_test_project_review_context_capacity(conn)
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'fixture', ?)", (at,))
        conn.execute("INSERT INTO project_review_membership VALUES ('p', ?)", (at,))
        conn.execute("INSERT INTO project_review VALUES ('p', 0, 'observed', ?, 0, 0, ?)", (at, at))
        record_review_hold(conn, project_id="p", reason="reconciliation_required", detected_at=at,
                           basis=ReconciliationBasis(65, False))
        head = [tuple(row) for row in conn.execute("SELECT * FROM project_review")]
        holds = [tuple(row) for row in conn.execute("SELECT * FROM project_review_holds")]
        audit = [tuple(row) for row in conn.execute("SELECT * FROM project_review_records")]
        previous = [tuple(row) for row in conn.execute(history)]
        schema_before = [tuple(row) for row in conn.execute(schema)]
        conn.execute("CREATE TRIGGER skip_v18 BEFORE INSERT ON schema_migrations WHEN NEW.version = 18 "
                     "BEGIN SELECT RAISE(IGNORE); END")
    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 18 is pending"):
        db.configure(path)
    with pytest.raises(db.SchemaMigrationError, match="migration 18 history was not recorded exactly"):
        db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(guard).fetchone()[0] == db.V17_MIGRATION_STATEMENTS[-1]
        assert conn.execute(history).fetchall() == previous
        conn.execute("DROP TRIGGER skip_v18")
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V18_SCHEMA_VERSION])
        assert db.migrate(path)
        assert not db.migrate(path)
    with sqlite3.connect(path) as conn:
        updated = conn.execute(guard).fetchone()[0]
        assert updated.replace(", 'context_capacity_exhausted'", "") == db.V17_MIGRATION_STATEMENTS[-1]
        assert conn.execute(schema).fetchall() == schema_before
        assert conn.execute(history).fetchall()[:-1] == previous
        assert conn.execute("SELECT * FROM project_review").fetchall() == head
        assert conn.execute("SELECT * FROM project_review_holds").fetchall() == holds
        assert conn.execute("SELECT * FROM project_review_records").fetchall() == audit
        conn.execute("INSERT INTO project_review_records VALUES ('p', 2, 'system:project-review', ?, 'hold', '{}', NULL, NULL)", (at,))
        conn.execute("INSERT INTO project_review_holds VALUES ('p', 'storage_high_water', 2, ?, 0, 0)", (at,))
        with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
            conn.execute("UPDATE project_review SET review_revision = 2 WHERE project_id = 'p'")
        conn.rollback()


def test_v19_storage_guard_upgrade_is_atomic_and_only_enables_storage_high_water(tmp_path, monkeypatch) -> None:
    path = tmp_path / "storage-review.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    at = "2026-01-01T00:00:00Z"
    history = "SELECT * FROM schema_migrations ORDER BY version"
    guard = "SELECT sql FROM sqlite_master WHERE name = 'project_review_update_guard'"
    schema = "SELECT type, name, sql FROM sqlite_master WHERE name != 'project_review_update_guard' ORDER BY type, name"

    def authority(conn):
        return [conn.execute(f"SELECT * FROM {table}").fetchall() for table in (
            "projects", "project_review", "project_review_records", "project_review_holds", "project_review_membership",
        )]

    def check_guard(conn, reason, *, permitted):
        conn.execute("SAVEPOINT guard_test")
        conn.execute("INSERT INTO project_review_records VALUES ('p', 2, 'system:project-review', ?, 'hold', '{}', NULL, NULL)",
                     (at,))
        conn.execute("INSERT INTO project_review_holds VALUES ('p', ?, 2, ?, 0, 0)", (reason, at))
        update = "UPDATE project_review SET review_revision = 2 WHERE project_id = 'p'"
        if permitted:
            assert conn.execute(update).rowcount == 1
        else:
            with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
                conn.execute(update)
        conn.execute("ROLLBACK TO guard_test")
        conn.execute("RELEASE guard_test")

    with sqlite3.connect(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        rewind_v19_test_project_review_storage_high_water(conn)
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'fixture', ?)", (at,))
        conn.execute("INSERT INTO project_review_membership VALUES ('p', ?)", (at,))
        conn.execute("INSERT INTO project_review VALUES ('p', 0, 'observed', ?, 0, 0, ?)", (at, at))
        record_review_hold(conn, project_id="p", reason="reconciliation_required", detected_at=at,
                           basis=ReconciliationBasis(65, False))
        check_guard(conn, "storage_high_water", permitted=False)
        before, previous, schema_before = authority(conn), conn.execute(history).fetchall(), conn.execute(schema).fetchall()
        conn.execute("CREATE TRIGGER skip_v19 BEFORE INSERT ON schema_migrations WHEN NEW.version = 19 "
                     "BEGIN SELECT RAISE(IGNORE); END")
    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 19 is pending"):
        db.configure(path)
    with pytest.raises(db.SchemaMigrationError, match="migration 19 history was not recorded exactly"):
        db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(guard).fetchone()[0] == db.V18_MIGRATION_STATEMENTS[-1]
        assert conn.execute(history).fetchall() == previous
        assert authority(conn) == before
        conn.execute("DROP TRIGGER skip_v19")
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V19_SCHEMA_VERSION])
        assert db.migrate(path)
        assert not db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(guard).fetchone()[0].replace(", 'storage_high_water'", "") == db.V18_MIGRATION_STATEMENTS[-1]
        assert conn.execute(schema).fetchall() == schema_before
        assert conn.execute(history).fetchall()[:-1] == previous
        assert authority(conn) == before
        check_guard(conn, "storage_high_water", permitted=True)
        check_guard(conn, "review_state_invalid", permitted=False)


def test_v20_review_clock_preserves_covered_time_without_enrollment_or_progress(tmp_path, monkeypatch) -> None:
    path = tmp_path / "review-clock.db"
    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as prefix:
        prefix.setattr(db, "MIGRATIONS", db.MIGRATIONS[:db.V19_SCHEMA_VERSION])
        assert db.migrate(path)
    start, last = "2026-01-01T00:00:00Z", "2026-01-01T01:00:00Z"
    with db.get_conn() as conn:
        for pid in ("covered", "overlay-only", "outside"):
            conn.execute("INSERT INTO projects (id, title, created_at) VALUES (?, 'fixture', ?)", (pid, start))
        conn.execute("INSERT INTO project_review_membership VALUES ('covered', ?)", (start,))
        for pid in ("covered", "overlay-only"):
            conn.execute("INSERT INTO project_review VALUES (?, 0, 'observed', ?, 0, 0, ?)", (pid, start, start))
        charge_fresh_claim(conn, project_id="covered", recorded_at=last, claim_kind="decide", receipt_disposition="fresh")
        tables = ("project_review_membership", "project_review", "project_review_records", "project_review_holds")
        before = [conn.execute(f"SELECT * FROM {table}").fetchall() for table in tables]
    assert db.migrate(path)
    with db.get_conn() as conn:
        assert [tuple(row) for row in conn.execute("SELECT * FROM project_review_clock")] == [("covered", last)]
        assert [conn.execute(f"SELECT * FROM {table}").fetchall() for table in tables] == before
        conn.execute("PRAGMA recursive_triggers=OFF")
        for sql, params in (
            ("UPDATE project_review_clock SET high_water_utc = ? WHERE project_id = 'covered'", (start,)),
            ("REPLACE INTO project_review_clock VALUES ('covered', ?)", (start,)),
            ("DELETE FROM project_review_clock WHERE project_id = 'covered'", ()),
        ):
            with pytest.raises(sqlite3.IntegrityError, match="project review clock"):
                conn.execute(sql, params)
        conn.execute("DELETE FROM projects WHERE id = 'covered'")
        assert not conn.execute("SELECT * FROM project_review_clock").fetchall()


def test_v21_closed_retraction_guard_upgrade_preserves_records_and_other_transitions(tmp_path, monkeypatch) -> None:
    path = tmp_path / "closed-review.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    at = "2026-01-01T00:00:00Z"
    history = "SELECT * FROM schema_migrations ORDER BY version"
    guard = "SELECT sql FROM sqlite_master WHERE name = 'project_review_update_guard'"
    schema = "SELECT type, name, sql FROM sqlite_master WHERE name NOT IN ('project_review_update_guard', 'steps') ORDER BY type, name"
    review_tables = ("project_review", "project_review_records", "project_review_holds", "project_review_membership")

    def rows(conn):
        return [conn.execute(f"SELECT * FROM {table}").fetchall() for table in review_tables]

    def check_guard(conn, *, permitted=False, kind="criterion_revoked", state="closed", details=None, key="c" * 64):
        conn.execute("SAVEPOINT correction")
        conn.execute("INSERT INTO project_review_records VALUES ('p', 4, 'user:1', ?, ?, ?, ?, ?)", (
            at, kind, details or '{"retraction_event_seq":2,"verified_revision":1}', key, None if key is None else "b" * 64,
        ))
        update = "UPDATE project_review SET state = ?, review_revision = 4 WHERE project_id = 'p'"
        if permitted:
            assert conn.execute(update, (state,)).rowcount == 1
        else:
            with pytest.raises(sqlite3.IntegrityError, match="invalid project review head transition"):
                conn.execute(update, (state,))
        conn.execute("ROLLBACK TO correction")
        conn.execute("RELEASE correction")

    with sqlite3.connect(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        rewind_v21_test_project_review_closed_retraction(conn)
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'fixture', ?)", (at,))
        conn.execute("INSERT INTO project_review_membership VALUES ('p', ?)", (at,))
        conn.execute("INSERT INTO project_review VALUES ('p', 3, 'closed', ?, 0, 0, ?)", (at, at))
        conn.execute("INSERT INTO project_review_records VALUES ('p', 3, 'user:1', ?, 'review_closed', ?, ?, ?)",
                     (at, '{"disposition":"fixture"}', "a" * 64, "b" * 64))
        check_guard(conn)
        before, previous, schema_before = rows(conn), conn.execute(history).fetchall(), conn.execute(schema).fetchall()
        conn.execute("CREATE TRIGGER skip_v21 BEFORE INSERT ON schema_migrations WHEN NEW.version = 21 "
                     "BEGIN SELECT RAISE(IGNORE); END")
    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 21 is pending"):
        db.configure(path)
    with pytest.raises(db.SchemaMigrationError, match="migration 21 history was not recorded exactly"):
        db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(guard).fetchone()[0] == db.V19_MIGRATION_STATEMENTS[-1]
        assert conn.execute(history).fetchall() == previous
        assert rows(conn) == before
        conn.execute("DROP TRIGGER skip_v21")
    assert db.migrate(path)
    assert not db.migrate(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(guard).fetchone()[0] == db.V21_MIGRATION_STATEMENTS[-1]
        assert conn.execute(schema).fetchall() == schema_before
        assert conn.execute(history).fetchall()[:-3] == previous
        assert rows(conn) == before
        check_guard(conn, permitted=True)
        check_guard(conn, details='{"verified_revision":1}')
        check_guard(conn, details='{"retraction_event_seq":"2","verified_revision":1}')
        check_guard(conn, key=None)
        check_guard(conn, kind="criterion_verified")
        check_guard(conn, kind="review_started", state="under_review")
        check_guard(conn, state="observed")


def test_v12_fact_test_columns_enforce_kind_and_storage_bounds(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "test-facts.db")
    with db.get_conn() as conn:
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'test', '2026-01-01T00:00:00Z')")
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, test_result, "
            "test_key, test_question, test_method, test_condition_fact_ids) "
            "VALUES ('f001', 'p', 'result', 'negative_result', 'not_observed', 'fixture-ready', ?, ?, '[]')",
            ("x" * 512, "y" * 512),
        )
        for column, invalid in (
            ("test_result", "unknown"),
            ("test_result", "execution_error"),
            ("kind", None),
            ("test_key", "x" * 65),
            ("test_question", "가" * 171),
            ("test_method", "y" * 513),
            ("test_condition_fact_ids", "{}"),
            ("test_condition_fact_ids", "[broken"),
            ("test_condition_fact_ids", '["' + "x" * 2070 + '"]'),
            ("test_condition_fact_ids", json.dumps([f"f{i:03d}" for i in range(9)])),
            ("test_condition_fact_ids", None),
        ):
            with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
                conn.execute(f"UPDATE facts SET {column} = ? WHERE id = 'f001'", (invalid,))


@pytest.mark.parametrize("change", [
    "BEFORE INSERT ON schema_migrations WHEN NEW.version=12 BEGIN SELECT RAISE(IGNORE); END",
    "AFTER INSERT ON schema_migrations WHEN NEW.version=12 BEGIN UPDATE schema_migrations "
    "SET applied_at='other' WHERE version=12; END",
    "AFTER INSERT ON schema_migrations WHEN NEW.version=12 BEGIN UPDATE schema_migrations "
    "SET applied_at='other' WHERE version=11; END",
], ids=["ignored", "rewritten-entry", "rewritten-prefix"])
def test_v12_history_must_be_exact_before_committing_columns(tmp_path, monkeypatch, change):
    path = tmp_path / "v11.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    with sqlite3.connect(path) as conn:
        rewind_v12_test_fact_schema(conn)
        before = conn.execute("SELECT * FROM schema_migrations ORDER BY version").fetchall()
        columns = conn.execute("PRAGMA table_info(facts)").fetchall()
        conn.execute(f"CREATE TRIGGER damage_v12_history {change}")

    with pytest.raises(db.SchemaMigrationError):
        db.migrate(path)

    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA table_info(facts)").fetchall() == columns
        assert conn.execute("SELECT * FROM schema_migrations ORDER BY version").fetchall() == before
        conn.execute("DROP TRIGGER damage_v12_history")
    assert db.migrate(path) is True
    assert db.migrate(path) is False


def test_v13_step_test_identity_storage_bounds(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "step-test-identity.db")
    # Eight distinct 128-byte IDs made entirely of characters escaped in JSON.
    condition_ids = json.dumps(['\\' * i + '"' * (128 - i) for i in range(8)], separators=(",", ":"))
    assert len(condition_ids.encode("utf-8")) == 2073
    metadata = ("x" * 64, "é" * 256, None, condition_ids)
    with db.get_conn() as conn:
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'test', '2026-01-01T00:00:00Z')")
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at, "
            "test_key, test_question, test_method, test_condition_fact_ids) "
            "VALUES ('s001', 'p', 'Read fixture', 'operator', '2026-01-01T00:00:00Z', ?, ?, ?, ?)",
            metadata,
        )
        assert tuple(conn.execute(
            "SELECT test_key, test_question, test_method, test_condition_fact_ids FROM steps WHERE id = 's001'"
        ).fetchone()) == metadata
        for column, invalid in (
            ("test_key", None), ("test_key", ""), ("test_key", "x" * 65),
            ("test_question", None), ("test_question", "가" * 171),
            ("test_method", b"blob"), ("test_method", "y" * 513),
            ("test_condition_fact_ids", None), ("test_condition_fact_ids", "{}"),
            ("test_condition_fact_ids", "[broken"), ("test_condition_fact_ids", condition_ids + " "),
            ("test_condition_fact_ids", json.dumps([f"f{i}" for i in range(9)])),
        ):
            with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
                conn.execute(f"UPDATE steps SET {column} = ? WHERE id = 's001'", (invalid,))


def test_v13_migration_rolls_back_and_preserves_legacy_steps(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v12-steps.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path)
    history = "SELECT * FROM schema_migrations ORDER BY version"
    schema = "SELECT sql FROM sqlite_master WHERE name = 'steps'"
    steps = "SELECT * FROM steps ORDER BY id"
    with sqlite3.connect(path) as conn:
        rewind_v13_test_step_schema(conn)
        conn.execute("INSERT INTO projects (id, title, created_at) VALUES ('p', 'test', '2026-01-01T00:00:00Z')")
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at) "
            "VALUES ('s001', 'p', 'Read fixture', 'operator', '2026-01-01T00:00:00Z')"
        )
        legacy_history = conn.execute(history).fetchall()
        legacy_schema = conn.execute(schema).fetchone()
        legacy_steps = conn.execute(steps).fetchall()
        conn.execute(
            "CREATE TRIGGER skip_v13 BEFORE INSERT ON schema_migrations WHEN NEW.version = 13 "
            "BEGIN SELECT RAISE(IGNORE); END"
        )

    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 13 is pending"):
        db.configure(path)
    with pytest.raises(db.SchemaMigrationError, match="migration 13 history was not recorded exactly"):
        db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute(history).fetchall() == legacy_history
        assert conn.execute(schema).fetchone() == legacy_schema
        assert conn.execute(steps).fetchall() == legacy_steps
        conn.execute("DROP TRIGGER skip_v13")

    assert db.migrate(path) is True
    assert db.migrate(path) is False
    with sqlite3.connect(path) as conn:
        assert conn.execute(steps).fetchall() == [row + (None,) * 7 for row in legacy_steps]


@pytest.mark.parametrize("failure", ["after-backfill", "restored-envelope", "rewritten-tip", "rewritten-digest", "blob-digest"])
def test_v11_split_rolls_back_and_replays_exact_v10_decision_receipts(tmp_path, monkeypatch, failure) -> None:
    path = tmp_path / "v10-heartbeat.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path) is True
    execution_id = "00000000-0000-4000-8000-000000000001"
    monkeypatch.setattr(automation.uuid, "uuid4", lambda: uuid.UUID(execution_id))
    times = iter((
        ("2026-01-01T00:00:01Z", "2026-01-01T00:00:16Z"),
        ("2026-01-01T00:00:03Z", "2026-01-01T00:00:18Z"),
        ("2026-01-01T00:00:05Z", "2026-01-01T00:00:20Z"),
    ))
    monkeypatch.setattr(automation, "_now_and_expiry", lambda _: next(times))
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) VALUES ('p', 'Café', '2026-01-01T00:00:00Z')"
        )

    def claim():
        return automation.claim_decision(
            project_id="p", actor_id="test", submission_key="claim",
            body=DecideClaimRequest(worker="planner", trigger="manual"),
        )

    def heartbeat(key):
        return automation.heartbeat_decision(
            project_id="p", actor_id="test", execution_id=execution_id, project_epoch=0,
            generation=1, submission_key=key, body=HeartbeatRequest(worker="planner"),
        )

    issued_claim = claim()
    issued_beat = heartbeat("beat")
    receipts_query = "SELECT * FROM receipts ORDER BY rowid"
    storage_query = "SELECT input_snapshot_json, decision_heartbeat_tip_json FROM executions"
    with db.get_conn() as conn:
        snapshot, tip = conn.execute(storage_query).fetchone()
        envelope = automation.canonical_json_bytes({
            "version": 1, "snapshot": json.loads(snapshot), "heartbeat_chain": json.loads(tip),
        })
        receipts = [dict(row) for row in conn.execute(receipts_query)]
        # Recorded from e26d17c's V10 writer with these inputs (including the
        # original receipt body/meta JSON strings), not just a codec roundtrip.
        assert hashlib.sha256(envelope).hexdigest() == (
            "9749f2c2cce0959e14e7b1601e5a649ec9eceaf31375381b9560972d18215476"
        )
        assert hashlib.sha256(automation.canonical_json_bytes(receipts)).hexdigest() == (
            "83b12e5d60e10e3cde06040107470eff968f577377809609800a0bdf4a46bbda"
        )
        conn.execute("UPDATE executions SET input_snapshot_json = ?, decision_heartbeat_tip_json = NULL", (envelope.decode(),))

    def assert_replay(original, replay):
        assert replay.replayed and replay.project == original.project and replay.metadata == original.metadata

    assert_replay(issued_beat, heartbeat("beat"))  # Embedded-only reader.
    with db.get_conn() as conn:
        rewind_v12_test_fact_schema(conn)
        conn.execute("ALTER TABLE executions DROP COLUMN decision_heartbeat_tip_json")
        conn.execute("DELETE FROM schema_migrations WHERE version = 11")
    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 11 is pending"):
        db.configure(path)

    real_executor = db._execute_v11_migration

    def fail_after_backfill(conn):
        real_executor(conn)
        assert tuple(conn.execute(storage_query).fetchone()) == (snapshot, tip)
        raise RuntimeError("injected failure after splitting V10 envelope")

    if failure == "after-backfill":
        with monkeypatch.context() as patch:
            patch.setattr(db, "_execute_v11_migration", fail_after_backfill)
            with pytest.raises(RuntimeError, match="after splitting V10 envelope"):
                db.migrate(path)
    else:
        rewrite = {
            "restored-envelope": "input_snapshot_json = OLD.input_snapshot_json",
            "rewritten-tip": "decision_heartbeat_tip_json = '{}'",
            "rewritten-digest": "input_snapshot_sha256 = printf('%064d', 0)",
            "blob-digest": "input_snapshot_sha256 = CAST(OLD.input_snapshot_sha256 AS BLOB)",
        }[failure]
        with sqlite3.connect(path) as conn:
            conn.execute(
                "CREATE TRIGGER rewrite_v11_split AFTER UPDATE OF input_snapshot_json ON executions "
                f"BEGIN UPDATE executions SET {rewrite} WHERE rowid = NEW.rowid; END"
            )
        with pytest.raises(db.SchemaMigrationError, match="not migrated"):
            db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT MAX(version) FROM schema_migrations").fetchone() == (10,)
        assert "decision_heartbeat_tip_json" not in {r[1] for r in conn.execute("PRAGMA table_info(executions)")}
        assert conn.execute("SELECT CAST(input_snapshot_json AS BLOB) FROM executions").fetchone() == (envelope,)
        conn.execute("DROP TRIGGER IF EXISTS rewrite_v11_split")

    assert db.migrate(path) is True
    assert db.migrate(path) is False
    with db.get_conn() as conn:
        assert tuple(conn.execute(storage_query).fetchone()) == (snapshot, tip)
        assert [dict(row) for row in conn.execute(receipts_query)] == receipts
    assert_replay(issued_claim, claim())
    assert_replay(issued_beat, heartbeat("beat"))
    assert not heartbeat("after-migration").replayed
    assert_replay(issued_beat, heartbeat("beat"))  # Historical replay after extending the migrated chain.


def _leave_exact_v9_database(path, monkeypatch) -> None:
    def fail_v10(_conn: sqlite3.Connection) -> None:
        raise RuntimeError("injected V10 failure")

    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v10_migration", fail_v10)
        with pytest.raises(RuntimeError, match="injected V10 failure"):
            db.migrate(path)
    assert db._db_path is None


def test_v9_prefix_v10_records_existing_event_cutover_and_fresh_default(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v9-authority-cutover.db"
    _leave_exact_v9_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects "
            "(id, title, created_at, knowledge_revision, planning_revision, event_seq) "
            "VALUES ('proj_002', 'sanitized compatibility fixture', "
            "'2026-01-01T00:00:00Z', 24, 33, 124)"
        )
        conn.executemany(
            "INSERT INTO steps "
            "(id, project_id, description, creator, created_at) "
            "VALUES (?, 'proj_002', ?, 'sanitized', '2026-01-01T00:00:00Z')",
            [
                (f"s{index:03d}", f"sanitized step {index}")
                for index in range(1, 25)
            ],
        )
        conn.execute(
            "INSERT INTO events "
            "(project_id, event_seq, type, actor_id, created_at, payload_json) "
            "VALUES ('proj_002', 124, 'execution.cancelled', 'service:dispatcher', "
            "'2026-01-01T00:00:01Z', '{}')"
        )

    assert db.migrate(path) is True
    with db.get_conn() as conn:
        legacy = conn.execute(
            "SELECT event_seq, authority_commitment_cutover_event_seq, "
            "authority_commitment_cutover_status, "
            "authority_commitment_cutover_project_epoch FROM projects "
            "WHERE id = 'proj_002'"
        ).fetchone()
        preserved_step_count = conn.execute(
            "SELECT COUNT(*) FROM steps WHERE project_id = 'proj_002'"
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('fresh', 'fresh', '2026-01-01T00:00:02Z')"
        )
        fresh = conn.execute(
            "SELECT authority_commitment_cutover_event_seq, "
            "authority_commitment_cutover_status, "
            "authority_commitment_cutover_project_epoch FROM projects "
            "WHERE id = 'fresh'"
        ).fetchone()
    assert tuple(legacy) == (124, 124, "active", 0)
    assert preserved_step_count == 24
    assert tuple(fresh) == (0, None, None)


def test_v10_preflight_rejects_inconsistent_project_event_sequence(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v10-preflight.db"
    _leave_exact_v9_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at, event_seq) "
            "VALUES ('broken', 'broken', '2026-01-01T00:00:00Z', 1)"
        )

    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(
        db.SchemaMigrationError, match="inconsistent event sequence history",
    ):
        db.migrate(path)
    with sqlite3.connect(path) as conn:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(projects)")}
        versions = conn.execute(
            "SELECT version FROM schema_migrations ORDER BY version"
        ).fetchall()
    assert "authority_commitment_cutover_event_seq" not in columns
    assert "authority_commitment_cutover_status" not in columns
    assert "authority_commitment_cutover_project_epoch" not in columns
    assert versions[-1] == (9,)


def _leave_exact_v1_database(path, monkeypatch) -> None:
    def fail_v2(conn: sqlite3.Connection) -> None:
        conn.execute(db.V2_MIGRATION_STATEMENTS[0])
        raise RuntimeError("injected V2 failure")

    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v2_migration", fail_v2)
        with pytest.raises(RuntimeError, match="injected V2 failure"):
            db.migrate(path)
    assert db._db_path is None


def test_v1_prefix_upgrade_applies_pending_migrations_and_preserves_data(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v1-upgrade.db"
    _leave_exact_v1_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) VALUES ('proj_old', 'preserved', '2026-01-01T00:00:00Z')"
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES (?, 'proj_old', ?)",
            [("origin", "old origin"), ("f001", "old fact")],
        )
        v1_before = conn.execute(
            "SELECT * FROM schema_migrations WHERE version = 1"
        ).fetchone()

    def reject_legacy_rerun() -> None:
        raise AssertionError("legacy bootstrap must not run for a v1 prefix")

    monkeypatch.setattr(db, "_run_legacy_migrations", reject_legacy_rerun)
    assert db.migrate(path) is True

    with sqlite3.connect(path) as conn:
        v1_after = conn.execute(
            "SELECT * FROM schema_migrations WHERE version = 1"
        ).fetchone()
        versions = conn.execute(
            "SELECT version FROM schema_migrations ORDER BY version"
        ).fetchall()
        project = conn.execute(
            "SELECT id, title FROM projects WHERE id = 'proj_old'"
        ).fetchone()
        facts = conn.execute(
            "SELECT id, description FROM facts WHERE project_id = 'proj_old' ORDER BY id"
        ).fetchall()
        sources = conn.execute("SELECT * FROM fact_sources").fetchall()

    assert v1_after == v1_before
    assert versions == [(version,) for version in range(1, db.LATEST_SCHEMA_VERSION + 1)]
    assert project == ("proj_old", "preserved")
    assert facts == [("f001", "old fact"), ("origin", "old origin")]
    assert sources == []


def test_startup_rejects_v1_prefix_as_pending_without_mutation(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v1-pending.db"
    _leave_exact_v1_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        before = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()

    with pytest.raises(db.SchemaMigrationError, match="migration 2 is pending"):
        db.configure(path)

    with sqlite3.connect(path) as conn:
        after = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_after = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
    assert after == before
    assert migrations_after == migrations_before


def test_v2_failure_rolls_back_v2_but_preserves_committed_v1(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v2-rollback.db"
    _leave_exact_v1_database(path, monkeypatch)

    with sqlite3.connect(path) as conn:
        rows = conn.execute(
            "SELECT version, source_commit, migration_checksum FROM schema_migrations"
        ).fetchall()
        tables = {
            row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        indexes = {
            row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            )
        }
    assert rows == [(1, db.R1_SOURCE_COMMIT, db.R1_MIGRATION_CHECKSUM)]
    assert "fact_sources" not in tables
    assert "fact_sources_by_source" not in indexes

    assert db.migrate(path) is True
    assert db.migrate(path) is False


def _leave_exact_v2_database(path, monkeypatch) -> None:
    def fail_v3(conn: sqlite3.Connection) -> None:
        conn.execute(db.V3_MIGRATION_STATEMENTS[0])
        raise RuntimeError("injected V3 failure")

    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v3_migration", fail_v3)
        with pytest.raises(RuntimeError, match="injected V3 failure"):
            db.migrate(path)
    assert db._db_path is None


def test_v2_prefix_upgrade_applies_pending_migrations_and_preserves_prefix(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v2-prefix.db"
    _leave_exact_v2_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        prefix_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        conn.execute(
            "INSERT INTO projects (id, title, created_at) VALUES ('preserved', 'v2', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO facts (id, project_id, description) VALUES ('f1', 'preserved', 'unchanged')"
        )
        project_before = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = 'preserved'"
        ).fetchone()
        events_before = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = 'preserved'"
        ).fetchone()[0]

    assert db.migrate(path) is True
    with sqlite3.connect(path) as conn:
        prefix_after = conn.execute(
            "SELECT * FROM schema_migrations WHERE version <= 2 ORDER BY version"
        ).fetchall()
        versions = conn.execute(
            "SELECT version FROM schema_migrations ORDER BY version"
        ).fetchall()
        fact = conn.execute(
            "SELECT description FROM facts WHERE id = 'f1' AND project_id = 'preserved'"
        ).fetchone()
        project_after = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = 'preserved'"
        ).fetchone()
        events_after = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = 'preserved'"
        ).fetchone()[0]
    assert prefix_after == prefix_before
    assert versions == [(version,) for version in range(1, db.LATEST_SCHEMA_VERSION + 1)]
    assert fact == ("unchanged",)
    assert project_after == project_before
    assert events_after == events_before == 0


def test_startup_rejects_v2_prefix_as_v3_pending_without_mutation(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v2-pending.db"
    _leave_exact_v2_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        before = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()

    with pytest.raises(db.SchemaMigrationError, match="migration 3 is pending"):
        db.configure(path)

    with sqlite3.connect(path) as conn:
        after = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_after = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
    assert after == before
    assert migrations_after == migrations_before


def test_v3_failure_rolls_back_schema_and_version_but_preserves_v2(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v3-rollback.db"
    _leave_exact_v2_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        versions = conn.execute(
            "SELECT version FROM schema_migrations ORDER BY version"
        ).fetchall()
        objects = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'index', 'trigger')"
            )
        }
    assert versions == [(1,), (2,)]
    assert "evidence_condition_versions" not in objects
    assert "fact_condition_assertions" not in objects
    assert db.migrate(path) is True


def _leave_exact_v3_database(path, monkeypatch) -> None:
    def fail_v4(conn: sqlite3.Connection) -> None:
        for statement in db.V4_MIGRATION_STATEMENTS[:11]:
            conn.execute(statement)
        raise RuntimeError("injected V4 failure")

    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v4_migration", fail_v4)
        with pytest.raises(RuntimeError, match="injected V4 failure"):
            db.migrate(path)
    assert db._db_path is None


def test_v4_failure_rolls_back_guard_replacement_and_v3_prefix(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v4-rollback.db"
    _leave_exact_v3_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        prefix = conn.execute(
            "SELECT version, source_commit, migration_checksum "
            "FROM schema_migrations ORDER BY version"
        ).fetchall()
        guards = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name IN ('evidence_events_insert_guard', "
            "'evidence_events_negative_one_guard', 'evidence_events_update_guard', "
            "'evidence_events_delete_guard') ORDER BY name"
        ).fetchall()
        relation_index = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'index' "
            "AND name = 'evidence_relation_events_by_project'"
        ).fetchone()
        preflight = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' "
            "AND name = 'v4_relation_event_preflight'"
        ).fetchone()
        temp_preflight = conn.execute(
            "SELECT 1 FROM sqlite_temp_master WHERE type = 'table' "
            "AND name = 'v4_relation_event_preflight'"
        ).fetchone()
    expected_guards = sorted(
        (statement.split()[2], statement)
        for statement in db.V3_MIGRATION_STATEMENTS
        if statement.startswith("CREATE TRIGGER evidence_events_")
    )
    assert prefix == [
        (db.R1_SCHEMA_VERSION, db.R1_SOURCE_COMMIT, db.R1_MIGRATION_CHECKSUM),
        (db.V2_SCHEMA_VERSION, db.V2_SOURCE_ID, db.V2_MIGRATION_CHECKSUM),
        (db.V3_SCHEMA_VERSION, db.V3_SOURCE_ID, db.V3_MIGRATION_CHECKSUM),
    ]
    assert guards == expected_guards
    assert relation_index is None
    assert preflight is temp_preflight is None
    assert db.migrate(path) is True


def test_v4_rejects_preexisting_relation_tag_at_negative_rowid_transactionally(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v4-relation-preflight.db"
    _leave_exact_v3_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'v3', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO events(rowid, project_id, event_seq, type, actor_id, created_at, "
            "payload_json) VALUES (-1, 'p1', 1, 'evidence.relation.supersedes', "
            "'user:test', '2026-01-01T00:00:00Z', '{}')"
        )
        prefix_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        guards_before = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name LIKE 'evidence_events_%' ORDER BY name"
        ).fetchall()

    with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
        db.migrate(path)
    assert db._db_path is None

    with sqlite3.connect(path) as conn:
        prefix_after = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        guards_after = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name LIKE 'evidence_events_%' ORDER BY name"
        ).fetchall()
        inherited = conn.execute(
            "SELECT rowid, type FROM events WHERE project_id = 'p1' AND event_seq = 1"
        ).fetchone()
        relation_index = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'index' "
            "AND name = 'evidence_relation_events_by_project'"
        ).fetchone()
    assert prefix_after == prefix_before
    assert guards_after == guards_before
    assert inherited == (-1, "evidence.relation.supersedes")
    assert relation_index is None


def test_v4_relation_guards_index_and_project_cascade(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v4-guards.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)
    with db.get_conn() as conn:
        conn.execute("PRAGMA recursive_triggers=OFF")
        conn.execute(
            "INSERT INTO projects (id, title, created_at) VALUES "
            "('p1', 'one', '2026-01-01T00:00:00Z')"
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, ?, 'user:test', '2026-01-01T00:00:00Z', '{}')",
            [(1, "evidence.relation.conflict_candidate"), (2, "test")],
        )
        relation_rowid = conn.execute(
            "SELECT rowid FROM events WHERE project_id = 'p1' AND event_seq = 1"
        ).fetchone()[0]
        for statement in (
            "UPDATE events SET payload_json = '{\"changed\":true}' "
            "WHERE project_id = 'p1' AND event_seq = 1",
            "DELETE FROM events WHERE project_id = 'p1' AND event_seq = 1",
            "REPLACE INTO events VALUES ('p1', 1, 'test', NULL, 'user:test', "
            "'2026-01-01T00:00:00Z', '{}')",
            f"INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
            f"actor_id, created_at, payload_json) VALUES ({relation_rowid}, 'p1', 3, 'test', "
            "NULL, 'user:test', '2026-01-01T00:00:00Z', '{}')",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="evidence event"):
                conn.execute(statement)
        with pytest.raises(sqlite3.IntegrityError, match="rowid -1"):
            conn.execute(
                "INSERT INTO events(rowid, project_id, event_seq, type, actor_id, created_at, "
                "payload_json) VALUES (-1, 'p1', 3, 'evidence.relation.supersedes', "
                "'user:test', '2026-01-01T00:00:00Z', '{}')"
            )
        index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'evidence_relation_events_by_project'"
        ).fetchone()[0]
        conn.execute("DELETE FROM projects WHERE id = 'p1'")
        remaining = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = 'p1'"
        ).fetchone()[0]
    assert "evidence.relation.supersedes" in index_sql
    assert remaining == 0


def _leave_exact_v4_database(path, monkeypatch) -> None:
    def fail_v5(_conn: sqlite3.Connection) -> None:
        raise RuntimeError("injected V5 failure")

    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v5_migration", fail_v5)
        with pytest.raises(RuntimeError, match="injected V5 failure"):
            db.migrate(path)
    assert db._db_path is None


def test_v4_prefix_upgrade_applies_v5_without_data_or_revision_changes(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v4-prefix.db"
    _leave_exact_v4_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'preserved', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, payload_json) "
            "VALUES ('p1', 1, 'test.unrelated', 'test', '2026-01-01T00:00:00Z', '{}')"
        )
        conn.execute("UPDATE projects SET event_seq = 1 WHERE id = 'p1'")
        prefix_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        project_before = conn.execute(
            "SELECT * FROM projects WHERE id = 'p1'"
        ).fetchone()
        event_before = conn.execute(
            "SELECT * FROM events WHERE project_id = 'p1'"
        ).fetchone()
        relation_index_before = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'evidence_relation_events_by_project'"
        ).fetchone()[0]

    assert db.migrate(path) is True
    with sqlite3.connect(path) as conn:
        prefix_after = conn.execute(
            "SELECT * FROM schema_migrations WHERE version <= 4 ORDER BY version"
        ).fetchall()
        v5 = conn.execute(
            "SELECT version, source_commit, migration_checksum FROM schema_migrations "
            "WHERE version = 5"
        ).fetchone()
        project_after = conn.execute(
            "SELECT * FROM projects WHERE id = 'p1'"
        ).fetchone()
        event_after = conn.execute(
            "SELECT * FROM events WHERE project_id = 'p1'"
        ).fetchone()
        relation_index_after = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'evidence_relation_events_by_project'"
        ).fetchone()[0]
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
        foreign_keys = conn.execute("PRAGMA foreign_key_check").fetchall()

    assert prefix_after == prefix_before
    assert v5 == (5, db.V5_SOURCE_ID, db.V5_MIGRATION_CHECKSUM)
    assert tuple(project_after)[:-3] == tuple(project_before)
    assert tuple(project_after)[-3:] == (1, "active", 0)
    assert event_after == event_before
    assert relation_index_after == relation_index_before
    assert integrity == "ok"
    assert foreign_keys == []


def test_startup_rejects_v4_prefix_as_v5_pending_without_mutation(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v4-pending.db"
    _leave_exact_v4_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        before = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()

    with pytest.raises(db.SchemaMigrationError, match="migration 5 is pending"):
        db.configure(path)

    with sqlite3.connect(path) as conn:
        after = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_after = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
    assert after == before
    assert migrations_after == migrations_before


def test_v5_failure_after_complete_executor_rolls_back_exact_v4_schema(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v5-rollback.db"
    _leave_exact_v4_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        prefix_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        schema_before = conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "ORDER BY type, name"
        ).fetchall()

    real_executor = db._execute_v5_migration

    def fail_after_complete_executor(conn: sqlite3.Connection) -> None:
        real_executor(conn)
        raise RuntimeError("injected failure after complete V5 executor")

    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v5_migration", fail_after_complete_executor)
        with pytest.raises(RuntimeError, match="after complete V5 executor"):
            db.migrate(path)
    assert db._db_path is None

    with sqlite3.connect(path) as conn:
        prefix_after = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        schema_after = conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "ORDER BY type, name"
        ).fetchall()
        v5_indexes = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name IN "
            "('model_conflict_candidate_events_by_project', "
            "'model_conflict_parent_events_by_project')"
        ).fetchall()
    assert prefix_after == prefix_before
    assert schema_after == schema_before
    assert v5_indexes == []
    assert db.migrate(path) is True


def _leave_exact_v5_database(path, monkeypatch) -> None:
    def fail_v6(_conn: sqlite3.Connection) -> None:
        raise RuntimeError("injected V6 failure")

    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v6_migration", fail_v6)
        with pytest.raises(RuntimeError, match="injected V6 failure"):
            db.migrate(path)
    assert db._db_path is None


def test_v5_prefix_upgrade_applies_additive_v6_without_data_or_revision_changes(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v5-to-v6.db"
    _leave_exact_v5_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects (id, title, status, bootstrap_enabled, created_at, protocol_mode, "
            "project_epoch, decide_generation, knowledge_revision, planning_revision, "
            "acknowledged_knowledge_revision, event_seq, acknowledged_decision_event_seq) "
            "VALUES ('p1', 'preserved', 'active', 1, '2026-01-01T00:00:00Z', 'strict_v1', "
            "2, 3, 4, 5, 4, 2, 1)"
        )
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES ('e1', 'p1', 'decide', 'worker', 'service:dispatcher', 2, 3, 'succeeded', 0)"
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, ?, 'e1', 'service:dispatcher', '2026-01-01T00:00:00Z', '{}')",
            [(1, "decision.applied"), (2, "decision.incomplete")],
        )
        prefix_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        project_before = conn.execute("SELECT * FROM projects WHERE id = 'p1'").fetchone()
        events_before = conn.execute(
            "SELECT * FROM events WHERE project_id = 'p1' ORDER BY event_seq"
        ).fetchall()

    def stop_after_v6(_conn: sqlite3.Connection) -> None:
        raise RuntimeError("inspect exact V6 prefix")

    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v7_migration", stop_after_v6)
        with pytest.raises(RuntimeError, match="inspect exact V6 prefix"):
            db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        prefix_after = conn.execute(
            "SELECT * FROM schema_migrations WHERE version <= 5 ORDER BY version"
        ).fetchall()
        v6 = conn.execute(
            "SELECT version, source_commit, migration_checksum FROM schema_migrations WHERE version = 6"
        ).fetchone()
        project_after = conn.execute("SELECT * FROM projects WHERE id = 'p1'").fetchone()
        events_after = conn.execute(
            "SELECT * FROM events WHERE project_id = 'p1' ORDER BY event_seq"
        ).fetchall()
        index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'model_terminal_events_by_execution'"
        ).fetchone()[0]
        plan = conn.execute(
            "EXPLAIN QUERY PLAN " + automation._APPLY_REPLAY_TERMINAL_EVENTS_QUERY,
            ("p1", "e1"),
        ).fetchall()

    assert prefix_after == prefix_before
    assert v6 == (6, db.V6_SOURCE_ID, db.V6_MIGRATION_CHECKSUM)
    assert project_after == project_before
    assert events_after == events_before
    assert "project_id, execution_id, event_seq" in index_sql
    assert "execution_id IS NOT NULL" in index_sql
    assert "type IN ('decision.applied', 'decision.incomplete')" in index_sql
    assert any("model_terminal_events_by_execution" in row[3] for row in plan), plan
    assert db.migrate(path) is True
    assert db.migrate(path) is False


def test_startup_rejects_v5_prefix_as_v6_pending_without_mutation(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v6-pending.db"
    _leave_exact_v5_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        before = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()

    with pytest.raises(db.SchemaMigrationError, match="migration 6 is pending"):
        db.configure(path)

    with sqlite3.connect(path) as conn:
        after = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_after = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
    assert after == before
    assert migrations_after == migrations_before


def test_v6_failure_after_complete_executor_rolls_back_and_rerun_succeeds(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v6-rollback.db"
    _leave_exact_v5_database(path, monkeypatch)
    real_executor = db._execute_v6_migration

    def fail_after_complete_executor(conn: sqlite3.Connection) -> None:
        real_executor(conn)
        raise RuntimeError("injected failure after complete V6 executor")

    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v6_migration", fail_after_complete_executor)
        with pytest.raises(RuntimeError, match="after complete V6 executor"):
            db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT version FROM schema_migrations ORDER BY version"
        ).fetchall() == [(1,), (2,), (3,), (4,), (5,)]
        assert conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'index' "
            "AND name = 'model_terminal_events_by_execution'"
        ).fetchone() is None

    assert db.migrate(path) is True


def _leave_exact_v6_database(path, monkeypatch) -> None:
    def fail_v7(_conn: sqlite3.Connection) -> None:
        raise RuntimeError("injected V7 failure")

    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v7_migration", fail_v7)
        with pytest.raises(RuntimeError, match="injected V7 failure"):
            db.migrate(path)
    assert db._db_path is None


def test_v6_prefix_upgrade_adds_exact_v7_lookup_index_and_preserves_rows(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v6-to-v7.db"
    _leave_exact_v6_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'preserved', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES ('p1', 1, "
            "'evidence.relation.model_conflict_candidate', 'e1', 'service:test', "
            "'2026-01-01T00:00:00Z', '{}')"
        )
        conn.execute("UPDATE projects SET event_seq = 1 WHERE id = 'p1'")
        prefix_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        rows_before = conn.execute("SELECT * FROM events").fetchall()

    assert db.migrate(path) is True
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT * FROM schema_migrations WHERE version <= 6 ORDER BY version"
        ).fetchall() == prefix_before
        assert conn.execute("SELECT * FROM events").fetchall() == rows_before
        assert conn.execute(
            "SELECT version, source_commit, migration_checksum FROM schema_migrations "
            "WHERE version = 7"
        ).fetchone() == (7, db.V7_SOURCE_ID, db.V7_MIGRATION_CHECKSUM)
        index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'model_conflict_children_by_execution'"
        ).fetchone()[0]
        assert "INDEXED BY" not in automation._MODEL_CHILD_EVENT_SEQS_QUERY
        plan = conn.execute(
            "EXPLAIN QUERY PLAN " + automation._MODEL_CHILD_EVENT_SEQS_QUERY,
            ("p1", "e1"),
        ).fetchall()
    assert "project_id, execution_id, event_seq" in index_sql
    assert "execution_id IS NOT NULL" in index_sql
    assert "type = 'evidence.relation.model_conflict_candidate'" in index_sql
    assert any("model_conflict_children_by_execution" in row[3] for row in plan), plan
    assert db.migrate(path) is False


def test_startup_rejects_v6_prefix_as_v7_pending_without_mutation(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v7-pending.db"
    _leave_exact_v6_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        before = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
    with pytest.raises(db.SchemaMigrationError, match="migration 7 is pending"):
        db.configure(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall() == before
        assert conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall() == migrations_before


def test_v7_failure_rolls_back_index_and_rerun_succeeds(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v7-rollback.db"
    _leave_exact_v6_database(path, monkeypatch)
    real_executor = db._execute_v7_migration

    def fail_after_complete_executor(conn: sqlite3.Connection) -> None:
        real_executor(conn)
        raise RuntimeError("injected failure after complete V7 executor")

    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v7_migration", fail_after_complete_executor)
        with pytest.raises(RuntimeError, match="after complete V7 executor"):
            db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT version FROM schema_migrations ORDER BY version"
        ).fetchall() == [(1,), (2,), (3,), (4,), (5,), (6,)]
        assert conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'index' "
            "AND name = 'model_conflict_children_by_execution'"
        ).fetchone() is None
    assert db.migrate(path) is True


def _leave_exact_v7_database(path, monkeypatch) -> None:
    def fail_v8(_conn: sqlite3.Connection) -> None:
        raise RuntimeError("injected V8 failure")

    monkeypatch.setattr(db, "_db_path", None)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v8_migration", fail_v8)
        with pytest.raises(RuntimeError, match="injected V8 failure"):
            db.migrate(path)
    assert db._db_path is None


def test_v7_prefix_upgrade_adds_general_v8_execution_lookup_and_preserves_rows(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v7-to-v8.db"
    _leave_exact_v7_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'preserved', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES ('e1', 'p1', 'decide', 'worker', 'service:test', 0, 0, 'succeeded', 0)"
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES "
            "('p1', 1, 'decision.continue_required', 'e1', 'service:test', "
            "'2026-01-01T00:00:00Z', '{}')"
        )
        conn.execute("UPDATE projects SET event_seq = 1 WHERE id = 'p1'")
        prefix_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        rows_before = conn.execute("SELECT * FROM events").fetchall()

    assert db.migrate(path) is True
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT * FROM schema_migrations WHERE version <= 7 ORDER BY version"
        ).fetchall() == prefix_before
        assert conn.execute("SELECT * FROM events").fetchall() == rows_before
        assert conn.execute(
            "SELECT version, source_commit, migration_checksum FROM schema_migrations "
            "WHERE version = 8"
        ).fetchone() == (8, db.V8_SOURCE_ID, db.V8_MIGRATION_CHECKSUM)
        index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'events_by_execution'"
        ).fetchone()[0]
        assert "INDEXED BY" not in automation._APPLY_REPLAY_CONTINUATION_EVENTS_QUERY
        assert "INDEXED BY" not in automation._APPLY_EVENT_STORAGE_ALIAS_PROBE_QUERY
        assert "CAST(" not in automation._APPLY_EVENT_STORAGE_ALIAS_PROBE_QUERY
        terminal_plan = conn.execute(
            "EXPLAIN QUERY PLAN " + automation._APPLY_REPLAY_TERMINAL_EVENTS_QUERY,
            ("p1", "e1"),
        ).fetchall()
        continuation_plan = conn.execute(
            "EXPLAIN QUERY PLAN " + automation._APPLY_REPLAY_CONTINUATION_EVENTS_QUERY,
            ("p1", "e1"),
        ).fetchall()
        alias_plan = conn.execute(
            "EXPLAIN QUERY PLAN " + automation._APPLY_EVENT_STORAGE_ALIAS_PROBE_QUERY,
            (b"p1", "e1", "decision.applied"),
        ).fetchall()
    assert "project_id, execution_id, event_seq" in index_sql
    assert "execution_id IS NOT NULL" in index_sql
    assert " type " not in index_sql
    assert "type IN ('decision.applied', 'decision.incomplete')" in (
        automation._APPLY_REPLAY_TERMINAL_EVENTS_QUERY
    )
    assert any(
        index in row[3]
        for row in terminal_plan
        for index in ("model_terminal_events_by_execution", "events_by_execution")
    ), terminal_plan
    assert any("events_by_execution" in row[3] for row in continuation_plan), continuation_plan
    assert any("events_by_execution" in row[3] for row in alias_plan), alias_plan
    assert db.migrate(path) is False


def test_startup_rejects_v7_prefix_as_v8_pending_without_mutation(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v8-pending.db"
    _leave_exact_v7_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        before = conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall()
        migrations_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
    with pytest.raises(db.SchemaMigrationError, match="migration 8 is pending"):
        db.configure(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
        ).fetchall() == before
        assert conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall() == migrations_before


def test_v8_failure_rolls_back_index_and_rerun_succeeds(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v8-rollback.db"
    _leave_exact_v7_database(path, monkeypatch)
    real_executor = db._execute_v8_migration

    def fail_after_complete_executor(conn: sqlite3.Connection) -> None:
        real_executor(conn)
        raise RuntimeError("injected failure after complete V8 executor")

    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v8_migration", fail_after_complete_executor)
        with pytest.raises(RuntimeError, match="after complete V8 executor"):
            db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT version FROM schema_migrations ORDER BY version"
        ).fetchall() == [(1,), (2,), (3,), (4,), (5,), (6,), (7,)]
        assert conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'index' "
            "AND name = 'events_by_execution'"
        ).fetchone() is None
    assert db.migrate(path) is True
    assert db.migrate(path) is False


def _rewind_to_v8_schema(conn: sqlite3.Connection) -> None:
    rewind_v12_test_fact_schema(conn)
    conn.execute("ALTER TABLE executions DROP COLUMN decision_heartbeat_tip_json")
    conn.execute("DELETE FROM schema_migrations WHERE version IN (9, 10, 11)")
    conn.execute(
        "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_project_epoch"
    )
    conn.execute(
        "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_status"
    )
    conn.execute(
        "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_event_seq"
    )
    conn.execute("DROP TABLE vulnerability_identity_material")


def test_v8_product_identity_upgrade_freezes_projection_before_reproject_and_is_idempotent(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v8-product-identity.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path) is True
    with sqlite3.connect(path) as conn:
        _rewind_to_v8_schema(conn)
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'upgrade', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO facts (id, project_id, description) "
            "VALUES ('f1', 'p1', '원본 사실')"
        )
        conn.execute(
            "INSERT INTO findings "
            "(id, project_id, title, description, severity, kind, data_json, fact_id, created_at) "
            "VALUES ('finding-a', 'p1', '原始标题', '原始描述', 'high', "
            "'vulnerability', '{\"report_enrichment\":{\"title\":\"한국어 제목\"}}', "
            "'f1', '2026-01-01T00:00:01Z')"
        )
        conn.execute(
            "INSERT INTO vulnerabilities "
            "(id, project_id, fact_id, finding_id, title, description, severity, "
            "discovered_at, evidence_json) VALUES "
            "('old-v1', 'p1', 'f1', 'finding-a', 'Legacy Stable Title', "
            "'Legacy description', 'high', '2026-01-01T00:00:01Z', "
            "'[\"Legacy confirmation\"]')"
        )

    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 9 is pending"):
        db.configure(path)
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' "
            "AND name = 'vulnerability_identity_material'"
        ).fetchone() is None

    assert db.migrate(path) is True
    with db.get_conn() as conn:
        frozen = conn.execute(
            "SELECT title, description, evidence_json, severity, discovered_at, "
            "legacy_order, is_pre_v9 FROM vulnerability_identity_material "
            "WHERE project_id = 'p1' AND finding_id = 'finding-a'"
        ).fetchone()
        projection = conn.execute(
            "SELECT title, description FROM vulnerabilities "
            "WHERE project_id = 'p1' AND finding_id = 'finding-a'"
        ).fetchone()
        migration = conn.execute(
            "SELECT source_commit, migration_checksum FROM schema_migrations "
            "WHERE version = 9"
        ).fetchone()
    assert tuple(frozen) == (
        "Legacy Stable Title",
        "Legacy description",
        '["Legacy confirmation"]',
        "high",
        "2026-01-01T00:00:01Z",
        0,
        1,
    )
    assert tuple(projection) == ("原始标题", "原始描述")
    assert tuple(migration) == (db.V9_SOURCE_ID, db.V9_MIGRATION_CHECKSUM)

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET title = '변경된 제목', "
            "data_json = '{\"report_enrichment\":{\"title\":\"새 한국어 제목\"}}' "
            "WHERE project_id = 'p1' AND id = 'finding-a'"
        )
        sync_project_findings(conn, "p1")
    assert db.migrate(path) is False
    with db.get_conn() as conn:
        frozen_after = conn.execute(
            "SELECT title, description, evidence_json, severity, discovered_at, "
            "legacy_order, is_pre_v9 FROM vulnerability_identity_material "
            "WHERE project_id = 'p1' AND finding_id = 'finding-a'"
        ).fetchone()
    assert tuple(frozen_after) == tuple(frozen)


def test_v8_collision_owner_uses_legacy_merged_report_score(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v8-merged-collision.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path) is True
    with sqlite3.connect(path) as conn:
        _rewind_to_v8_schema(conn)
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'collision', '2026-01-01T00:00:00Z')"
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES (?, 'p1', ?)",
            [("f1", "a1"), ("f2", "a2"), ("f3", "b")],
        )
        conn.executemany(
            "INSERT INTO findings "
            "(id, project_id, title, description, severity, kind, data_json, fact_id, created_at) "
            "VALUES (?, 'p1', ?, ?, 'high', 'vulnerability', '{}', ?, ?)",
            [
                ("finding-a1", "组甲", "已成功验证", "f1", "2026-01-01T00:00:01Z"),
                ("finding-a2", "组甲", "补充证据", "f2", "2026-01-01T00:00:02Z"),
                ("finding-b", "组乙", "已成功验证，已确认", "f3", "2026-01-01T00:00:03Z"),
            ],
        )
        # This legacy group really does map to one strict problem. Title alone cannot establish it.
        conn.execute(
            "UPDATE findings SET data_json = ? WHERE project_id = 'p1' AND id IN ('finding-a1', 'finding-a2')",
            (json.dumps({"endpoint": "https://fixture.test/summary", "vulnerability_class": "exposure",
                         "permission_condition": "public"}),),
        )
        conn.executemany(
            "INSERT INTO vulnerabilities "
            "(id, project_id, fact_id, finding_id, title, description, severity, "
            "discovered_at, evidence_json) "
            "VALUES (?, 'p1', ?, ?, ?, ?, 'high', ?, ?)",
            [
                (
                    "old-a1", "f1", "finding-a1", "组甲", "已成功验证",
                    "2026-01-01T00:00:01Z", "[]",
                ),
                (
                    "old-a2", "f2", "finding-a2", "组甲", "补充证据",
                    "2026-01-01T00:00:02Z", '["uid=0"]',
                ),
                (
                    "old-b", "f3", "finding-b", "组乙", "已成功验证，已确认",
                    "2026-01-01T00:00:03Z", "[]",
                ),
            ],
        )

    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path) is True
    from cairn.server.routers.vulnerabilities import (
        list_vulnerabilities,
        vulnerability_report,
    )

    merged = list_vulnerabilities(severity=None, project_id="p1", status=None)
    assert len(merged) == 2
    group_a = next(item for item in merged if item.title == "组甲")
    group_b = next(item for item in merged if item.title == "组乙")
    assert group_a.id == "vuln_p1_title"
    assert group_b.id.startswith("vuln_p1_title~")
    report = vulnerability_report("vuln_p1_title", use_model=False)
    assert report.title == "组甲"
    assert set(group_a.related_fact_ids) == {"f1", "f2"}


def test_v8_public_identity_cohorts_reject_a_later_bridge(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v8-bridge.db"
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path) is True
    with sqlite3.connect(path) as conn:
        _rewind_to_v8_schema(conn)
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'bridge', '2026-01-01T00:00:00Z')"
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES (?, 'p1', ?)",
            [("f1", "a"), ("f2", "b"), ("f3", "c")],
        )
        rows = [
            (
                "finding-a", "Group A", "RCE 已成功验证 http://example.test/demo-a",
                "critical", "f1", "2026-01-01T00:00:01Z",
            ),
            (
                "finding-b", "Group B", "RCE 已成功验证 http://example.test/demo_a",
                "high", "f2", "2026-01-01T00:00:02Z",
            ),
            (
                "finding-c", "Group C", "RCE 已成功验证 http://example.test/demo.a",
                "low", "f3", "2026-01-01T00:00:03Z",
            ),
        ]
        conn.executemany(
            "INSERT INTO findings "
            "(id, project_id, title, description, severity, kind, data_json, fact_id, created_at) "
            "VALUES (?, 'p1', ?, ?, ?, 'vulnerability', '{}', ?, ?)",
            rows,
        )
        conn.executemany(
            "INSERT INTO vulnerabilities "
            "(id, project_id, fact_id, finding_id, title, description, severity, "
            "discovered_at, evidence_json) "
            "VALUES (?, 'p1', ?, ?, ?, ?, ?, ?, '[]')",
            [
                (f"old-{index}", fact_id, finding_id, title, description, severity, created_at)
                for index, (
                    finding_id, title, description, severity, fact_id, created_at
                ) in enumerate(rows, start=1)
            ],
        )

    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path) is True
    from cairn.server.routers.vulnerabilities import (
        list_vulnerabilities,
        update_vulnerability_status,
        vulnerability_report,
    )
    from cairn.server.vulnerabilities_models import VulnerabilityStatusUpdate

    issued = list_vulnerabilities(severity=None, project_id="p1", status=None)
    issued_ids = {item.title: item.id for item in issued}
    assert issued_ids["Group A"] == "vuln_p1_remote_command_execution_path_demo_a"
    assert issued_ids["Group B"].startswith(
        "vuln_p1_remote_command_execution_path_demo_a~"
    )

    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description) "
            "VALUES ('f4', 'p1', 'bridge')"
        )
        conn.execute(
            "INSERT INTO findings "
            "(id, project_id, title, description, severity, kind, data_json, fact_id, created_at) "
            "VALUES ('finding-bridge', 'p1', 'Bridge', "
            "'RCE bridge http://example.test/demo-a http://example.test/demo_a', "
            "'medium', 'vulnerability', '{}', 'f4', '2026-01-01T00:00:04Z')"
        )
        sync_project_findings(conn, "p1")

    after = list_vulnerabilities(severity=None, project_id="p1", status=None)
    after_ids = {item.title: item.id for item in after}
    assert after_ids["Group A"] == issued_ids["Group A"]
    assert after_ids["Group B"] == issued_ids["Group B"]
    assert vulnerability_report(issued_ids["Group A"], use_model=False).title == "Group A"
    assert vulnerability_report(issued_ids["Group B"], use_model=False).title == "Group B"

    update_vulnerability_status(
        issued_ids["Group A"], VulnerabilityStatusUpdate(status="ignored")
    )
    reviewed = list_vulnerabilities(severity=None, project_id="p1", status=None)
    assert {item.title: item.status for item in reviewed} == {
        "Group A": "ignored",
        "Group B": "confirmed",
        "Bridge": "confirmed",
        "Group C": "confirmed",
    }


@pytest.mark.parametrize(
    ("event_type", "payload"),
    [
        ("evidence.relation.model_conflict_candidate", "{}"),
        ("decision.applied", '{"model_conflict_batch":{}}'),
        ("decision.incomplete", '{"model_conflict_batch":{"version":1}}'),
    ],
)
def test_v5_preflight_rejects_reserved_rows_including_rowid_negative_one(
    tmp_path, monkeypatch, event_type: str, payload: str,
) -> None:
    path = tmp_path / (event_type.replace(".", "-") + ".db")
    _leave_exact_v4_database(path, monkeypatch)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'preflight', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO events (rowid, project_id, event_seq, type, actor_id, created_at, "
            "payload_json) VALUES (-1, 'p1', 1, ?, 'test', '2026-01-01T00:00:00Z', ?)",
            (event_type, payload),
        )
        prefix_before = conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall()
        guards_before = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name LIKE 'evidence_events_%' ORDER BY name"
        ).fetchall()

    with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
        db.migrate(path)
    assert db._db_path is None

    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT * FROM schema_migrations ORDER BY version"
        ).fetchall() == prefix_before
        assert conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' "
            "AND name LIKE 'evidence_events_%' ORDER BY name"
        ).fetchall() == guards_before
        assert conn.execute(
            "SELECT rowid, type, payload_json FROM events WHERE project_id = 'p1'"
        ).fetchone() == (-1, event_type, payload)
        assert conn.execute(
            "SELECT 1 FROM sqlite_master "
            "WHERE name = 'model_conflict_parent_events_by_project'"
        ).fetchone() is None


def test_v5_guards_model_rows_marked_parents_indexes_and_project_cascade(
    tmp_path, monkeypatch,
) -> None:
    path = tmp_path / "v5-guards.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)
    marked = '{"model_conflict_batch":{}}'
    with db.get_conn() as conn:
        conn.execute("PRAGMA recursive_triggers=OFF")
        conn.execute(
            "INSERT INTO projects (id, title, created_at) "
            "VALUES ('p1', 'guarded', '2026-01-01T00:00:00Z')"
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, ?, 'test', '2026-01-01T00:00:00Z', ?)",
            [
                (1, "evidence.relation.model_conflict_candidate", "{}"),
                (2, "decision.applied", marked),
                (3, "decision.incomplete", "{}"),
                (4, "decision.applied", '{"model_conflict_batch":[]}'),
                (5, "decision.applied", "{"),
                (6, "test.unrelated", "{}"),
            ],
        )
        model_rowid = conn.execute(
            "SELECT rowid FROM events WHERE project_id = 'p1' AND event_seq = 1"
        ).fetchone()[0]
        parent_rowid = conn.execute(
            "SELECT rowid FROM events WHERE project_id = 'p1' AND event_seq = 2"
        ).fetchone()[0]

        blocked = (
            "UPDATE events SET payload_json = '{\"changed\":true}' "
            "WHERE project_id = 'p1' AND event_seq = 1",
            "UPDATE events SET type = 'test' WHERE project_id = 'p1' AND event_seq = 1",
            "UPDATE events SET payload_json = '{}' WHERE project_id = 'p1' AND event_seq = 2",
            "UPDATE events SET type = 'test' WHERE project_id = 'p1' AND event_seq = 2",
            "DELETE FROM events WHERE project_id = 'p1' AND event_seq = 1",
            "DELETE FROM events WHERE project_id = 'p1' AND event_seq = 2",
            "REPLACE INTO events VALUES ('p1', 1, 'test', NULL, 'test', "
            "'2026-01-01T00:00:00Z', '{}')",
            "REPLACE INTO events VALUES ('p1', 2, 'test', NULL, 'test', "
            "'2026-01-01T00:00:00Z', '{}')",
            f"INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
            f"actor_id, created_at, payload_json) VALUES ({model_rowid}, 'p1', 20, 'test', "
            "NULL, 'test', '2026-01-01T00:00:00Z', '{}')",
            f"INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
            f"actor_id, created_at, payload_json) VALUES ({parent_rowid}, 'p1', 21, 'test', "
            "NULL, 'test', '2026-01-01T00:00:00Z', '{}')",
            "UPDATE OR REPLACE events SET event_seq = 1 "
            "WHERE project_id = 'p1' AND event_seq = 6",
            "UPDATE OR REPLACE events SET event_seq = 2 "
            "WHERE project_id = 'p1' AND event_seq = 6",
            "UPDATE events SET rowid = -1, event_seq = 22 "
            "WHERE project_id = 'p1' AND event_seq = 1",
            "UPDATE events SET rowid = -1, event_seq = 23 "
            "WHERE project_id = 'p1' AND event_seq = 2",
            "UPDATE events SET type = 'evidence.relation.model_conflict_candidate' "
            "WHERE project_id = 'p1' AND event_seq = 6",
            "UPDATE events SET type = 'decision.incomplete', "
            f"payload_json = '{marked}' WHERE project_id = 'p1' AND event_seq = 6",
        )
        for statement in blocked:
            with pytest.raises(sqlite3.IntegrityError, match="evidence event"):
                conn.execute(statement)

        for event_type, payload in (
            ("evidence.relation.model_conflict_candidate", "{}"),
            ("decision.applied", marked),
        ):
            with pytest.raises(sqlite3.IntegrityError, match="rowid -1"):
                conn.execute(
                    "INSERT INTO events(rowid, project_id, event_seq, type, actor_id, created_at, "
                    "payload_json) VALUES (-1, 'p1', 30, ?, 'test', "
                    "'2026-01-01T00:00:00Z', ?)",
                    (event_type, payload),
                )

        conn.execute(
            "UPDATE events SET actor_id = 'changed' "
            "WHERE project_id = 'p1' AND event_seq IN (3, 4, 5, 6)"
        )
        conn.execute(
            "REPLACE INTO events VALUES ('p1', 3, 'decision.incomplete', NULL, 'changed', "
            "'2026-01-01T00:00:00Z', '{}')"
        )

        relation_index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'evidence_relation_events_by_project'"
        ).fetchone()[0]
        model_index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'model_conflict_candidate_events_by_project'"
        ).fetchone()[0]
        parent_index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND name = 'model_conflict_parent_events_by_project'"
        ).fetchone()[0]
        relation_history_plan = conn.execute(
            "EXPLAIN QUERY PLAN SELECT typeof(event_seq) AS event_seq_type, "
            "CAST(event_seq AS BLOB) AS event_seq_bytes FROM events "
            "WHERE project_id = ? AND type IN "
            "('evidence.relation.conflict_candidate', "
            "'evidence.relation.conflict_confirmed', 'evidence.relation.supersedes') "
            "ORDER BY event_seq LIMIT ?",
            ("p1", 1025),
        ).fetchall()
        relation_probe_plan = conn.execute(
            "EXPLAIN QUERY PLAN SELECT 1 FROM events WHERE project_id = ? AND type IN "
            "('evidence.relation.conflict_candidate', "
            "'evidence.relation.conflict_confirmed', 'evidence.relation.supersedes') "
            "LIMIT 1",
            ("p1",),
        ).fetchall()
        model_plan = conn.execute(
            "EXPLAIN QUERY PLAN SELECT event_seq FROM events "
            "WHERE project_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate' "
            "ORDER BY event_seq",
            ("p1",),
        ).fetchall()
        parent_plan = conn.execute(
            "EXPLAIN QUERY PLAN SELECT "
            "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
            "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes, "
            "typeof(type) AS type_type, CAST(type AS BLOB) AS type_bytes, "
            "typeof(execution_id) AS execution_id_type, CAST(execution_id AS BLOB) AS execution_id_bytes, "
            "typeof(actor_id) AS actor_id_type, CAST(actor_id AS BLOB) AS actor_id_bytes, "
            "typeof(created_at) AS created_at_type, CAST(created_at AS BLOB) AS created_at_bytes, "
            "typeof(payload_json) AS payload_json_type, CAST(payload_json AS BLOB) AS payload_json_bytes "
            "FROM events WHERE events.project_id = ? AND "
            f"{db.V5_MARKED_PARENT_EVENTS_PREDICATE} "
            "ORDER BY events.event_seq LIMIT ?",
            ("p1", 1025),
        ).fetchall()
        parent_probe_plan = conn.execute(
            "EXPLAIN QUERY PLAN SELECT 1 FROM events WHERE events.project_id = ? AND "
            f"{db.V5_MARKED_PARENT_EVENTS_PREDICATE} LIMIT 1",
            ("p1",),
        ).fetchall()
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
        conn.execute("DELETE FROM projects WHERE id = 'p1'")
        remaining = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = 'p1'"
        ).fetchone()[0]

    assert "evidence.relation.model_conflict_candidate" not in relation_index_sql
    assert relation_index_sql.count("evidence.relation.") == 3
    assert "evidence.relation.model_conflict_candidate" in model_index_sql
    assert "json_valid" in parent_index_sql
    assert "json_type" in parent_index_sql
    assert any(
        "evidence_relation_events_by_project" in row["detail"]
        for row in relation_history_plan
    )
    assert any(
        "evidence_relation_events_by_project" in row["detail"]
        for row in relation_probe_plan
    )
    assert any(
        "model_conflict_candidate_events_by_project" in row["detail"]
        for row in model_plan
    )
    assert any(
        "model_conflict_parent_events_by_project" in row["detail"]
        for row in parent_plan
    )
    assert any(
        "model_conflict_parent_events_by_project" in row["detail"]
        for row in parent_probe_plan
    )
    assert remaining == 0


def test_v3_append_only_generation_event_guards_and_project_cascade(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v3-constraints.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)
    scope = "ecs_" + "a" * 32
    other_scope = "ecs_" + "b" * 32
    forward_generation_scope = "ecs_" + "c" * 32
    forward_assertion_scope = "ecs_" + "d" * 32
    with db.get_conn() as conn:
        conn.execute("PRAGMA recursive_triggers=OFF")
        assert conn.execute("PRAGMA recursive_triggers").fetchone()[0] == 0
        conn.executemany(
            "INSERT INTO projects (id, title, created_at) VALUES (?, ?, '2026-01-01T00:00:00Z')",
            [("p1", "one"), ("p2", "two")],
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES ('f1', ?, 'fact')",
            [("p1",), ("p2",)],
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, ?, 'user:test', '2026-01-01T00:00:00Z', '{}')",
            [
                (1, "evidence.condition.bound"),
                (2, "evidence.condition.advanced"),
                (3, "evidence.condition.retracted"),
                (4, "test"),
                (5, "evidence.condition.bound"),
                (6, "evidence.condition.retracted"),
                (7, "evidence.condition.advanced"),
                (8, "evidence.condition.advanced"),
                (9, "test"),
                (10, "evidence.condition.advanced"),
                (11, "evidence.condition.bound"),
                (12, "evidence.condition.bound"),
                (13, "evidence.condition.bound"),
                (14, "evidence.condition.bound"),
            ],
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, payload_json) "
            "VALUES ('p2', ?, 'evidence.condition.bound', 'user:test', "
            "'2026-01-01T00:00:00Z', '{}')",
            [(1,), (2,)],
        )
        conn.execute(
            "INSERT INTO evidence_condition_versions VALUES ('p1', ?, 1, 'label', 1)",
            (scope,),
        )
        conn.execute(
            "INSERT INTO fact_condition_assertions VALUES ('p1', 'f1', 1, ?, 1)",
            (scope,),
        )
        conn.execute(
            "INSERT INTO evidence_condition_versions VALUES ('p1', ?, 2, 'label', 2)",
            (scope,),
        )
        conn.execute(
            "INSERT INTO fact_condition_assertions VALUES ('p1', 'f1', 3, NULL, NULL)"
        )

        invalid_version_rows = [
            (other_scope, 2, "label", 8),  # generation 2 cannot be first
            (other_scope, 1, "label", 9),  # generation 1 requires a bound event
            (scope, 3, "changed", 7),  # exact predecessor label is required
        ]
        for candidate in invalid_version_rows:
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO evidence_condition_versions VALUES ('p1', ?, ?, ?, ?)",
                    candidate,
                )
        invalid_assertion_rows = [
            ("p1", "f1", 4, scope, 1),  # unrelated event kind
            ("p1", "f1", 5, None, None),  # bind must carry a reference
            ("p1", "f1", 6, scope, 1),  # retract must carry nulls
        ]
        for candidate in invalid_assertion_rows:
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO fact_condition_assertions VALUES (?, ?, ?, ?, ?)",
                    candidate,
                )

        conn.execute(
            "INSERT INTO evidence_condition_versions VALUES ('p1', ?, 1, 'forward', 11)",
            (forward_generation_scope,),
        )
        with pytest.raises(sqlite3.IntegrityError, match="predecessor"):
            conn.execute(
                "INSERT INTO evidence_condition_versions VALUES ('p1', ?, 2, 'forward', 10)",
                (forward_generation_scope,),
            )
        conn.execute(
            "INSERT INTO evidence_condition_versions VALUES ('p1', ?, 1, 'forward ref', 13)",
            (forward_assertion_scope,),
        )
        with pytest.raises(sqlite3.IntegrityError, match="assertion event"):
            conn.execute(
                "INSERT INTO fact_condition_assertions VALUES ('p1', 'f1', 12, ?, 1)",
                (forward_assertion_scope,),
            )
        conn.execute(
            "INSERT INTO fact_condition_assertions VALUES ('p1', 'f1', 14, ?, 1)",
            (scope,),
        )

        for table in ("evidence_condition_versions", "fact_condition_assertions"):
            assert conn.execute(
                "SELECT wr FROM pragma_table_list WHERE name = ?", (table,)
            ).fetchone()[0] == 1
            with pytest.raises(sqlite3.OperationalError, match="no such column: rowid"):
                conn.execute(f"SELECT rowid FROM {table}").fetchall()

        evidence_rowid = conn.execute(
            "SELECT rowid FROM events WHERE project_id = 'p1' AND event_seq = 5"
        ).fetchone()[0]
        unrelated_rowid = conn.execute(
            "SELECT rowid FROM events WHERE project_id = 'p1' AND event_seq = 4"
        ).fetchone()[0]
        replacement_statements = (
            "UPDATE OR REPLACE events SET event_seq = 5 "
            "WHERE project_id = 'p1' AND event_seq = 4",
            f"UPDATE OR REPLACE events SET rowid = {evidence_rowid}, event_seq = 20 "
            "WHERE project_id = 'p1' AND event_seq = 4",
            f"INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
            f"actor_id, created_at, payload_json) VALUES ({evidence_rowid}, 'p1', 20, 'test', "
            "NULL, 'user:test', '2026-01-01T00:00:00Z', '{}')",
            f"INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
            f"actor_id, created_at, payload_json) VALUES ({unrelated_rowid}, 'p1', 20, "
            "'evidence.condition.bound', NULL, 'user:test', "
            "'2026-01-01T00:00:00Z', '{}')",
            "UPDATE events SET type = 'evidence.condition.bound' "
            "WHERE project_id = 'p1' AND event_seq = 4",
        )
        for statement in replacement_statements:
            with pytest.raises(sqlite3.IntegrityError, match="evidence event"):
                conn.execute(statement)
        conn.execute(
            "INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
            "actor_id, created_at, payload_json) VALUES (?, 'p1', 4, 'test.explicit', NULL, "
            "'user:changed', '2026-01-01T00:00:00Z', '{}')",
            (unrelated_rowid,),
        )
        conn.execute(
            "INSERT INTO events(rowid, project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (-1, 'p1', 20, 'test.negative-one', NULL, "
            "'user:test', '2026-01-01T00:00:00Z', '{}')"
        )
        conn.execute(
            "INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
            "actor_id, created_at, payload_json) VALUES (-1, 'p1', 21, "
            "'test.negative-one-replaced', NULL, 'user:test', "
            "'2026-01-01T00:00:00Z', '{}')"
        )
        with pytest.raises(sqlite3.IntegrityError, match="rowid -1"):
            conn.execute(
                "INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
                "actor_id, created_at, payload_json) VALUES (-1, 'p1', 22, "
                "'evidence.condition.bound', NULL, 'user:test', "
                "'2026-01-01T00:00:00Z', '{}')"
            )
        assert tuple(conn.execute(
            "SELECT event_seq, type FROM events WHERE rowid = -1"
        ).fetchone()) == (21, "test.negative-one-replaced")

        conn.execute(
            "INSERT INTO events(project_id, event_seq, type, execution_id, actor_id, created_at, "
            "payload_json) VALUES ('p1', 15, 'evidence.condition.bound', NULL, 'user:test', "
            "'2026-01-01T00:00:00Z', '{}')"
        )
        auto_evidence_rowid = conn.execute(
            "SELECT rowid FROM events WHERE project_id = 'p1' AND event_seq = 15"
        ).fetchone()[0]
        assert auto_evidence_rowid != -1
        with pytest.raises(sqlite3.IntegrityError, match="evidence event"):
            conn.execute(
                "INSERT OR REPLACE INTO events(rowid, project_id, event_seq, type, execution_id, "
                "actor_id, created_at, payload_json) VALUES (?, 'p1', 23, 'test', NULL, "
                "'user:test', '2026-01-01T00:00:00Z', '{}')",
                (auto_evidence_rowid,),
            )

        conn.execute(
            "UPDATE OR REPLACE events SET rowid = -1, event_seq = 24 "
            "WHERE project_id = 'p1' AND event_seq = 4"
        )
        conn.execute(
            "UPDATE events SET rowid = ?, event_seq = 4 "
            "WHERE project_id = 'p1' AND event_seq = 24",
            (unrelated_rowid,),
        )
        for statement in (
            "UPDATE OR REPLACE events SET rowid = -1, event_seq = 25, "
            "type = 'evidence.condition.bound' WHERE project_id = 'p1' AND event_seq = 4",
            "UPDATE OR REPLACE events SET rowid = -1, event_seq = 25 "
            "WHERE project_id = 'p1' AND event_seq = 15",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="evidence event"):
                conn.execute(statement)

        for statement in (
            "UPDATE evidence_condition_versions SET scope_label = 'changed' WHERE project_id = 'p1'",
            "UPDATE fact_condition_assertions SET generation = NULL WHERE project_id = 'p1'",
            "DELETE FROM evidence_condition_versions WHERE project_id = 'p1' AND generation = 2",
            "DELETE FROM fact_condition_assertions WHERE project_id = 'p1' AND event_seq = 3",
            "REPLACE INTO evidence_condition_versions VALUES ('p1', 'ecs_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 1, 'label', 1)",
            "REPLACE INTO fact_condition_assertions VALUES ('p1', 'f1', 1, 'ecs_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 1)",
        ):
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(statement)

        for statement in (
            "UPDATE events SET payload_json = '{\"knowledge_revision\":2}' WHERE project_id = 'p1' AND event_seq = 1",
            "UPDATE events SET payload_json = '{\"planning_revision\":2}' WHERE project_id = 'p1' AND event_seq = 1",
            "UPDATE events SET payload_json = '{}' WHERE project_id = 'p1' AND event_seq = 1",
            "UPDATE events SET type = 'test' WHERE project_id = 'p1' AND event_seq = 1",
            "UPDATE events SET actor_id = 'user:other' WHERE project_id = 'p1' AND event_seq = 1",
            "DELETE FROM events WHERE project_id = 'p1' AND event_seq = 1",
            "REPLACE INTO events VALUES ('p1', 1, 'test', NULL, 'user:test', '2026-01-01T00:00:00Z', '{}')",
            "REPLACE INTO events VALUES ('p1', 4, 'evidence.condition.bound', NULL, 'user:test', '2026-01-01T00:00:00Z', '{}')",
        ):
            with pytest.raises(sqlite3.IntegrityError, match="evidence event"):
                conn.execute(statement)
        conn.execute(
            "UPDATE events SET actor_id = 'user:changed', payload_json = '{\"ok\":true}' "
            "WHERE project_id = 'p1' AND event_seq = 4"
        )
        conn.execute(
            "REPLACE INTO events VALUES ('p1', 4, 'test.replaced', NULL, 'user:changed', "
            "'2026-01-01T00:00:00Z', '{\"ok\":true}')"
        )

        same_byte_nul = "ecs_" + "e" * 31 + "\x00"
        assert len(same_byte_nul.encode("utf-8")) == 36
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO evidence_condition_versions VALUES ('p2', ?, 1, 'label', 1)",
                (same_byte_nul,),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO fact_condition_assertions VALUES ('p2', 'f1', 2, ?, 1)",
                (same_byte_nul,),
            )

        conn.execute("DELETE FROM projects WHERE id = 'p1'")
        for table in (
            "events",
            "evidence_condition_versions",
            "fact_condition_assertions",
        ):
            assert conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE project_id = 'p1'"
            ).fetchone()[0] == 0


def test_v3_text_storage_bounds_do_not_claim_native_utf8_validation(tmp_path, monkeypatch) -> None:
    path = tmp_path / "v3-text-contract.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)
    scope = "ecs_" + "c" * 32
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at) VALUES "
            "('p1', 'one', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, payload_json) "
            "VALUES ('p1', 1, 'evidence.condition.bound', 'user:test', "
            "'2026-01-01T00:00:00Z', '{}')"
        )
        conn.execute(
            "INSERT INTO evidence_condition_versions VALUES "
            "('p1', ?, 1, CAST(X'80' AS TEXT), 1)",
            (scope,),
        )
        stored = conn.execute(
            "SELECT typeof(scope_label), hex(CAST(scope_label AS BLOB)) "
            "FROM evidence_condition_versions WHERE project_id = 'p1'"
        ).fetchone()
    assert tuple(stored) == ("text", "80")


def test_migration_history_corruption_fails_closed(tmp_path, monkeypatch) -> None:
    path = tmp_path / "corrupt-history.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)

    corruptions = [
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 1", "0" * 64, "checksum"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 2", "1" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 1", "wrong-v1", "source identifier"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 2", "wrong-v2", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 3", "2" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 3", "wrong-v3", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 4", "3" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 4", "wrong-v4", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 5", "4" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 5", "wrong-v5", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 6", "5" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 6", "wrong-v6", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 7", "6" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 7", "wrong-v7", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 8", "7" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 8", "wrong-v8", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 9", "8" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 9", "wrong-v9", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 10", "9" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 10", "wrong-v10", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 11", "a" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 11", "wrong-v11", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 12", "b" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 12", "wrong-v12", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 13", "c" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 13", "wrong-v13", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 14", "d" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 14", "wrong-v14", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 15", "e" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 15", "wrong-v15", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 16", "e" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 16", "wrong-v16", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 19", "f" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 19", "wrong-v19", "source identifier"),
        ("UPDATE schema_migrations SET migration_checksum = ? WHERE version = 20", "0" * 64, "checksum"),
        ("UPDATE schema_migrations SET source_commit = ? WHERE version = 20", "wrong-v20", "source identifier"),
    ]
    for statement, value, message in corruptions:
        copy = tmp_path / f"corrupt-{value[:8]}-{message.replace(' ', '-')}.db"
        with sqlite3.connect(path) as source, sqlite3.connect(copy) as destination:
            source.backup(destination)
        with sqlite3.connect(copy) as conn:
            conn.execute(statement, (value,))
        monkeypatch.setattr(db, "_db_path", None)
        with pytest.raises(db.SchemaMigrationError, match=message):
            db.migrate(copy)


def test_migration_history_gap_unknown_and_duplicate_fail_closed(tmp_path, monkeypatch) -> None:
    path = tmp_path / "history.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)

    gap = tmp_path / "gap.db"
    unknown = tmp_path / "unknown.db"
    duplicate = tmp_path / "duplicate.db"
    for copy in (gap, unknown, duplicate):
        with sqlite3.connect(path) as source, sqlite3.connect(copy) as destination:
            source.backup(destination)
    with sqlite3.connect(gap) as conn:
        conn.execute("DELETE FROM schema_migrations WHERE version = 1")
    with sqlite3.connect(unknown) as conn:
        conn.execute("UPDATE schema_migrations SET version = version + 1 WHERE version = ?", (db.LATEST_SCHEMA_VERSION,))
    with sqlite3.connect(duplicate) as conn:
        rows = conn.execute("SELECT * FROM schema_migrations ORDER BY version").fetchall()
        conn.execute("DROP TABLE schema_migrations")
        conn.execute(
            "CREATE TABLE schema_migrations (version INTEGER, applied_at TEXT NOT NULL, "
            "source_commit TEXT NOT NULL, migration_checksum TEXT NOT NULL)"
        )
        conn.executemany("INSERT INTO schema_migrations VALUES (?, ?, ?, ?)", [rows[0], rows[0]])

    for copy, message in ((gap, "gap"), (unknown, "gap or unknown"), (duplicate, "duplicate")):
        monkeypatch.setattr(db, "_db_path", None)
        with pytest.raises(db.SchemaMigrationError, match=message):
            db.migrate(copy)


def test_fact_sources_constraints_cascade_and_reverse_index(tmp_path, monkeypatch) -> None:
    path = tmp_path / "fact-sources.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO projects (id, title, created_at) VALUES (?, ?, '2026-01-01T00:00:00Z')",
            [("p1", "one"), ("p2", "two")],
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES (?, ?, ?)",
            [("f1", "p1", "one"), ("f2", "p1", "two"), ("f1", "p2", "other")],
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p1', 'f2', 'f1')"
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p1', 'f1', 'f1')"
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p2', 'f1', 'f2')"
            )
        index_columns = [
            row["name"] for row in conn.execute("PRAGMA index_info(fact_sources_by_source)")
        ]
        plan = conn.execute(
            "EXPLAIN QUERY PLAN SELECT fact_id FROM fact_sources "
            "INDEXED BY fact_sources_by_source "
            "WHERE project_id = 'p1' AND source_fact_id = 'f1'"
        ).fetchall()
        conn.execute("DELETE FROM facts WHERE project_id = 'p1' AND id = 'f1'")
        after_source_delete = conn.execute("SELECT * FROM fact_sources").fetchall()
        conn.execute(
            "INSERT INTO facts (id, project_id, description) VALUES ('f3', 'p1', 'three')"
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p1', 'f3', 'f2')"
        )
        conn.execute("DELETE FROM facts WHERE project_id = 'p1' AND id = 'f3'")
        after_fact_delete = conn.execute("SELECT * FROM fact_sources").fetchall()
        conn.execute(
            "INSERT INTO facts (id, project_id, description) VALUES ('f3', 'p1', 'three')"
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p1', 'f3', 'f2')"
        )
        conn.execute("DELETE FROM projects WHERE id = 'p1'")
        after_project_delete = conn.execute("SELECT * FROM fact_sources").fetchall()

    assert index_columns == ["project_id", "source_fact_id"]
    assert any("fact_sources_by_source" in row["detail"] for row in plan)
    assert after_source_delete == []
    assert after_fact_delete == []
    assert after_project_delete == []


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


_SCREENSHOT_CONTENT = b"\x89PNG\r\nsynthetic-r1-fixture"
_SCREENSHOT_SHA256 = hashlib.sha256(_SCREENSHOT_CONTENT).hexdigest()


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
            "INSERT INTO projects (id, title, status, bootstrap_enabled, created_at) "
            "VALUES ('proj_010', 'already complete', 'completed', 1, '2026-01-01T00:00:00Z')"
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES (?, ?, ?)",
            [
                ("origin", "proj_009", "keep this content"),
                ("f001", "proj_009", "keep this result"),
                ("origin", "proj_010", "completed content"),
            ],
        )
        conn.execute(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at) "
            "VALUES ('g007', 'proj_009', 'keep this goal', 'active', 0, '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO steps (id, project_id, description, goal_id, creator, worker, "
            "last_heartbeat_at, created_at) VALUES ('s005', 'proj_009', 'keep this open step', "
            "'g007', 'decider', 'executor', '2026-01-01T00:00:03Z', '2026-01-01T00:00:02Z')"
        )
        conn.execute(
            "INSERT INTO steps (id, project_id, to_fact_id, description, goal_id, creator, worker, "
            "last_heartbeat_at, created_at, concluded_at) VALUES ('s006', 'proj_009', 'f001', "
            "'keep this concluded step', 'g007', 'decider', 'executor', '2026-01-01T00:00:05Z', "
            "'2026-01-01T00:00:04Z', '2026-01-01T00:00:05Z')"
        )
        conn.executemany(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, 'proj_009', 'origin')",
            [("s005",), ("s006",)],
        )
        conn.execute(
            "INSERT INTO findings (id, project_id, title, description, severity, kind, data_json, fact_id, created_at) "
            "VALUES ('v004', 'proj_009', 'keep finding', 'keep details', 'high', "
            "'vulnerability', '{\"reference\":\"keep\",\"proof_packets\":[{\"artifact_id\":\"shot-v004\"}]}', "
            "'f001', '2026-01-01T00:00:06Z')"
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
            CREATE TABLE report_evidence_artifacts (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
                fact_id TEXT NOT NULL,
                kind TEXT NOT NULL CHECK(kind IN ('screenshot')),
                filename TEXT NOT NULL,
                mime_type TEXT NOT NULL,
                content BLOB NOT NULL,
                sha256 TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            INSERT INTO vulnerabilities
                (id, project_id, fact_id, finding_id, title, description, severity, discovered_at,
                 source_intent_id, source_worker, proof_packets_json, process_json, status)
            VALUES ('product-v004', 'proj_009', 'f001', 'v004', 'keep finding', 'keep details',
                    'high', '2026-01-01T00:00:06Z', 's006', 'executor',
                    '[{"artifact_id":"shot-v004"}]',
                    '[{"type":"step","id":"s006","worker":"executor"}]', 'confirmed');
            """
        )
        conn.execute(
            "INSERT INTO report_evidence_artifacts "
            "(id, project_id, fact_id, kind, filename, mime_type, content, sha256, created_at) "
            "VALUES ('shot-v004', 'proj_009', 'f001', 'screenshot', 'proof.png', 'image/png', ?, ?, "
            "'2026-01-01T00:00:07Z')",
            (_SCREENSHOT_CONTENT, _SCREENSHOT_SHA256),
        )


def test_r1_migration_preserves_graph_and_quarantines_legacy_state(tmp_path, monkeypatch) -> None:
    path = tmp_path / "legacy-r1.db"
    _seed_r1_legacy_database(path)
    monkeypatch.setattr(db, "_db_path", None)

    assert db.migrate(path) is True
    assert db.migrate(path) is False

    with db.get_conn() as conn:
        sync_project_findings(conn, "proj_009")
        project = conn.execute("SELECT * FROM projects WHERE id = 'proj_009'").fetchone()
        completed = conn.execute("SELECT * FROM projects WHERE id = 'proj_010'").fetchone()
        fact = conn.execute(
            "SELECT id, description FROM facts WHERE project_id = 'proj_009' AND id = 'origin'"
        ).fetchone()
        goal = conn.execute("SELECT id, description FROM goals WHERE project_id = 'proj_009'").fetchone()
        open_step = conn.execute(
            "SELECT * FROM steps WHERE project_id = 'proj_009' AND id = 's005'"
        ).fetchone()
        concluded_step = conn.execute(
            "SELECT * FROM steps WHERE project_id = 'proj_009' AND id = 's006'"
        ).fetchone()
        source = conn.execute(
            "SELECT * FROM step_sources WHERE project_id = 'proj_009' AND step_id = 's005'"
        ).fetchone()
        finding = conn.execute("SELECT * FROM findings WHERE project_id = 'proj_009'").fetchone()
        review = conn.execute(
            "SELECT status, source_worker, process_json, proof_packets_json FROM vulnerabilities "
            "WHERE project_id = 'proj_009' AND finding_id = 'v004'"
        ).fetchone()
        screenshot = conn.execute(
            "SELECT content, sha256 FROM report_evidence_artifacts WHERE id = 'shot-v004'"
        ).fetchone()
        migration_event = conn.execute(
            "SELECT event_seq, type, actor_id, payload_json FROM events WHERE project_id = 'proj_009'"
        ).fetchone()
        completed_events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = 'proj_010'"
        ).fetchone()[0]
        integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
        foreign_keys = conn.execute("PRAGMA foreign_key_check").fetchall()

    assert (project["id"], project["title"], project["protocol_mode"], project["status"]) == (
        "proj_009", "preserved", "legacy", "stopped"
    )
    assert project["event_seq"] == 1
    assert project["decide_worker"] is None
    assert project["decide_trigger"] is None
    assert project["decide_started_at"] is None
    assert project["decide_last_heartbeat_at"] is None
    assert (completed["protocol_mode"], completed["status"], completed["event_seq"]) == (
        "legacy", "completed", 0
    )
    assert tuple(fact) == ("origin", "keep this content")
    assert tuple(goal) == ("g007", "keep this goal")
    assert (open_step["description"], open_step["worker"], open_step["last_heartbeat_at"]) == (
        "keep this open step", None, None
    )
    assert (concluded_step["description"], concluded_step["worker"]) == (
        "keep this concluded step", "executor"
    )
    assert tuple(source) == ("s005", "proj_009", "origin")
    assert finding["id"] == "v004"
    assert json.loads(finding["data_json"])["reference"] == "keep"
    assert (finding["verification_status"], finding["verification_basis"]) == (
        "candidate", "legacy_import"
    )
    assert (review["status"], review["source_worker"]) == ("confirmed", "executor")
    assert json.loads(review["process_json"])[0]["worker"] == "executor"
    assert json.loads(review["proof_packets_json"]) == [{"artifact_id": "shot-v004"}]
    assert tuple(screenshot) == (_SCREENSHOT_CONTENT, _SCREENSHOT_SHA256)
    assert (migration_event["event_seq"], migration_event["type"], migration_event["actor_id"]) == (
        1, "project.migration_stopped", "system:migration"
    )
    assert json.loads(migration_event["payload_json"]) == {
        "reason": "r1_legacy_migration", "previous_status": "active"
    }
    assert completed_events == 0
    assert integrity == "ok"
    assert foreign_keys == []


def test_migrate_does_not_switch_an_already_configured_database(tmp_path, monkeypatch) -> None:
    first = tmp_path / "first.db"
    second = tmp_path / "second.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(first)
    with sqlite3.connect(first) as source, sqlite3.connect(second) as destination:
        source.backup(destination)

    with pytest.raises(db.SchemaMigrationError, match="already configured"):
        db.migrate(second)

    assert db._db_path == first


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
