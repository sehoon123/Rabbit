from __future__ import annotations

import requests
from click.testing import CliRunner

from cairn.cli import main
from cairn.dispatcher.protocol.client import CairnClient
from cairn.dispatcher.runtime.startup_healthcheck import (
    StartupHealthcheckResult,
    format_failure_summary,
)
from cairn.server import db


def test_explicit_migration_cli_applies_then_reports_noop(tmp_path, monkeypatch) -> None:
    path = tmp_path / "cli.db"
    monkeypatch.setattr(db, "_db_path", None)
    runner = CliRunner()

    first = runner.invoke(main, ["migrate", "--db-path", str(path)])
    second = runner.invoke(main, ["migrate", "--db-path", str(path)])

    assert first.exit_code == 0, first.output
    assert "migration 1 applied" in first.output
    assert second.exit_code == 0, second.output
    assert "already current" in second.output
    with db.get_conn() as conn:
        row = conn.execute("SELECT version, source_commit, migration_checksum FROM schema_migrations").fetchone()
    assert tuple(row) == (db.R1_SCHEMA_VERSION, db.R1_SOURCE_COMMIT, db.R1_MIGRATION_CHECKSUM)


def test_client_request_failure_returns_status_zero() -> None:
    class Session:
        def request(self, *_args, **_kwargs):
            raise requests.ConnectionError("offline")

    client = CairnClient("http://server/")
    client._local.session = Session()

    result = client.create_step("proj_001", ["f001"], "investigate", "decider")

    assert result.status_code == 0
    assert result.text == "offline"


def test_client_attaches_internal_service_token_to_each_thread_session() -> None:
    client = CairnClient("http://server/", internal_token="shared-token")

    session = client._session()

    assert session.headers["X-Cairn-Internal-Token"] == "shared-token"
    client.close()


def test_startup_healthcheck_failure_summary_includes_worker_details() -> None:
    results = [
        StartupHealthcheckResult(
            worker_name="worker-a",
            ok=False,
            status=401,
            duration_ms=12,
            detail="unauthorized",
            endpoint="POST http://api/v1/messages",
        ),
        StartupHealthcheckResult(
            worker_name="worker-b",
            ok=True,
            status=200,
            duration_ms=8,
            detail="",
            endpoint="POST http://api/v1/messages",
        ),
    ]

    summary = format_failure_summary(results)

    assert summary == (
        "startup healthchecks failed for all workers: worker-a(http=401, detail=unauthorized)"
    )
