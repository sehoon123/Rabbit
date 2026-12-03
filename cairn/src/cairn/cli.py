import json
from pathlib import Path
import signal
import sqlite3

import click
import uvicorn
from pydantic import ValidationError

from cairn.dispatcher.logging import configure_logging
from cairn.dispatcher.scheduler.loop import DispatcherLoop, resolve_runtime_root
from cairn.server import db


@click.group()
def main():
    """Cairn - Fact-graph based collaborative exploration protocol."""


@main.command()
@click.option("--host", default="127.0.0.1", show_default=True, help="Bind host")
@click.option("--port", default=8000, show_default=True, help="Bind port")
@click.option(
    "--db-path",
    type=click.Path(),
    default=str(db.DEFAULT_DB),
    show_default=True,
    help="SQLite database path",
)
@click.option("--log-level", default="info", show_default=True, help="Uvicorn log level")
@click.option("--access-log/--no-access-log", default=True, show_default=True, help="Enable Uvicorn access log")
@click.option(
    "--migrate",
    "migrate_schema",
    is_flag=True,
    help="Explicitly apply pending database migrations before serving",
)
def serve(
    host: str,
    port: int,
    db_path: str,
    log_level: str,
    access_log: bool,
    migrate_schema: bool,
):
    """Start the Cairn API server."""
    try:
        if migrate_schema:
            db.migrate(Path(db_path))
        else:
            db.configure(Path(db_path))
    except db.SchemaMigrationError as exc:
        raise click.ClickException(str(exc)) from exc
    from cairn.server.app import app

    uvicorn.run(
        app,
        host=host,
        port=port,
        log_level=log_level.lower(),
        access_log=access_log,
    )


@main.command()
@click.option(
    "--db-path",
    type=click.Path(),
    default=str(db.DEFAULT_DB),
    show_default=True,
    help="SQLite database path",
)
def migrate(db_path: str):
    """Apply pending database migrations."""
    try:
        applied = db.migrate(Path(db_path))
    except db.SchemaMigrationError as exc:
        raise click.ClickException(str(exc)) from exc
    state = "applied" if applied else "already current"
    click.echo(f"Database migration {db.LATEST_SCHEMA_VERSION} {state}.")


@main.command("enroll-project-review")
@click.option("--db-path", type=click.Path(exists=True, dir_okay=False, path_type=Path), required=True)
@click.option("--project-id", required=True)
@click.option(
    "--coverage-start-event-seq", type=click.IntRange(min=0), required=True,
    help="Attested current event sequence at quiescence",
)
@click.option("--coverage-started-utc", required=True, help="Attested cut time (YYYY-MM-DDTHH:MM:SSZ)")
@click.option(
    "--confirm-dispatch-quiescent", is_flag=True, required=True,
    help="Attest dispatch is quiescent, other writers are stopped, and no claims occurred since the cut",
)
def enroll_project_review(
    db_path: Path, project_id: str, coverage_start_event_seq: int,
    coverage_started_utc: str, confirm_dispatch_quiescent: bool,
):
    """Enroll one project offline as the local database owner; stop all writers first."""
    from cairn.server.project_review import ReviewStateError
    from cairn.server.project_review_enrollment import enroll_project_review_offline

    try:
        ledger = enroll_project_review_offline(
            db_path=db_path, project_id=project_id, coverage_started_utc=coverage_started_utc,
            coverage_start_event_seq=coverage_start_event_seq, confirm_dispatch_quiescent=confirm_dispatch_quiescent,
        )
    except (db.SchemaMigrationError, ReviewStateError, OSError, sqlite3.Error, UnicodeError) as exc:
        raise click.ClickException(f"Project review enrollment refused: {exc}") from exc
    click.echo(json.dumps({
        "project_id": ledger.project_id, "project_epoch": ledger.project_epoch, "event_seq": ledger.event_seq,
        "previous_state": "unprotected", "state": ledger.state, "review_revision": ledger.review_revision,
        "coverage_started_utc": ledger.coverage_started_utc, "coverage_start_event_seq": ledger.coverage_start_event_seq,
        "enrolled_at": ledger.last_evaluated_utc, "fresh_claims_since_coverage": ledger.fresh_claims_since_coverage,
    }, indent=2))


@main.command()
@click.option(
    "--config",
    "config_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    required=True,
    help="Dispatcher config path",
)
@click.option("--once", is_flag=True, help="Run one scheduling iteration and exit")
@click.option(
    "--startup-healthcheck-only",
    is_flag=True,
    help="Run startup worker healthchecks and exit",
)
@click.option("--log-level", default="INFO", show_default=True, help="Log level")
def dispatch(config_path: Path, once: bool, startup_healthcheck_only: bool, log_level: str):
    """Run the Cairn dispatcher."""
    configure_logging(log_level, bare=startup_healthcheck_only)
    try:
        loop = DispatcherLoop(config_path)
    except ValidationError as exc:
        messages = [
            f"{'.'.join(str(item) for item in error.get('loc', ()))}: {error.get('msg', 'validation error')}"
            for error in exc.errors(include_input=False)
        ]
        raise click.ClickException("; ".join(messages) or "invalid dispatcher config") from exc
    try:
        def request_shutdown(_signum, _frame):
            loop.request_shutdown()

        previous_handlers = {}
        try:
            for signum in (signal.SIGINT, signal.SIGTERM):
                previous_handlers[signum] = signal.signal(signum, request_shutdown)
            if startup_healthcheck_only:
                loop.run_startup_healthchecks_only()
                return
            from cairn.dispatcher.internal_api import start_internal_api

            loop._internal_api_started = start_internal_api(loop)
            loop.run(once=once)
        finally:
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
    except RuntimeError as exc:
        raise click.ClickException(str(exc)) from exc


@main.group("recover-linux-cleanup")
def recover_linux_cleanup():
    """Scan or explicitly attest one legacy Linux cleanup blocker."""


@recover_linux_cleanup.command("scan")
@click.option("--db-path", type=click.Path(path_type=Path), required=True)
def recover_linux_cleanup_scan(db_path: Path):
    """Read-only inventory of terminal executions with unconfirmed cleanup."""
    from cairn.server.cleanup_recovery import scan_cleanup_candidates

    click.echo(json.dumps(scan_cleanup_candidates(db_path), ensure_ascii=False, indent=2))


@recover_linux_cleanup.command("attest")
@click.option("--db-path", type=click.Path(path_type=Path), required=True)
@click.option("--execution-id", required=True)
@click.option("--expected-project-id", required=True)
@click.option("--expected-boot-id", required=True)
@click.option("--operator-id", required=True)
@click.option("--idempotency-key", required=True)
@click.option("--note", required=True)
@click.option("--confirm-host-boundary", is_flag=True, required=True)
def recover_linux_cleanup_attest(
    db_path: Path,
    execution_id: str,
    expected_project_id: str,
    expected_boot_id: str,
    operator_id: str,
    idempotency_key: str,
    note: str,
    confirm_host_boundary: bool,
):
    """Record one host-reboot attestation; never applies implicitly to all."""
    from cairn.server.cleanup_recovery import CleanupRecoveryError, attest_host_reboot

    try:
        result = attest_host_reboot(
            db_path=db_path,
            execution_id=execution_id,
            expected_project_id=expected_project_id,
            expected_boot_id=expected_boot_id,
            operator_id=operator_id,
            idempotency_key=idempotency_key,
            note=note,
            confirm_host_boundary=confirm_host_boundary,
        )
    except CleanupRecoveryError as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(json.dumps(result, ensure_ascii=False, indent=2))


@main.group("recover-local-cleanup")
def recover_local_cleanup():
    """Resolve a legacy macOS cleanup blocker using local process observations."""


@recover_local_cleanup.command("attest")
@click.option("--config", "config_path", type=click.Path(exists=True, dir_okay=False, path_type=Path), required=True)
@click.option("--db-path", type=click.Path(path_type=Path), required=True)
@click.option("--execution-id", required=True)
@click.option("--expected-project-id", required=True)
@click.option("--operator-id", required=True)
@click.option("--idempotency-key", required=True)
@click.option("--note", required=True)
@click.option("--confirm-process-absence", is_flag=True, required=True)
def recover_local_cleanup_attest(
    config_path: Path, db_path: Path, execution_id: str, expected_project_id: str,
    operator_id: str, idempotency_key: str, note: str, confirm_process_absence: bool,
):
    """Observe the process table and attest one explicitly selected execution."""
    from cairn.dispatcher.config import DispatchConfig
    from cairn.server.cleanup_recovery import CleanupRecoveryError, attest_process_absence

    try:
        config = DispatchConfig.load(config_path)
    except (OSError, ValueError) as exc:
        raise click.ClickException("invalid local dispatcher config") from exc
    try:
        result = attest_process_absence(
            db_path=db_path, config=config, runtime_root=resolve_runtime_root(config_path),
            execution_id=execution_id, expected_project_id=expected_project_id, operator_id=operator_id,
            idempotency_key=idempotency_key, note=note, confirm_process_absence=confirm_process_absence,
        )
    except CleanupRecoveryError as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(json.dumps(result, ensure_ascii=False, indent=2))
