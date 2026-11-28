from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import sqlite3

from cairn.dispatcher.tools.domain import ExecutionToolContext


class ToolRecoveryError(Exception):
    """Base error for fail-closed local managed-tool recovery."""


class ToolRecoveryConflict(ToolRecoveryError):
    """The execution or logical call is already bound to different immutable data."""


class ToolRecoveryLimitExceeded(ToolRecoveryError):
    """A durable execution budget would be exceeded."""


class ToolRecoveryUnavailable(ToolRecoveryError):
    """Durable recovery state could not be read or committed safely."""


@dataclass(frozen=True, slots=True)
class CallReservation:
    call_hash: str
    replay: bool
    artifact_bytes: int | None
    result_bytes: int | None


class ToolRecoveryStore:
    """SQLite authority for execution-scoped call bindings and charged budgets."""

    def __init__(self, path: str | Path) -> None:
        self._path = str(Path(path))
        if not self._path or self._path == ":memory:":
            raise ValueError("Tool recovery requires a durable filesystem path")
        try:
            with self._connect() as conn:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS tool_executions (
                        execution_hash TEXT PRIMARY KEY CHECK(length(execution_hash) = 64),
                        scope_hash TEXT NOT NULL CHECK(length(scope_hash) = 64),
                        max_calls INTEGER NOT NULL CHECK(max_calls >= 0),
                        max_artifact_bytes INTEGER NOT NULL CHECK(max_artifact_bytes >= 0),
                        max_result_bytes INTEGER NOT NULL CHECK(max_result_bytes >= 0),
                        charged_calls INTEGER NOT NULL DEFAULT 0 CHECK(charged_calls >= 0),
                        charged_artifact_bytes INTEGER NOT NULL DEFAULT 0
                            CHECK(charged_artifact_bytes >= 0),
                        charged_result_bytes INTEGER NOT NULL DEFAULT 0
                            CHECK(charged_result_bytes >= 0)
                    );
                    CREATE TABLE IF NOT EXISTS tool_calls (
                        execution_hash TEXT NOT NULL,
                        call_hash TEXT NOT NULL CHECK(length(call_hash) = 64),
                        tool_name TEXT NOT NULL,
                        input_fingerprint TEXT NOT NULL CHECK(length(input_fingerprint) = 64),
                        artifact_bytes INTEGER CHECK(artifact_bytes >= 0),
                        result_bytes INTEGER CHECK(result_bytes >= 0),
                        PRIMARY KEY (execution_hash, call_hash),
                        FOREIGN KEY (execution_hash) REFERENCES tool_executions(execution_hash)
                            ON DELETE CASCADE
                    );
                    """
                )
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._path, timeout=30, isolation_level=None)
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = FULL")
        conn.execute("PRAGMA journal_mode = WAL")
        return conn

    @staticmethod
    def _execution_hash(context: ExecutionToolContext) -> str:
        return hashlib.sha256(context.identity.execution_id.encode("ascii")).hexdigest()

    @staticmethod
    def _scope_hash(context: ExecutionToolContext) -> str:
        # Lease expiry is renewable and therefore is not immutable execution identity.
        encoded = json.dumps(
            {
                "project_id": context.project_id,
                "step_id": context.step_id,
                "execution_id": context.identity.execution_id,
                "project_epoch": context.identity.project_epoch,
                "generation": context.identity.generation,
                "deadline_monotonic": float(context.deadline_monotonic),
            },
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    @staticmethod
    def call_hash(call_id: str) -> str:
        return hashlib.sha256(call_id.encode("ascii")).hexdigest()

    @staticmethod
    def _validate_usage(conn: sqlite3.Connection, execution_hash: str) -> None:
        recorded = conn.execute(
            "SELECT charged_calls, charged_artifact_bytes, charged_result_bytes "
            "FROM tool_executions WHERE execution_hash = ?",
            (execution_hash,),
        ).fetchone()
        computed = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(artifact_bytes), 0), "
            "COALESCE(SUM(result_bytes), 0) FROM tool_calls WHERE execution_hash = ?",
            (execution_hash,),
        ).fetchone()
        if recorded is None or computed is None or tuple(recorded) != tuple(computed):
            raise ToolRecoveryUnavailable("tool recovery usage is inconsistent")

    def open_execution(self, context: ExecutionToolContext) -> None:
        execution_hash = self._execution_hash(context)
        expected = (
            self._scope_hash(context),
            context.max_calls,
            context.max_artifact_bytes,
            context.max_result_bytes,
        )
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT scope_hash, max_calls, max_artifact_bytes, max_result_bytes "
                    "FROM tool_executions WHERE execution_hash = ?",
                    (execution_hash,),
                ).fetchone()
                if row is None:
                    conn.execute(
                        "INSERT INTO tool_executions "
                        "(execution_hash, scope_hash, max_calls, max_artifact_bytes, max_result_bytes) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (execution_hash, *expected),
                    )
                elif tuple(row) != expected:
                    raise ToolRecoveryConflict(
                        "execution recovery scope or configured limits do not match"
                    )
                self._validate_usage(conn, execution_hash)
                conn.commit()
        except (ToolRecoveryConflict, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def admit_call(
        self,
        context: ExecutionToolContext,
        call_id: str,
        tool_name: str,
        input_fingerprint: str,
        artifact_bytes: int | None = None,
    ) -> CallReservation:
        execution_hash = self._execution_hash(context)
        call_hash = self.call_hash(call_id)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                execution = conn.execute(
                    "SELECT max_calls, max_artifact_bytes, charged_calls, "
                    "charged_artifact_bytes FROM tool_executions WHERE execution_hash = ?",
                    (execution_hash,),
                ).fetchone()
                if execution is None:
                    raise ToolRecoveryUnavailable("execution recovery state is missing")
                self._validate_usage(conn, execution_hash)
                row = conn.execute(
                    "SELECT tool_name, input_fingerprint, artifact_bytes, result_bytes "
                    "FROM tool_calls WHERE execution_hash = ? AND call_hash = ?",
                    (execution_hash, call_hash),
                ).fetchone()
                if row is not None:
                    if row[0] != tool_name or row[1] != input_fingerprint:
                        raise ToolRecoveryConflict(
                            "call_id was already bound to different tool input"
                        )
                    if artifact_bytes is not None and row[2] != artifact_bytes:
                        raise ToolRecoveryConflict("Artifact reservation does not match replay")
                    conn.commit()
                    return CallReservation(call_hash, True, row[2], row[3])

                max_calls, max_artifact, charged_calls, charged_artifact = execution
                if charged_calls >= max_calls:
                    raise ToolRecoveryLimitExceeded("execution tool call budget is exhausted")
                charge = artifact_bytes or 0
                if charge > max_artifact - charged_artifact:
                    raise ToolRecoveryLimitExceeded(
                        "execution Artifact byte budget would be exceeded"
                    )
                conn.execute(
                    "INSERT INTO tool_calls "
                    "(execution_hash, call_hash, tool_name, input_fingerprint, artifact_bytes) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (execution_hash, call_hash, tool_name, input_fingerprint, artifact_bytes),
                )
                conn.execute(
                    "UPDATE tool_executions SET charged_calls = charged_calls + 1, "
                    "charged_artifact_bytes = charged_artifact_bytes + ? "
                    "WHERE execution_hash = ?",
                    (charge, execution_hash),
                )
                conn.commit()
                return CallReservation(call_hash, False, artifact_bytes, None)
        except (ToolRecoveryConflict, ToolRecoveryLimitExceeded, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def reserve_result(
        self,
        context: ExecutionToolContext,
        call_hash: str,
        byte_length: int,
    ) -> None:
        execution_hash = self._execution_hash(context)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT result_bytes FROM tool_calls "
                    "WHERE execution_hash = ? AND call_hash = ?",
                    (execution_hash, call_hash),
                ).fetchone()
                if row is None:
                    raise ToolRecoveryUnavailable("call recovery state is missing")
                self._validate_usage(conn, execution_hash)
                if row[0] is not None:
                    if row[0] != byte_length:
                        raise ToolRecoveryConflict("result reservation does not match replay")
                    conn.commit()
                    return
                execution = conn.execute(
                    "SELECT max_result_bytes, charged_result_bytes FROM tool_executions "
                    "WHERE execution_hash = ?",
                    (execution_hash,),
                ).fetchone()
                if execution is None:
                    raise ToolRecoveryUnavailable("execution recovery state is missing")
                if byte_length > execution[0] - execution[1]:
                    raise ToolRecoveryLimitExceeded(
                        "complete Artifact exceeds the remaining result byte budget"
                    )
                conn.execute(
                    "UPDATE tool_calls SET result_bytes = ? "
                    "WHERE execution_hash = ? AND call_hash = ?",
                    (byte_length, execution_hash, call_hash),
                )
                conn.execute(
                    "UPDATE tool_executions SET charged_result_bytes = charged_result_bytes + ? "
                    "WHERE execution_hash = ?",
                    (byte_length, execution_hash),
                )
                conn.commit()
        except (ToolRecoveryConflict, ToolRecoveryLimitExceeded, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc
