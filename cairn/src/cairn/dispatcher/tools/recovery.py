from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from urllib.parse import quote

from cairn.dispatcher.tools.domain import ExecutionToolContext


_CAPTURE_INPUT_FINGERPRINT = hashlib.sha256(
    json.dumps(
        {"name": "capture_local_observation", "resource_id": "task-input"},
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
).hexdigest()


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


@dataclass(frozen=True, slots=True)
class ToolCallAudit:
    call_hash: str
    tool_name: str
    artifact_bytes: int | None
    result_bytes: int | None
    stages: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class ToolExecutionAudit:
    max_calls: int
    max_artifact_bytes: int
    max_result_bytes: int
    charged_calls: int
    charged_artifact_bytes: int
    charged_result_bytes: int
    calls: tuple[ToolCallAudit, ...]


class ToolRecoveryStore:
    """SQLite authority for execution-scoped call bindings, stages, and budgets."""

    _STAGES = frozenset({"artifact", "fact", "finish"})
    _TOOL_STAGES = {
        "capture_local_observation": frozenset({"artifact"}),
        "publish_artifact_observation": frozenset({"fact"}),
        "publish_observation": frozenset({"artifact", "fact"}),
        "finish_step": frozenset({"finish"}),
        "read_artifact": frozenset(),
    }

    def __init__(
        self,
        path: str | Path,
        *,
        timeout_seconds: float = 30,
        deadline_monotonic: float | None = None,
    ) -> None:
        self._path = str(Path(path).expanduser().resolve())
        self._timeout_seconds = max(0.0, min(30.0, float(timeout_seconds)))
        self._deadline_monotonic = deadline_monotonic
        if not self._path or self._path == ":memory:":
            raise ValueError("Tool recovery requires a durable filesystem path")
        try:
            with self._connect() as conn:
                tables = {
                    row[0]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_schema WHERE type = 'table'"
                    ).fetchall()
                }
                execution_columns = {
                    row[1] for row in conn.execute("PRAGMA table_info(tool_executions)").fetchall()
                }
                stage_columns = {
                    row[1] for row in conn.execute("PRAGMA table_info(tool_stages)").fetchall()
                }
                current = (
                    {"tool_executions", "tool_calls", "tool_stages"}.issubset(tables)
                    and "deadline_monotonic" in execution_columns
                    and "output_id" in stage_columns
                )
                if not current:
                    conn.executescript(
                        """
                        BEGIN IMMEDIATE;
                        CREATE TABLE IF NOT EXISTS tool_executions (
                            execution_hash TEXT PRIMARY KEY CHECK(length(execution_hash) = 64),
                            scope_hash TEXT NOT NULL CHECK(length(scope_hash) = 64),
                            deadline_monotonic REAL,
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
                        CREATE TABLE IF NOT EXISTS tool_stages (
                            execution_hash TEXT NOT NULL,
                            call_hash TEXT NOT NULL,
                            stage TEXT NOT NULL CHECK(stage IN ('artifact', 'fact', 'finish')),
                            state TEXT NOT NULL CHECK(
                                state IN ('possibly_sent', 'confirmed', 'rejected')
                            ),
                            output_id TEXT,
                            PRIMARY KEY (execution_hash, call_hash, stage),
                            FOREIGN KEY (execution_hash, call_hash)
                                REFERENCES tool_calls(execution_hash, call_hash) ON DELETE CASCADE
                        );
                        """
                    )
                    execution_columns = {
                        row[1]
                        for row in conn.execute("PRAGMA table_info(tool_executions)").fetchall()
                    }
                    stage_columns = {
                        row[1]
                        for row in conn.execute("PRAGMA table_info(tool_stages)").fetchall()
                    }
                    if "deadline_monotonic" not in execution_columns:
                        conn.execute(
                            "ALTER TABLE tool_executions ADD COLUMN deadline_monotonic REAL"
                        )
                    if "output_id" not in stage_columns:
                        conn.execute("ALTER TABLE tool_stages ADD COLUMN output_id TEXT")
                    conn.commit()
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    @property
    def path(self) -> str:
        return self._path

    def _connect(self) -> sqlite3.Connection:
        timeout = self._timeout_seconds
        if self._deadline_monotonic is not None:
            timeout = min(timeout, max(0.0, self._deadline_monotonic - time.monotonic()))
        conn = sqlite3.connect(self._path, timeout=timeout, isolation_level=None)
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = FULL")
        conn.execute("PRAGMA journal_mode = WAL")
        return conn

    @staticmethod
    def _execution_hash(context: ExecutionToolContext) -> str:
        return hashlib.sha256(context.identity.execution_id.encode("ascii")).hexdigest()

    @staticmethod
    def _scope_hash(context: ExecutionToolContext) -> str:
        # Keep the original empty-resource encoding byte-compatible with existing recovery DBs.
        value: dict[str, object] = {
            "project_id": context.project_id,
            "step_id": context.step_id,
            "execution_id": context.identity.execution_id,
            "project_epoch": context.identity.project_epoch,
            "generation": context.identity.generation,
            "deadline_monotonic": float(context.deadline_monotonic),
        }
        if context.observation_resources:
            value["observation_resources"] = [
                {
                    "resource_id": resource.resource_id,
                    "kind": resource.kind,
                    "media_type": resource.media_type,
                    "redaction": resource.redaction,
                    "max_length": resource.max_length,
                    "byte_length": len(resource.content),
                    "sha256": hashlib.sha256(resource.content).hexdigest(),
                }
                for resource in sorted(
                    context.observation_resources, key=lambda item: item.resource_id,
                )
            ]
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    @staticmethod
    def call_hash(call_id: str) -> str:
        return hashlib.sha256(call_id.encode("ascii")).hexdigest()

    def lock_path(self, context: ExecutionToolContext) -> str:
        return f"{self._path}.{self._execution_hash(context)}.lock"

    @staticmethod
    def _canonical_artifact_id(value: object) -> bool:
        return (
            type(value) is str
            and len(value) == 36
            and value.startswith("art_")
            and all(character in "0123456789abcdef" for character in value[4:])
        )

    @staticmethod
    def _canonical_fact_id(value: object) -> bool:
        if type(value) is not str or not 4 <= len(value) <= 20 or value[0] != "f":
            return False
        digits = value[1:]
        if any(character not in "0123456789" for character in digits):
            return False
        counter = int(digits)
        return 1 <= counter <= 2**63 - 1 and value == f"f{counter:03d}"

    def _validate_calls_and_stages(
        self,
        conn: sqlite3.Connection,
        execution_hash: str,
        context: ExecutionToolContext,
    ) -> None:
        rows = conn.execute(
            "SELECT call_hash, tool_name, input_fingerprint, artifact_bytes, result_bytes, "
            "typeof(artifact_bytes), typeof(result_bytes) FROM tool_calls "
            "WHERE execution_hash = ?",
            (execution_hash,),
        ).fetchall()
        capture_resource_bytes = next(
            (
                len(resource.content)
                for resource in context.observation_resources
                if resource.resource_id == "task-input"
            ),
            None,
        )
        confirmed_capture = False
        capture_authority_calls: set[str] = set()
        dependent_publication = False
        output_calls: dict[str, str] = {}
        for (
            call_hash, tool_name, fingerprint, artifact_bytes, result_bytes,
            artifact_type, result_type,
        ) in rows:
            if (
                type(call_hash) is not str
                or len(call_hash) != 64
                or any(character not in "0123456789abcdef" for character in call_hash)
                or type(fingerprint) is not str
                or len(fingerprint) != 64
                or any(character not in "0123456789abcdef" for character in fingerprint)
                or tool_name not in self._TOOL_STAGES
                or (artifact_bytes is not None and artifact_type != "integer")
                or (result_bytes is not None and result_type != "integer")
                or (artifact_bytes is not None and artifact_bytes < 0)
                or (result_bytes is not None and result_bytes < 0)
            ):
                raise ToolRecoveryUnavailable("tool recovery call state is inconsistent")
            if tool_name == "capture_local_observation":
                reservations_valid = (
                    fingerprint == _CAPTURE_INPUT_FINGERPRINT
                    and capture_resource_bytes is not None
                    and artifact_bytes == capture_resource_bytes
                    and result_bytes == capture_resource_bytes
                )
            elif tool_name == "publish_observation":
                reservations_valid = artifact_bytes is not None and result_bytes is None
            elif tool_name == "read_artifact":
                reservations_valid = artifact_bytes is None
            else:
                reservations_valid = artifact_bytes is None and result_bytes is None
            if not reservations_valid:
                raise ToolRecoveryUnavailable("tool recovery reservations are inconsistent")

            stage_rows = conn.execute(
                "SELECT stage, state, output_id FROM tool_stages "
                "WHERE execution_hash = ? AND call_hash = ?",
                (execution_hash, call_hash),
            ).fetchall()
            stages = {str(stage): (str(state), output_id) for stage, state, output_id in stage_rows}
            if len(stages) != len(stage_rows) or not set(stages).issubset(self._TOOL_STAGES[tool_name]):
                raise ToolRecoveryUnavailable("tool recovery stages are inconsistent")
            for stage, (state, output_id) in stages.items():
                if state not in {"possibly_sent", "confirmed", "rejected"}:
                    raise ToolRecoveryUnavailable("tool recovery stages are inconsistent")
                if state != "confirmed" and output_id is not None:
                    raise ToolRecoveryUnavailable("tool recovery output binding is inconsistent")
                if tool_name == "capture_local_observation" and stage == "artifact":
                    output_valid = state != "confirmed" or self._canonical_artifact_id(output_id)
                elif tool_name == "publish_artifact_observation" and stage == "fact":
                    output_valid = state != "confirmed" or self._canonical_fact_id(output_id)
                else:
                    output_valid = output_id is None
                if not output_valid:
                    raise ToolRecoveryUnavailable("tool recovery output binding is inconsistent")
                if state == "confirmed" and output_id is not None:
                    prior_call = output_calls.setdefault(output_id, call_hash)
                    if prior_call != call_hash:
                        raise ToolRecoveryUnavailable(
                            "tool recovery output binding is duplicated"
                        )
            if tool_name == "capture_local_observation":
                capture_state = stages.get("artifact", (None, None))[0]
                if capture_state in {"possibly_sent", "confirmed"}:
                    capture_authority_calls.add(call_hash)
                confirmed_capture = confirmed_capture or capture_state == "confirmed"
            elif tool_name == "publish_artifact_observation":
                dependent_publication = dependent_publication or (
                    stages.get("fact", (None, None))[0] in {"possibly_sent", "confirmed"}
                )
            if tool_name == "publish_observation" and "fact" in stages:
                if stages.get("artifact", (None, None))[0] != "confirmed":
                    raise ToolRecoveryUnavailable("tool recovery stage order is inconsistent")

        if len(capture_authority_calls) > 1:
            raise ToolRecoveryUnavailable("multiple capture calls hold send authority")
        if dependent_publication and not confirmed_capture:
            raise ToolRecoveryUnavailable(
                "tool recovery publication prerequisite is missing"
            )

        orphan = conn.execute(
            "SELECT 1 FROM tool_stages AS stages "
            "LEFT JOIN tool_calls AS calls ON calls.execution_hash = stages.execution_hash "
            "AND calls.call_hash = stages.call_hash "
            "WHERE stages.execution_hash = ? AND calls.call_hash IS NULL LIMIT 1",
            (execution_hash,),
        ).fetchone()
        if orphan is not None:
            raise ToolRecoveryUnavailable("tool recovery stage is orphaned")

    def _validated_execution(
        self, conn: sqlite3.Connection, context: ExecutionToolContext,
    ) -> tuple[int, int, int, int, int, int]:
        execution_hash = self._execution_hash(context)
        row = conn.execute(
            "SELECT scope_hash, deadline_monotonic, max_calls, max_artifact_bytes, "
            "max_result_bytes, charged_calls, charged_artifact_bytes, charged_result_bytes, "
            "typeof(max_calls), typeof(max_artifact_bytes), typeof(max_result_bytes), "
            "typeof(charged_calls), typeof(charged_artifact_bytes), "
            "typeof(charged_result_bytes) "
            "FROM tool_executions WHERE execution_hash = ?",
            (execution_hash,),
        ).fetchone()
        expected = (
            self._scope_hash(context),
            float(context.deadline_monotonic),
            context.max_calls,
            context.max_artifact_bytes,
            context.max_result_bytes,
        )
        if row is None:
            raise ToolRecoveryUnavailable("execution recovery state is missing")
        if tuple(row[8:]) != ("integer",) * 6:
            raise ToolRecoveryUnavailable("tool recovery numeric storage is inconsistent")
        if tuple(row[:5]) != expected:
            raise ToolRecoveryConflict("execution recovery scope or configured limits do not match")
        computed = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(artifact_bytes), 0), "
            "COALESCE(SUM(result_bytes), 0) FROM tool_calls WHERE execution_hash = ?",
            (execution_hash,),
        ).fetchone()
        if computed is None or tuple(row[5:8]) != tuple(computed):
            raise ToolRecoveryUnavailable("tool recovery usage is inconsistent")
        self._validate_calls_and_stages(conn, execution_hash, context)
        return tuple(int(value) for value in row[2:8])  # type: ignore[return-value]

    def audit_execution(self, context: ExecutionToolContext) -> ToolExecutionAudit:
        """Read one validated execution snapshot without write or replay authority."""
        uri = f"file:{quote(self._path, safe='/')}?mode=ro"
        timeout = self._timeout_seconds
        if self._deadline_monotonic is not None:
            timeout = min(timeout, max(0.0, self._deadline_monotonic - time.monotonic()))
        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=timeout, isolation_level=None)
            conn.execute("PRAGMA query_only = ON")
            conn.execute("BEGIN DEFERRED")
            limits = self._validated_execution(conn, context)
            execution_hash = self._execution_hash(context)
            rows = conn.execute(
                "SELECT call_hash, tool_name, artifact_bytes, result_bytes, "
                "typeof(artifact_bytes), typeof(result_bytes) "
                "FROM tool_calls WHERE execution_hash = ? ORDER BY call_hash",
                (execution_hash,),
            ).fetchall()
            if any(
                (artifact_bytes is not None and artifact_type != "integer")
                or (result_bytes is not None and result_type != "integer")
                for _call_hash, _tool_name, artifact_bytes, result_bytes,
                artifact_type, result_type in rows
            ):
                raise ToolRecoveryUnavailable("tool recovery numeric storage is inconsistent")
            orphan = conn.execute(
                "SELECT 1 FROM tool_stages AS stages "
                "LEFT JOIN tool_calls AS calls ON calls.execution_hash = stages.execution_hash "
                "AND calls.call_hash = stages.call_hash "
                "WHERE stages.execution_hash = ? AND calls.call_hash IS NULL LIMIT 1",
                (execution_hash,),
            ).fetchone()
            if orphan is not None:
                raise ToolRecoveryUnavailable("tool recovery stage is orphaned")
            calls = tuple(
                ToolCallAudit(
                    call_hash=str(call_hash),
                    tool_name=str(tool_name),
                    artifact_bytes=None if artifact_bytes is None else int(artifact_bytes),
                    result_bytes=None if result_bytes is None else int(result_bytes),
                    stages=tuple(
                        (str(stage), str(state))
                        for stage, state in conn.execute(
                            "SELECT stage, state FROM tool_stages "
                            "WHERE execution_hash = ? AND call_hash = ? ORDER BY stage",
                            (execution_hash, call_hash),
                        ).fetchall()
                    ),
                )
                for call_hash, tool_name, artifact_bytes, result_bytes, _artifact_type, _result_type in rows
            )
            if any(value < 0 for value in limits) or any(
                len(call.call_hash) != 64
                or any(character not in "0123456789abcdef" for character in call.call_hash)
                or call.tool_name not in {
                    "capture_local_observation", "publish_artifact_observation",
                    "publish_observation", "finish_step", "read_artifact",
                }
                or (call.artifact_bytes is not None and call.artifact_bytes < 0)
                or (call.result_bytes is not None and call.result_bytes < 0)
                or any(
                    stage not in self._STAGES
                    or state not in {"possibly_sent", "confirmed", "rejected"}
                    for stage, state in call.stages
                )
                for call in calls
            ):
                raise ToolRecoveryUnavailable("tool recovery audit is inconsistent")
            conn.commit()
            return ToolExecutionAudit(*limits, calls)
        except (ToolRecoveryConflict, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
            raise ToolRecoveryUnavailable("tool recovery audit is unavailable") from exc
        finally:
            if conn is not None:
                conn.close()

    def open_execution(self, context: ExecutionToolContext) -> None:
        execution_hash = self._execution_hash(context)
        expected = (
            self._scope_hash(context),
            float(context.deadline_monotonic),
            context.max_calls,
            context.max_artifact_bytes,
            context.max_result_bytes,
        )
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT scope_hash, deadline_monotonic, max_calls, max_artifact_bytes, "
                    "max_result_bytes FROM tool_executions WHERE execution_hash = ?",
                    (execution_hash,),
                ).fetchone()
                if row is None:
                    conn.execute(
                        "INSERT INTO tool_executions "
                        "(execution_hash, scope_hash, deadline_monotonic, max_calls, "
                        "max_artifact_bytes, max_result_bytes) VALUES (?, ?, ?, ?, ?, ?)",
                        (execution_hash, *expected),
                    )
                elif row[1] is None and (row[0], *row[2:]) == (expected[0], *expected[2:]):
                    conn.execute(
                        "UPDATE tool_executions SET deadline_monotonic = ? "
                        "WHERE execution_hash = ?",
                        (expected[1], execution_hash),
                    )
                elif tuple(row) != expected:
                    raise ToolRecoveryConflict(
                        "execution recovery scope or configured limits do not match"
                    )
                self._validated_execution(conn, context)
                conn.commit()
        except (ToolRecoveryConflict, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def preflight_call(
        self,
        context: ExecutionToolContext,
        call_id: str,
        artifact_bytes: int | None,
        result_bytes: int | None = None,
    ) -> bool:
        """Reject a fresh call that cannot fit before its evidence is fingerprinted."""
        execution_hash = self._execution_hash(context)
        call_hash = self.call_hash(call_id)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                limits = self._validated_execution(conn, context)
                exists = conn.execute(
                    "SELECT 1 FROM tool_calls WHERE execution_hash = ? AND call_hash = ?",
                    (execution_hash, call_hash),
                ).fetchone()
                if exists is not None:
                    conn.commit()
                    return True
                max_calls, max_artifact, max_result, charged_calls, charged_artifact, charged_result = limits
                if charged_calls >= max_calls:
                    raise ToolRecoveryLimitExceeded("execution tool call budget is exhausted")
                if (artifact_bytes or 0) > max_artifact - charged_artifact:
                    raise ToolRecoveryLimitExceeded(
                        "execution Artifact byte budget would be exceeded"
                    )
                if (result_bytes or 0) > max_result - charged_result:
                    raise ToolRecoveryLimitExceeded(
                        "complete Artifact exceeds the remaining result byte budget"
                    )
                conn.commit()
                return False
        except (ToolRecoveryConflict, ToolRecoveryLimitExceeded, ToolRecoveryUnavailable):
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
        result_bytes: int | None = None,
    ) -> CallReservation:
        execution_hash = self._execution_hash(context)
        call_hash = self.call_hash(call_id)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                limits = self._validated_execution(conn, context)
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
                    if result_bytes is not None and row[3] != result_bytes:
                        raise ToolRecoveryConflict("result reservation does not match replay")
                    conn.commit()
                    return CallReservation(call_hash, True, row[2], row[3])

                (
                    max_calls, max_artifact, max_result, charged_calls,
                    charged_artifact, charged_result,
                ) = limits
                if tool_name == "capture_local_observation" and conn.execute(
                    "SELECT 1 FROM tool_stages AS stages JOIN tool_calls AS calls "
                    "ON calls.execution_hash = stages.execution_hash "
                    "AND calls.call_hash = stages.call_hash "
                    "WHERE stages.execution_hash = ? "
                    "AND calls.tool_name = 'capture_local_observation' "
                    "AND stages.stage = 'artifact' "
                    "AND stages.state IN ('possibly_sent', 'confirmed') LIMIT 1",
                    (execution_hash,),
                ).fetchone() is not None:
                    raise ToolRecoveryConflict(
                        "host observation already has capture authority"
                    )
                if charged_calls >= max_calls:
                    raise ToolRecoveryLimitExceeded("execution tool call budget is exhausted")
                artifact_charge = artifact_bytes or 0
                result_charge = result_bytes or 0
                if artifact_charge > max_artifact - charged_artifact:
                    raise ToolRecoveryLimitExceeded(
                        "execution Artifact byte budget would be exceeded"
                    )
                if result_charge > max_result - charged_result:
                    raise ToolRecoveryLimitExceeded(
                        "complete Artifact exceeds the remaining result byte budget"
                    )
                conn.execute(
                    "INSERT INTO tool_calls "
                    "(execution_hash, call_hash, tool_name, input_fingerprint, artifact_bytes, "
                    "result_bytes) VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        execution_hash, call_hash, tool_name, input_fingerprint,
                        artifact_bytes, result_bytes,
                    ),
                )
                conn.execute(
                    "UPDATE tool_executions SET charged_calls = charged_calls + 1, "
                    "charged_artifact_bytes = charged_artifact_bytes + ?, "
                    "charged_result_bytes = charged_result_bytes + ? WHERE execution_hash = ?",
                    (artifact_charge, result_charge, execution_hash),
                )
                self._validated_execution(conn, context)
                conn.commit()
                return CallReservation(call_hash, False, artifact_bytes, result_bytes)
        except (ToolRecoveryConflict, ToolRecoveryLimitExceeded, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def recover_call(
        self,
        context: ExecutionToolContext,
        call_id: str,
        tool_name: str,
        input_fingerprint: str,
    ) -> dict[str, str] | None:
        """Return exact durable stage state without admitting or charging a call."""
        execution_hash = self._execution_hash(context)
        call_hash = self.call_hash(call_id)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                self._validated_execution(conn, context)
                row = conn.execute(
                    "SELECT tool_name, input_fingerprint FROM tool_calls "
                    "WHERE execution_hash = ? AND call_hash = ?",
                    (execution_hash, call_hash),
                ).fetchone()
                if row is None:
                    conn.commit()
                    return None
                if tuple(row) != (tool_name, input_fingerprint):
                    raise ToolRecoveryConflict(
                        "call_id was already bound to different tool input"
                    )
                stages = {
                    str(stage): str(state)
                    for stage, state in conn.execute(
                        "SELECT stage, state FROM tool_stages "
                        "WHERE execution_hash = ? AND call_hash = ?",
                        (execution_hash, call_hash),
                    ).fetchall()
                }
                conn.commit()
                return stages
        except (ToolRecoveryConflict, ToolRecoveryUnavailable):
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
                limits = self._validated_execution(conn, context)
                row = conn.execute(
                    "SELECT tool_name, result_bytes FROM tool_calls "
                    "WHERE execution_hash = ? AND call_hash = ?",
                    (execution_hash, call_hash),
                ).fetchone()
                if row is None:
                    raise ToolRecoveryUnavailable("call recovery state is missing")
                if row[0] not in {"capture_local_observation", "read_artifact"}:
                    raise ToolRecoveryUnavailable("tool does not reserve result bytes")
                if row[1] is not None:
                    if row[1] != byte_length:
                        raise ToolRecoveryConflict("result reservation does not match replay")
                    conn.commit()
                    return
                max_result = limits[2]
                charged_result = limits[5]
                if byte_length > max_result - charged_result:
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
                self._validated_execution(conn, context)
                conn.commit()
        except (ToolRecoveryConflict, ToolRecoveryLimitExceeded, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def stage_state(
        self, context: ExecutionToolContext, call_hash: str, stage: str,
    ) -> str | None:
        if stage not in self._STAGES:
            raise ValueError("invalid tool stage")
        execution_hash = self._execution_hash(context)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                self._validated_execution(conn, context)
                call = conn.execute(
                    "SELECT 1 FROM tool_calls WHERE execution_hash = ? AND call_hash = ?",
                    (execution_hash, call_hash),
                ).fetchone()
                if call is None:
                    raise ToolRecoveryUnavailable("call recovery state is missing")
                row = conn.execute(
                    "SELECT state FROM tool_stages WHERE execution_hash = ? "
                    "AND call_hash = ? AND stage = ?",
                    (execution_hash, call_hash, stage),
                ).fetchone()
                conn.commit()
                return None if row is None else str(row[0])
        except (ToolRecoveryConflict, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def mark_stage_possible(
        self, context: ExecutionToolContext, call_hash: str, stage: str,
    ) -> None:
        self._write_stage(context, call_hash, stage, "possibly_sent", preserve_terminal=True)

    def confirm_stage(
        self,
        context: ExecutionToolContext,
        call_hash: str,
        stage: str,
        output_id: str | None = None,
    ) -> None:
        self._write_stage(
            context, call_hash, stage, "confirmed", preserve_terminal=False,
            output_id=output_id,
        )

    def has_confirmed_output(
        self,
        context: ExecutionToolContext,
        tool_name: str,
        stage: str,
        output_id: str,
    ) -> bool:
        """Check an exact validated output binding in this execution scope."""
        if tool_name not in self._TOOL_STAGES or stage not in self._TOOL_STAGES[tool_name]:
            raise ValueError("invalid tool output stage")
        if (
            tool_name == "capture_local_observation"
            and not self._canonical_artifact_id(output_id)
        ) or (
            tool_name == "publish_artifact_observation"
            and not self._canonical_fact_id(output_id)
        ):
            return False
        execution_hash = self._execution_hash(context)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                self._validated_execution(conn, context)
                row = conn.execute(
                    "SELECT 1 FROM tool_stages AS stages JOIN tool_calls AS calls "
                    "ON calls.execution_hash = stages.execution_hash "
                    "AND calls.call_hash = stages.call_hash "
                    "WHERE stages.execution_hash = ? AND calls.tool_name = ? "
                    "AND stages.stage = ? AND stages.state = 'confirmed' "
                    "AND stages.output_id = ? LIMIT 1",
                    (execution_hash, tool_name, stage, output_id),
                ).fetchone()
                conn.commit()
                return row is not None
        except (ToolRecoveryConflict, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def resolve_stage_rejection(
        self,
        context: ExecutionToolContext,
        call_hash: str,
        stage: str,
        *,
        had_prior_uncertainty: bool,
    ) -> bool:
        if stage not in self._STAGES:
            raise ValueError("invalid tool stage")
        execution_hash = self._execution_hash(context)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                self._validated_execution(conn, context)
                row = conn.execute(
                    "SELECT state FROM tool_stages WHERE execution_hash = ? "
                    "AND call_hash = ? AND stage = ?",
                    (execution_hash, call_hash, stage),
                ).fetchone()
                if had_prior_uncertainty or (row is not None and row[0] == "confirmed"):
                    conn.commit()
                    return False
                conn.execute(
                    "INSERT INTO tool_stages "
                    "(execution_hash, call_hash, stage, state, output_id) "
                    "VALUES (?, ?, ?, 'rejected', NULL) "
                    "ON CONFLICT(execution_hash, call_hash, stage) "
                    "DO UPDATE SET state = 'rejected', output_id = NULL",
                    (execution_hash, call_hash, stage),
                )
                self._validated_execution(conn, context)
                conn.commit()
                return True
        except (ToolRecoveryConflict, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc

    def _write_stage(
        self,
        context: ExecutionToolContext,
        call_hash: str,
        stage: str,
        state: str,
        *,
        preserve_terminal: bool,
        output_id: str | None = None,
    ) -> None:
        if stage not in self._STAGES:
            raise ValueError("invalid tool stage")
        execution_hash = self._execution_hash(context)
        try:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                self._validated_execution(conn, context)
                call = conn.execute(
                    "SELECT tool_name FROM tool_calls WHERE execution_hash = ? AND call_hash = ?",
                    (execution_hash, call_hash),
                ).fetchone()
                if call is None or stage not in self._TOOL_STAGES.get(call[0], ()):
                    raise ToolRecoveryUnavailable("call recovery stage is invalid")
                row = conn.execute(
                    "SELECT state, output_id FROM tool_stages WHERE execution_hash = ? "
                    "AND call_hash = ? AND stage = ?",
                    (execution_hash, call_hash, stage),
                ).fetchone()
                output_bearing = (call[0], stage) in {
                    ("capture_local_observation", "artifact"),
                    ("publish_artifact_observation", "fact"),
                }
                if call[0] == "capture_local_observation" and state in {
                    "possibly_sent", "confirmed",
                } and conn.execute(
                    "SELECT 1 FROM tool_stages AS stages JOIN tool_calls AS calls "
                    "ON calls.execution_hash = stages.execution_hash "
                    "AND calls.call_hash = stages.call_hash "
                    "WHERE stages.execution_hash = ? AND stages.call_hash != ? "
                    "AND calls.tool_name = 'capture_local_observation' "
                    "AND stages.stage = 'artifact' "
                    "AND stages.state IN ('possibly_sent', 'confirmed') LIMIT 1",
                    (execution_hash, call_hash),
                ).fetchone() is not None:
                    raise ToolRecoveryConflict(
                        "host observation already has capture authority"
                    )
                if (
                    state == "confirmed"
                    and output_bearing
                    and (row is None or row[0] not in {"possibly_sent", "confirmed"})
                ):
                    raise ToolRecoveryConflict(
                        "output confirmation requires a possibly-sent stage"
                    )
                if row is not None and row[0] == "confirmed" and preserve_terminal:
                    pass
                elif row is not None and row[0] == "confirmed" and row[1] != output_id:
                    raise ToolRecoveryConflict("confirmed output binding does not match replay")
                elif row is None:
                    conn.execute(
                        "INSERT INTO tool_stages "
                        "(execution_hash, call_hash, stage, state, output_id) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (execution_hash, call_hash, stage, state, output_id),
                    )
                elif not preserve_terminal or row[0] == "possibly_sent":
                    conn.execute(
                        "UPDATE tool_stages SET state = ?, output_id = ? "
                        "WHERE execution_hash = ? AND call_hash = ? AND stage = ?",
                        (state, output_id, execution_hash, call_hash, stage),
                    )
                self._validated_execution(conn, context)
                conn.commit()
        except (ToolRecoveryConflict, ToolRecoveryUnavailable):
            raise
        except (OSError, sqlite3.Error) as exc:
            raise ToolRecoveryUnavailable("tool recovery store is unavailable") from exc
