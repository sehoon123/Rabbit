"""Minimal running-execution journal.

The journal is an observation aid, not a recovery state machine.  It exists only
while an Execute task is running and is removed when that task returns.  Server
execution fencing remains the authority for claims and results.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading

from cairn.dispatcher.config import (
    parse_pi_cli_command_json,
    validate_pi_sdk_worker_environment,
    validate_worker_environment,
)
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.fs import (
    decode_recovery_json,
    fsync_directory_if_supported,
    read_bounded_regular_file,
    RecoveryNamespaceLock,
    restrict_private_directory,
)

_MAX_CHECKPOINT_BYTES = 32 * 1024 * 1024


class StepRecoveryStore:
    """Persist only the identity and observations of a currently running Step."""

    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        restrict_private_directory(root)
        self._lock = threading.RLock()
        self._namespace_lock = RecoveryNamespaceLock(root)

    def _path(self, project_id: str, step_id: str) -> Path:
        digest = hashlib.sha256(json.dumps([project_id, step_id]).encode()).hexdigest()
        return self.root / f"{digest}.json"

    @staticmethod
    def encoded_checkpoint(value: dict) -> bytes:
        if value.get("status") != "running":
            raise ValueError("Step journal status must be running")
        return json.dumps({**value, "version": 1}, ensure_ascii=False).encode("utf-8")

    @staticmethod
    def _validate(value: object, project_id: str, step_id: str) -> dict:
        if (
            type(value) is not dict
            or value.get("version") != 1
            or value.get("status") != "running"
            or value.get("project_id") != project_id
            or value.get("step_id") != step_id
            or not isinstance(value.get("execution_id"), str)
            or not value["execution_id"]
            or type(value.get("project_epoch")) is not int
            or type(value.get("generation")) is not int
            or value["generation"] < 1
        ):
            raise ValueError("invalid running Step journal")
        return value

    def load_with_digest(
        self, project_id: str, step_id: str,
    ) -> tuple[dict | None, str | None]:
        path = self._path(project_id, step_id)
        try:
            encoded = read_bounded_regular_file(
                path, minimum=2, maximum=_MAX_CHECKPOINT_BYTES,
            )
            value = decode_recovery_json(
                encoded,
                allow_legacy_execute_codec=True,
                reject_nonfinite=False,
            )
            return self._validate(value, project_id, step_id), hashlib.sha256(encoded).hexdigest()
        except FileNotFoundError:
            return None, None
        except (OSError, TypeError, ValueError, KeyError, OverflowError, RecursionError):
            # Old or corrupt state has no dispatch authority.  Drop it instead of
            # creating a gate that requires operator attention.
            self.delete(project_id, step_id)
            return None, None

    def load(self, project_id: str, step_id: str) -> dict | None:
        value, _ = self.load_with_digest(project_id, step_id)
        return value

    def for_step(self, project, step) -> dict | None:
        record = self.load(project.project.id, step.id)
        if record is None:
            return None
        if record.get("instance") != [project.project.created_at, step.created_at]:
            self.delete(project.project.id, step.id)
            return None
        return record

    def save(self, value: dict) -> None:
        encoded = self.encoded_checkpoint(value)
        path = self._path(value["project_id"], value["step_id"])
        with self._lock, self._namespace_lock:
            fd, temporary = tempfile.mkstemp(prefix=".checkpoint-", dir=self.root)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(encoded)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, path)
                fsync_directory_if_supported(self.root)
            finally:
                if os.path.exists(temporary):
                    os.unlink(temporary)

    def save_if_digest(self, value: dict, expected_sha256: str) -> bool:
        path = self._path(value["project_id"], value["step_id"])
        with self._lock, self._namespace_lock:
            try:
                encoded = read_bounded_regular_file(
                    path, minimum=2, maximum=_MAX_CHECKPOINT_BYTES,
                )
            except (OSError, ValueError):
                return False
            if hashlib.sha256(encoded).hexdigest() != expected_sha256:
                return False
            self.save(value)
            return True

    def delete(self, project_id: str, step_id: str) -> bool:
        with self._lock, self._namespace_lock:
            path = self._path(project_id, step_id)
            try:
                path.unlink()
            except FileNotFoundError:
                return False
            fsync_directory_if_supported(self.root)
            return True

    # Compatibility surfaces are deliberately inert: there are no archived,
    # pending-commit, pending-summary, or event-recovery lanes anymore.
    def archive(self, project_id: str, step_id: str) -> bool:
        return self.delete(project_id, step_id)

    def archive_if_digest(
        self, project_id: str, step_id: str, expected_sha256: str,
    ) -> str:
        record, digest = self.load_with_digest(project_id, step_id)
        if record is None:
            return "absent"
        if digest != expected_sha256:
            return "mismatch"
        return "archived" if self.delete(project_id, step_id) else "absent"

    def commit_pending_for_project(self, project_id: str) -> list[dict]:
        return []

    def journaled_runtime_proof_for_project(self, project_id: str) -> list[dict]:
        return []

    def pending_runtime_terminal_ids(self, project_id: str) -> set[str]:
        return set()

    @staticmethod
    def sdk_finish_record(record: dict | None) -> bool:
        return False

    @staticmethod
    def sdk_finish_marker(record: dict | None) -> bool:
        return False

    @staticmethod
    def sdk_finish_marker_due(record: dict | None) -> bool:
        return False

    @staticmethod
    def eligible(record: dict | None) -> bool:
        return record is None

    @staticmethod
    def ready(record: dict | None, current_identity: ExecuteIdentity) -> bool:
        if record is None:
            return True
        return (
            record.get("status") == "running"
            and (
                record.get("execution_id"),
                record.get("project_epoch"),
                record.get("generation"),
            )
            == (
                current_identity.execution_id,
                current_identity.project_epoch,
                current_identity.generation,
            )
        )


def worker_identity(worker) -> str:
    # Preserve the existing worker digest: it is useful diagnostic metadata even
    # though a journal can no longer authorize recovery or block a fresh claim.
    env = validate_worker_environment(
        getattr(worker, "name", "<unknown>"), getattr(worker, "env", None),
    )
    legacy = [worker.name, worker.type, {k: env.get(k) for k in
              ("PI_MODEL", "PI_BASE_URL", "PI_PROVIDER_API", "PI_CLI")}]
    configured_command_value = env.get("PI_CLI_COMMAND_JSON", "")
    if type(configured_command_value) is not str:
        raise ValueError("PI_CLI_COMMAND_JSON must be a string")
    configured_command = configured_command_value.strip()
    provider_config = None
    if worker.type == "pi" and worker.pi_execute_backend == "sdk":
        provider_config = validate_pi_sdk_worker_environment(worker.name, env)
    if worker.type == "pi" and worker.pi_execute_backend == "cli" and configured_command:
        identity = [
            "pi-cli-command-v1",
            worker.name,
            worker.type,
            {key: env.get(key) for key in (
                "PI_MODEL", "PI_BASE_URL", "PI_PROVIDER_API",
            )},
            list(parse_pi_cli_command_json(configured_command)),
        ]
    elif worker.type != "pi" or worker.pi_execute_backend == "cli":
        identity = legacy
    elif provider_config is not None:
        identity = [
            "pi-sdk-custom-provider-v1",
            worker.name,
            worker.type,
            provider_config,
        ]
    else:
        identity = ["pi-sdk-v1", legacy, env.get("PI_PROVIDER")]
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
