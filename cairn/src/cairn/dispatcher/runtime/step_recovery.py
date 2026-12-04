"""Private, atomic Step checkpoints for a single local dispatcher.

This journal is deliberately separate from the FGS graph: a failed serialization
is not a confirmed Fact. Never store provider credentials here. A missing session
following a started action requires inspection, not an automatic action replay.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import math
import uuid

from pydantic import TypeAdapter, ValidationError

from cairn.dispatcher.config import (
    parse_pi_cli_command_json,
    validate_pi_sdk_worker_environment,
    validate_worker_environment,
)
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.cleanup_recovery import (
    cleanup_event_matches, has_cleanup_evidence, is_linux_cleanup_payload, verified_cleanup_payload,
)
from cairn.dispatcher.runtime.fs import (
    decode_recovery_json,
    fsync_directory_if_supported,
    read_bounded_regular_file,
    RecoveryNamespaceLock,
    restrict_private_directory,
)
from cairn.dispatcher.runtime.runtime_terminal import cleanup_payload, validate_cleanup_observation
from cairn.server.models import RuntimeLifecycleEventRequest


_RUNTIME_EVENT_ADAPTER = TypeAdapter(RuntimeLifecycleEventRequest)
_MAX_FACT_ID_LENGTH = 256
_MAX_CHECKPOINT_BYTES = 32 * 1024 * 1024
_SDK_FINISH_PRE_EVENT_ATTENTION_REASONS = {
    'sdk_finish_marker_execution_mismatch',
    'sdk_finish_marker_fact_missing',
    'sdk_finish_marker_instance_changed',
    'sdk_finish_marker_project_missing',
    'sdk_finish_marker_step_fact_mismatch',
    'sdk_finish_marker_step_missing',
}


def _wire_safe_idempotency_key(value: object) -> bool:
    return (
        isinstance(value, str) and 1 <= len(value) <= 128 and value == value.strip()
        and all(character == '\t' or ' ' <= character <= '~' or '\x80' <= character <= '\xff'
                for character in value)
    )


def execute_recovery_retry_delay(attempts: int) -> int:
    return min(300, 5 * (2 ** min(attempts, 6)))


class StepRecoveryStore:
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
    def _unreadable_checkpoint(project_id: str, step_id: str) -> dict:
        return {
            'status': 'needs_attention',
            'reason': 'checkpoint_unreadable',
            'project_id': project_id,
            'step_id': step_id,
        }

    def load_with_digest(
        self, project_id: str, step_id: str,
    ) -> tuple[dict | None, str | None]:
        """Decode, validate, and digest one bounded read of a checkpoint."""
        path = self._path(project_id, step_id)
        if not path.exists():
            return None, None
        try:
            encoded = read_bounded_regular_file(
                path, minimum=2, maximum=_MAX_CHECKPOINT_BYTES,
            )
            value = decode_recovery_json(
                encoded,
                allow_legacy_execute_codec=True,
                reject_nonfinite=False,
            )
            value = self._validate_loaded_checkpoint(value, project_id, step_id)
            return value, hashlib.sha256(encoded).hexdigest()
        except (ValueError, ValidationError, OSError, TypeError, KeyError, OverflowError, RecursionError):
            # Fail closed; never turn a corrupt journal into permission to rerun.
            return self._unreadable_checkpoint(project_id, step_id), None

    def load(self, project_id: str, step_id: str) -> dict | None:
        value, _digest = self.load_with_digest(project_id, step_id)
        return value

    @staticmethod
    def _validate_loaded_checkpoint(
        value: object, project_id: str, step_id: str,
    ) -> dict:
        if (not isinstance(value, dict) or value.get('project_id') != project_id
                or value.get('step_id') != step_id or value.get('version') != 1
                or value.get('status') not in {
                    'claim_pending', 'submit_pending', 'running', 'summary_pending',
                    'commit_pending', 'runtime_event_pending', 'cleanup_event_pending',
                    'needs_attention', 'done',
                }):
            raise ValueError('invalid checkpoint')
        if value.get('cleanup_observation') is not None:
            validate_cleanup_observation(value['cleanup_observation'])
        if any(not isinstance(value.get(k, 0), int) or value.get(k, 0) < 0
               for k in ('claim_attempts', 'summary_attempts', 'commit_attempts')):
            raise ValueError('invalid attempts')
        if not isinstance(value.get('commit_key'), str) or not value['commit_key']:
            raise ValueError('invalid commit key')
        runtime_seq = value.get('runtime_seq')
        if (type(runtime_seq) is not int or runtime_seq < 0
                or runtime_seq > 2**53 - 1):
            raise ValueError('invalid runtime sequence')
        if type(value.get('runtime_terminal_recorded')) is not bool:
            raise ValueError('invalid runtime terminal state')
        if type(value.get('cleanup_confirmed', False)) is not bool:
            raise ValueError('invalid cleanup confirmation state')
        marker_present = (
            'sdk_domain_finished' in value or 'sdk_outcome_fact_id' in value
        )
        if marker_present:
            fact_id = value.get('sdk_outcome_fact_id')
            if (value.get('sdk_domain_finished') is not True
                    or not isinstance(fact_id, str) or not fact_id
                    or len(fact_id) > _MAX_FACT_ID_LENGTH
                    or not isinstance(value.get('instance'), list)
                    or len(value['instance']) != 2
                    or not all(isinstance(item, str) and item for item in value['instance'])
                    or not isinstance(value.get('worker'), str) or not value['worker']
                    or not isinstance(value.get('worker_identity'), str)
                    or not value['worker_identity']
                    or not isinstance(value.get('lease_expires_at'), str)
                    or not value['lease_expires_at']
                    or not isinstance(value.get('execution_id'), str)
                    or not value['execution_id']
                    or type(value.get('project_epoch')) is not int
                    or value['project_epoch'] < 0
                    or type(value.get('generation')) is not int
                    or value['generation'] < 1
                    or value['status'] not in {
                        'running', 'runtime_event_pending', 'cleanup_event_pending',
                        'needs_attention', 'done'
                    }):
                raise ValueError('invalid sdk finish marker')
            event_present = 'runtime_event' in value
            post_fields_present = (
                'post_event_status' in value or 'runtime_event_outcome' in value
            )
            marker_event_valid = False
            if event_present:
                event = _RUNTIME_EVENT_ADAPTER.validate_python(
                    value['runtime_event'], strict=True,
                )
                marker_event_valid = (
                    event.type == 'runtime_terminal'
                    and event.runtime_seq == 1
                    and value.get('post_event_status') == 'done'
                    and value.get('runtime_event_outcome') == 'success'
                )
            phase_valid = {
                'running': (
                    runtime_seq == 0
                    and not value['runtime_terminal_recorded']
                    and not event_present
                    and not post_fields_present
                ),
                'runtime_event_pending': (
                    runtime_seq == 0
                    and not value['runtime_terminal_recorded']
                    and marker_event_valid
                ),
                'cleanup_event_pending': (
                    runtime_seq == 1
                    and value['runtime_terminal_recorded']
                    and marker_event_valid
                    and value.get('cleanup_confirmed') is not True
                    and type(value.get('cleanup_event')) is dict
                    and value['cleanup_event'].get('type') == 'cleanup_confirmed'
                    and value['cleanup_event'].get('runtime_seq') == 2
                    and value.get('cleanup_payload') == value['cleanup_event'].get('payload')
                    and value.get('cleanup_post_event_status') == 'done'
                    and isinstance(value.get('cleanup_event_key'), str)
                    and bool(value['cleanup_event_key'])
                ),
                'done': (
                    runtime_seq in {1, 2}
                    and value['runtime_terminal_recorded']
                    and marker_event_valid
                    and (
                        runtime_seq == 1
                        and value.get('cleanup_confirmed') is not True
                        or runtime_seq == 2
                        and value.get('cleanup_confirmed') is True
                        and type(value.get('cleanup_event')) is dict
                        and value['cleanup_event'].get('type') == 'cleanup_confirmed'
                        and value['cleanup_event'].get('runtime_seq') == 2
                    )
                ),
                'needs_attention': (
                    runtime_seq == 0
                    and not value['runtime_terminal_recorded']
                    and (
                        (not event_present
                         and not post_fields_present
                         and isinstance(value.get('reason'), str)
                         and value['reason']
                         in _SDK_FINISH_PRE_EVENT_ATTENTION_REASONS)
                        or (marker_event_valid
                            and value.get('reason') == 'runtime_event_rejected')
                    )
                    or (runtime_seq == 1 and value['runtime_terminal_recorded']
                        and marker_event_valid
                        and value.get('reason') == 'cleanup_event_rejected'
                        and value.get('cleanup_delivery_blocked') is True
                        and value.get('cleanup_confirmed') is not True)
                ),
            }[value['status']]
            if not phase_valid:
                raise ValueError('invalid sdk finish marker phase')
            try:
                ExecuteIdentity.from_headers({
                    'X-Rabbit-Execution-Id': value['execution_id'],
                    'X-Rabbit-Project-Epoch': str(value['project_epoch']),
                    'X-Rabbit-Generation': str(value['generation']),
                    'X-Rabbit-Lease-Expires-At': value['lease_expires_at'],
                })
            except ValueError:
                raise ValueError('invalid sdk finish marker identity') from None
        runtime_terminal_key = value.get('runtime_terminal_key')
        if (not isinstance(runtime_terminal_key, str) or not runtime_terminal_key
                or len(runtime_terminal_key) > 128):
            raise ValueError('invalid runtime terminal key')
        pre_claim_record = (
            value['status'] == 'claim_pending'
            or (value['status'] == 'needs_attention' and value.get('execution_id') is None)
        )
        if pre_claim_record or value['status'] == 'submit_pending':
            if (not isinstance(value.get('instance'), list)
                    or len(value['instance']) != 2
                    or not all(isinstance(item, str) and item for item in value['instance'])
                    or not isinstance(value.get('worker'), str) or not value['worker']
                    or not isinstance(value.get('worker_identity'), str) or not value['worker_identity']
                    or not isinstance(value.get('submission_key'), str) or not value['submission_key']
                    or not isinstance(value.get('release_key'), str) or not value['release_key']
                    or not isinstance(value.get('created_at'), (int, float))
                    or not math.isfinite(value['created_at'])):
                raise ValueError('invalid pending claim or submission')
        if not pre_claim_record and (
                not isinstance(value.get('execution_id'), str)
                or not value['execution_id']
                or not isinstance(value.get('project_epoch'), int)
                or value['project_epoch'] < 0
                or not isinstance(value.get('generation'), int)
                or value['generation'] < 1):
            raise ValueError('invalid execution identity')
        if value['status'] == 'submit_pending':
            command_keys = [value[key] for key in (
                'submission_key', 'release_key', 'commit_key', 'runtime_terminal_key',
            )]
            if 'cleanup_event_key' in value:
                command_keys.append(value['cleanup_event_key'])
            if (
                type(value.get('claim_project_epoch')) is not int
                or value['claim_project_epoch'] != value['project_epoch']
                or type(value['project_epoch']) is not int
                or type(value['generation']) is not int
                or type(value.get('graph_yaml')) is not str
                or any(not _wire_safe_idempotency_key(key) for key in command_keys)
                or len(set(command_keys)) != len(command_keys)
                or type(value.get('submit_admission_attempts', 0)) is not int
                or value.get('submit_admission_attempts', 0) < 0
                or runtime_seq != 0 or value['runtime_terminal_recorded'] or has_cleanup_evidence(value)
                or value.get('summary_attempts', 0) != 0 or value.get('commit_attempts', 0) != 0
                or any(value.get(field) is not None for field in (
                    'session', 'payload', 'runtime_event', 'post_event_status', 'runtime_event_outcome', 'last_outcome',
                ))
            ):
                raise ValueError('invalid pre-launch submission')
            ExecuteIdentity.from_headers({
                'X-Rabbit-Execution-Id': value['execution_id'],
                'X-Rabbit-Project-Epoch': str(value['project_epoch']),
                'X-Rabbit-Generation': str(value['generation']),
                'X-Rabbit-Lease-Expires-At': value['lease_expires_at'],
            })
        if value['status'] == 'runtime_event_pending':
            event = _RUNTIME_EVENT_ADAPTER.validate_python(
                value.get('runtime_event'), strict=True,
            )
            if (event.type != 'runtime_terminal'
                    or value['runtime_terminal_recorded']
                    or event.runtime_seq != runtime_seq + 1
                    or value.get('post_event_status') not in {
                        'commit_pending', 'needs_attention', 'done'
                    }
                    or value.get('runtime_event_outcome') not in {
                        'success', 'commit_pending', 'cancelled', 'failed',
                        'unhealthy', 'rejected', 'needs_attention'
                    }):
                raise ValueError('invalid pending runtime event')
        if value['status'] == 'cleanup_event_pending':
            if (not value['runtime_terminal_recorded']
                    or value.get('cleanup_confirmed') is True
                    or runtime_seq != 1
                    or not cleanup_event_matches(value, 'execute', value.get('cleanup_event'))
                    or value.get('cleanup_post_event_status') not in {
                        'commit_pending', 'needs_attention', 'done'
                    }
                    or not isinstance(value.get('cleanup_event_key'), str)
                    or not value['cleanup_event_key']
                    or len(value['cleanup_event_key']) > 128):
                raise ValueError('invalid pending cleanup event')
        delay = value.get('retry_after', 0)
        if not isinstance(delay, (int, float)) or not math.isfinite(delay):
            raise ValueError('invalid retry timestamp')
        return value

    def commit_pending_for_project(self, project_id: str) -> list[dict]:
        return self._canonical_records_for_project(project_id, {'commit_pending'})

    def journaled_runtime_proof_for_project(self, project_id: str) -> list[dict]:
        """Find due proof without depending on the scheduling projection that may be refused."""
        due: list[dict] = []
        for record in self._canonical_records_for_project(
            project_id, {'runtime_event_pending', 'cleanup_event_pending', 'needs_attention', 'done'},
        ):
            if record['status'] == 'runtime_event_pending':
                if not record.get('runtime_delivery_blocked') and self.eligible(record):
                    due.append(record)
                continue
            if (record.get('runtime_terminal_recorded') is not True or record.get('cleanup_confirmed')
                    or record.get('cleanup_delivery_blocked') or record.get('runtime_delivery_blocked')):
                continue
            # After the terminal receipt, a later tick can freeze the recorded cleanup
            # observation. Linux sequence 2 still belongs exclusively to its scanner.
            payload = cleanup_payload(record.get('cleanup_observation'))
            if (payload is not None and not is_linux_cleanup_payload(payload)
                    and verified_cleanup_payload(record, 'execute', None, payload) is not None
                    and (record['status'] != 'cleanup_event_pending' or self.eligible(record))):
                due.append(record)
        return due

    def pending_runtime_terminal_ids(self, project_id: str) -> set[str]:
        """Identify executions whose commit or runtime receipt lane owns sequence 1."""
        return {
            record['execution_id'] for record in self._canonical_records_for_project(
                project_id, {'commit_pending', 'runtime_event_pending'},
            )
        }

    def _canonical_records_for_project(self, project_id: str, statuses: set[str]) -> list[dict]:
        """Inspect canonical journals without requiring a Server projection."""
        pending: list[dict] = []
        try:
            paths = sorted(self.root.glob("*.json"))
        except OSError:
            return pending
        for path in paths:
            if path.name.startswith("archived-"):
                continue
            try:
                raw = decode_recovery_json(
                    read_bounded_regular_file(
                        path, minimum=2, maximum=_MAX_CHECKPOINT_BYTES,
                    ),
                    allow_legacy_execute_codec=True,
                    reject_nonfinite=False,
                )
                if (
                    type(raw) is dict
                    and raw.get("project_id") == project_id
                    and raw.get("status") in statuses
                    and isinstance(raw.get("step_id"), str)
                    and self._path(project_id, raw["step_id"]) == path
                ):
                    record = self.load(project_id, raw["step_id"])
                    if type(record) is dict and record.get("status") in statuses:
                        pending.append(record)
            except (OSError, UnicodeError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
                continue
        return pending

    def for_step(self, project, step) -> dict | None:
        project_id = project.project.id
        step_id = step.id
        record, digest = self.load_with_digest(project_id, step_id)
        instance = [project.project.created_at, step.created_at]
        if (
            record
            and record.get("reason") != "checkpoint_identity_isolated"
            and record.get("instance") is not None
            and record["instance"] != instance
        ):
            # IDs may be reused after deleting a project. Preserve old evidence,
            # but never replay it into a newly created project with the same ID.
            # The digest check is inside the namespace lock: a replacement (in
            # particular an isolation sentinel) belongs to a later scan.
            if digest is None:
                return record
            archived = self.archive_if_digest(project_id, step_id, digest)
            if archived in {"archived", "absent"}:
                return None
            return self.load(project_id, step_id)
        return record

    def save(self, value: dict) -> None:
        with self._lock, self._namespace_lock:
            self._save_locked(value)

    def save_if_digest(self, value: dict, expected_sha256: str) -> bool:
        """Durably save only while the exact checkpoint bytes remain current."""
        path = self._path(value['project_id'], value['step_id'])
        with self._lock, self._namespace_lock:
            try:
                encoded = read_bounded_regular_file(
                    path, minimum=2, maximum=_MAX_CHECKPOINT_BYTES,
                )
            except (OSError, ValueError):
                return False
            if hashlib.sha256(encoded).hexdigest() != expected_sha256:
                return False
            # Keep the public writer as the deterministic persistence-failure
            # seam. Both locks are re-entrant, so the digest comparison and the
            # replacement remain one namespace-locked operation.
            self.save(value)
            return True

    @staticmethod
    def encoded_checkpoint(value: dict) -> bytes:
        """Return the exact UTF-8 bytes used by the durable writer."""
        return json.dumps({**value, 'version': 1}, ensure_ascii=False).encode('utf-8')

    def _save_locked(self, value: dict) -> None:
        path = self._path(value['project_id'], value['step_id'])
        encoded = self.encoded_checkpoint(value)
        fd, tmp = tempfile.mkstemp(prefix='.checkpoint-', dir=self.root)
        try:
            with os.fdopen(fd, 'wb') as f:
                f.write(encoded)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
            fsync_directory_if_supported(self.root)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    def archive_if_digest(
        self, project_id: str, step_id: str, expected_sha256: str,
    ) -> str:
        """Archive one exact checkpoint, reporting archive, absence, or CAS miss."""
        with self._lock, self._namespace_lock:
            path = self._path(project_id, step_id)
            try:
                encoded = read_bounded_regular_file(
                    path, minimum=2, maximum=_MAX_CHECKPOINT_BYTES,
                )
            except FileNotFoundError:
                return "absent"
            except (OSError, ValueError):
                return "mismatch"
            if hashlib.sha256(encoded).hexdigest() != expected_sha256:
                return "mismatch"
            os.replace(path, self.root / f"archived-{uuid.uuid4().hex}.json")
            fsync_directory_if_supported(self.root)
            return "archived"

    def archive(self, project_id: str, step_id: str) -> bool:
        """Preserve a superseded checkpoint before a fresh authority claim."""
        with self._lock, self._namespace_lock:
            path = self._path(project_id, step_id)
            if not path.exists():
                return False
            os.replace(path, self.root / f"archived-{uuid.uuid4().hex}.json")
            fsync_directory_if_supported(self.root)
            return True

    @staticmethod
    def sdk_finish_record(record: dict | None) -> bool:
        """Return whether a validated checkpoint contains SDK finish evidence."""
        return bool(
            record is not None
            and record.get('sdk_domain_finished') is True
            and isinstance(record.get('sdk_outcome_fact_id'), str)
            and 0 < len(record['sdk_outcome_fact_id']) <= _MAX_FACT_ID_LENGTH
            and record.get('status') in {
                'running', 'runtime_event_pending', 'cleanup_event_pending', 'needs_attention', 'done'
            }
        )

    @classmethod
    def sdk_finish_marker(cls, record: dict | None) -> bool:
        """Return only a validated, pre-runtime-event SDK finish marker."""
        return bool(
            cls.sdk_finish_record(record)
            and record.get('status') == 'running'
            and record.get('runtime_terminal_recorded') is False
        )

    @classmethod
    def sdk_finish_marker_due(cls, record: dict | None) -> bool:
        return cls.sdk_finish_marker(record) and record.get('retry_after', 0) <= time.time()

    @staticmethod
    def eligible(record: dict | None) -> bool:
        if record is None:
            return True
        if record.get('status') in {'claim_pending', 'submit_pending'}:
            return record.get('retry_after', 0) <= time.time()
        if record.get('status') in {'runtime_event_pending', 'cleanup_event_pending'}:
            return record.get('retry_after', 0) <= time.time()
        return (record.get('status') in {'summary_pending', 'commit_pending'}
                and bool(record.get('session') or record.get('payload'))
                and record.get('retry_after', 0) <= time.time())

    @classmethod
    def ready(cls, record: dict | None, current_identity: ExecuteIdentity) -> bool:
        if record is None:
            return True
        if cls.sdk_finish_record(record):
            return False
        return (
            record.get('execution_id'),
            record.get('project_epoch'),
            record.get('generation'),
        ) == (
            current_identity.execution_id,
            current_identity.project_epoch,
            current_identity.generation,
        ) and (
            record.get('status') == 'running' or cls.eligible(record)
        )


def worker_identity(worker) -> str:
    # Preserve the pre-SDK digest exactly when the shell-free command override is
    # absent so existing CLI journals remain eligible.
    env = validate_worker_environment(
        getattr(worker, "name", "<unknown>"), getattr(worker, "env", None),
    )
    legacy = [worker.name, worker.type, {k: env.get(k) for k in
              ('PI_MODEL', 'PI_BASE_URL', 'PI_PROVIDER_API', 'PI_CLI')}]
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
