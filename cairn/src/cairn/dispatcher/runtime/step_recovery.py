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
import time
import math
import uuid

from pydantic import TypeAdapter, ValidationError

from cairn.dispatcher.config import parse_pi_cli_command_json
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.fs import (
    fsync_directory_if_supported,
    restrict_private_directory,
)
from cairn.server.models import RuntimeLifecycleEventRequest


_RUNTIME_EVENT_ADAPTER = TypeAdapter(RuntimeLifecycleEventRequest)
_MAX_FACT_ID_LENGTH = 256
_SDK_FINISH_PRE_EVENT_ATTENTION_REASONS = {
    'sdk_finish_marker_execution_mismatch',
    'sdk_finish_marker_fact_missing',
    'sdk_finish_marker_instance_changed',
    'sdk_finish_marker_project_missing',
    'sdk_finish_marker_step_fact_mismatch',
    'sdk_finish_marker_step_missing',
}


class StepRecoveryStore:
    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        restrict_private_directory(root)

    def _path(self, project_id: str, step_id: str) -> Path:
        digest = hashlib.sha256(json.dumps([project_id, step_id]).encode()).hexdigest()
        return self.root / f"{digest}.json"

    def load(self, project_id: str, step_id: str) -> dict | None:
        path = self._path(project_id, step_id)
        if not path.exists():
            return None
        try:
            value = json.loads(path.read_text())
            if (not isinstance(value, dict) or value.get('project_id') != project_id
                    or value.get('step_id') != step_id or value.get('version') != 1
                    or value.get('status') not in {'claim_pending', 'running', 'summary_pending', 'commit_pending', 'runtime_event_pending', 'cleanup_event_pending', 'needs_attention', 'done'}):
                raise ValueError('invalid checkpoint')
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
                            'running', 'runtime_event_pending', 'needs_attention', 'done'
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
                    'done': (
                        runtime_seq == 1
                        and value['runtime_terminal_recorded']
                        and marker_event_valid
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
            if pre_claim_record:
                if (not isinstance(value.get('instance'), list)
                        or len(value['instance']) != 2
                        or not all(isinstance(item, str) and item for item in value['instance'])
                        or not isinstance(value.get('worker'), str) or not value['worker']
                        or not isinstance(value.get('worker_identity'), str) or not value['worker_identity']
                        or not isinstance(value.get('submission_key'), str) or not value['submission_key']
                        or not isinstance(value.get('release_key'), str) or not value['release_key']
                        or not isinstance(value.get('created_at'), (int, float))
                        or not math.isfinite(value['created_at'])):
                    raise ValueError('invalid pending claim')
            elif (not isinstance(value.get('execution_id'), str)
                    or not value['execution_id']
                    or not isinstance(value.get('project_epoch'), int)
                    or value['project_epoch'] < 0
                    or not isinstance(value.get('generation'), int)
                    or value['generation'] < 1):
                raise ValueError('invalid execution identity')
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
                event = _RUNTIME_EVENT_ADAPTER.validate_python(
                    value.get('cleanup_event'), strict=True,
                )
                if (event.type != 'cleanup_confirmed'
                        or not value['runtime_terminal_recorded']
                        or value.get('cleanup_confirmed') is True
                        or event.runtime_seq != runtime_seq + 1
                        or value.get('cleanup_post_event_status') not in {
                            'commit_pending', 'needs_attention', 'done'
                        }
                        or not isinstance(value.get('cleanup_event_key'), str)
                        or not value['cleanup_event_key']):
                    raise ValueError('invalid pending cleanup event')
            delay = value.get('retry_after', 0)
            if not isinstance(delay, (int, float)) or not math.isfinite(delay):
                raise ValueError('invalid retry timestamp')
            return value
        except (ValueError, ValidationError, OSError):
            # Fail closed; never turn a corrupt journal into permission to rerun.
            return {'status': 'needs_attention', 'reason': 'checkpoint_unreadable',
                    'project_id': project_id, 'step_id': step_id}

    def for_step(self, project, step) -> dict | None:
        record = self.load(project.project.id, step.id)
        instance = [project.project.created_at, step.created_at]
        if record and record.get("instance") is not None and record["instance"] != instance:
            # IDs may be reused after deleting a project. Preserve old evidence,
            # but never replay it into a newly created project with the same ID.
            os.replace(self._path(project.project.id, step.id),
                       self.root / ("archived-" + uuid.uuid4().hex + ".json"))
            return None
        return record

    def save(self, value: dict) -> None:
        path = self._path(value['project_id'], value['step_id'])
        fd, tmp = tempfile.mkstemp(prefix='.checkpoint-', dir=self.root)
        try:
            with os.fdopen(fd, 'w') as f:
                json.dump({**value, 'version': 1}, f, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
            fsync_directory_if_supported(self.root)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    def archive(self, project_id: str, step_id: str) -> bool:
        """Preserve a superseded checkpoint before a fresh authority claim."""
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
                'running', 'runtime_event_pending', 'needs_attention', 'done'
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
        if record.get('status') == 'claim_pending':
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
    legacy = [worker.name, worker.type, {k: worker.env.get(k) for k in
              ('PI_MODEL', 'PI_BASE_URL', 'PI_PROVIDER_API', 'PI_CLI')}]
    configured_command = worker.env.get("PI_CLI_COMMAND_JSON", "").strip()
    if worker.type == "pi" and worker.pi_execute_backend == "cli" and configured_command:
        identity = [
            "pi-cli-command-v1",
            worker.name,
            worker.type,
            {key: worker.env.get(key) for key in (
                "PI_MODEL", "PI_BASE_URL", "PI_PROVIDER_API",
            )},
            list(parse_pi_cli_command_json(configured_command)),
        ]
    elif worker.type != "pi" or worker.pi_execute_backend == "cli":
        identity = legacy
    else:
        identity = ["pi-sdk-v1", legacy, worker.env.get("PI_PROVIDER")]
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
