from __future__ import annotations

import hashlib
import logging
from pathlib import Path
import time
import uuid

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.contracts import parse_json_output, validate_execute_payload
from cairn.dispatcher.output_parser import serialization_diagnostic
from cairn.dispatcher.execute_context import (
    COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES,
    FullGraphReread,
    compose_execute_prompt,
)
from cairn.dispatcher.prompting import load_prompt, render_prompt, serialize_graph, step_evidence_path
from cairn.dispatcher.runtime.diagnostics import response_failure_reason
from cairn.dispatcher.protocol.client import CairnClient, ExecuteIdentity
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.cleanup_recovery import is_linux_cleanup_payload
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.heartbeat import HeartbeatLease, is_definitive_heartbeat_rejection
from cairn.dispatcher.runtime.project_review import PROJECT_REVIEW_REQUIRED
from cairn.dispatcher.runtime.execution_trace import (
    TraceRecorder,
    flush_trace_best_effort,
    pending_trace_spool_metadata,
    prepare_trace_spool_best_effort,
    trace_spool_is_unavailable,
    trace_spool_restored_sealed,
    TraceSpool,
)
from cairn.dispatcher.runtime.step_recovery import execute_recovery_retry_delay, worker_identity
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.sessions.pi_sdk import (
    PI_SDK_PROMPT_MAX_UTF8_BYTES,
    PiSdkBridgeError,
    run_pi_sdk_execute,
)
from cairn.dispatcher.tools import (
    ExecutionToolContext,
    ToolDispatcher,
    snapshot_task_input_resource,
)
from cairn.dispatcher.runtime.runtime_terminal import (
    CleanupAttempt,
    begin_cleanup_observation,
    cleanup_owner_digest,
    cleanup_payload,
    record_cleanup_observation,
    report_cleanup_confirmed,
    report_runtime_terminal,
    report_runtime_terminal_best_effort,
    rollback_rejected_cleanup_attempt,
    runtime_terminal_checkpoint,
    terminal_payload,
)
from cairn.dispatcher.tasks.common import (
    best_effort_release,
    cancel_reason,
    did_timeout,
    lease_failure_outcome,
    project_allows_conclude_fallback,
    project_review_blocks_work,
    run_worker_process,
    stage_worker_prompt,
    task_healthcheck_enabled,
    WorkerProcessAdmissionError,
    write_conclude_result,
    write_graph_snapshot_reference,
)
from cairn.dispatcher.workers.registry import get_driver
from cairn.server.models import Step, ProjectDetail

LOG = logging.getLogger(__name__)


MAX_TRACE_SWEEP_ATTEMPTS_PER_KIND = 2
_TRACE_KINDS = ("execute", "decide")
_SUBMIT_ADMISSION_RETRY = "submit_admission_retry"
_SUMMARY_ADMISSION_RETRY = "summary_admission_retry"
_RECOVERY_AUTHORITY_LOST = "recovery_authority_lost"


def run_diagnostic_trace_sweep(
    client,
    execute_recovery_store,
    decision_recovery_store,
    workers,
    active_execution_ids: frozenset[str],
    cursors: dict[str, str | None] | None = None,
) -> tuple[str, dict[str, str | None]]:
    """Drain bounded sealed traces without reading authority journals."""
    return _run_trace_kinds(
        client,
        {
            "execute": execute_recovery_store,
            "decide": decision_recovery_store,
        },
        workers,
        active_execution_ids,
        _TRACE_KINDS,
        {kind: (cursors or {}).get(kind) for kind in _TRACE_KINDS},
    )


def run_execute_trace_sweep(
    client,
    recovery_store,
    workers,
    active_execution_ids: frozenset[str],
    cursor: str | None = None,
) -> tuple[str, str | None]:
    """Compatibility wrapper for the Execute-only focused tests."""
    outcome, cursors = _run_trace_kinds(
        client,
        {"execute": recovery_store},
        workers,
        active_execution_ids,
        ("execute",),
        {"execute": cursor},
    )
    return outcome, cursors["execute"]


def _run_trace_kinds(
    client,
    recovery_stores,
    workers,
    active_execution_ids: frozenset[str],
    execution_kinds: tuple[str, ...],
    cursors: dict[str, str | None],
) -> tuple[str, dict[str, str | None]]:
    cli_workers = [
        worker
        for worker in workers
        if worker.type == "pi" and worker.pi_execute_backend == "cli"
    ]
    outcomes: list[str] = []
    for execution_kind in execution_kinds:
        recovery_store = recovery_stores[execution_kind]
        candidates = pending_trace_spool_metadata(
            recovery_store.root / "execution-traces",
            execution_kind=execution_kind,
            cursor=cursors.get(execution_kind),
        )
        for record in candidates[:MAX_TRACE_SWEEP_ATTEMPTS_PER_KIND]:
            cursors[execution_kind] = record["spool_cursor"]
            if record.get("read_unavailable") or record.get("quarantine_failed"):
                outcomes.append("retry")
                continue
            if record["execution_id"] in active_execution_ids:
                continue
            # Unsealed bytes remain available only for a later authority merge.
            if not record["sweep_ready"]:
                continue
            if record["project_id"] is None:
                _discard_trace_generation(recovery_store, record)
                outcomes.append("discarded")
                continue
            worker = next(
                (item for item in cli_workers if item.name == record["worker_name"]),
                None,
            )
            if worker is None:
                _discard_trace_generation(recovery_store, record)
                outcomes.append("discarded")
                continue
            outcomes.append(run_trace_recovery(
                client, recovery_store, record, worker,
            ))
    for candidate in ("success", "retry", "discarded"):
        if candidate in outcomes:
            return candidate, cursors
    return "idle", cursors


def _discard_trace_generation(recovery_store, record) -> None:
    try:
        TraceSpool(recovery_store.root / "execution-traces").delete_generation(
            execution_id=record["execution_id"],
            execution_kind=record["execution_kind"],
            generation=record["record_generation"],
        )
    except (OSError, ValueError):
        LOG.exception(
            "execution trace spool cleanup failed execution=%s",
            record["execution_id"],
        )


def _trace_upload_outcome(result) -> str:
    if result.ok:
        return "success"
    if getattr(result, "uncertain", False) or result.status_code in {0, 408, 429}:
        return "retry"
    if result.status_code >= 500:
        return "retry"
    detail = (
        result.data.get("detail")
        if isinstance(getattr(result, "data", None), dict)
        else None
    )
    if result.status_code == 409 and detail == "Execution must be terminal before trace upload":
        return "retry"
    if result.status_code in {400, 403, 404, 409, 413, 422}:
        return "discarded"
    return "retry"


def run_trace_recovery(client, recovery_store, record, worker) -> str:
    """Upload one sealed diagnostic generation without resuming authority."""
    execution_kind = record["execution_kind"]
    recorder = TraceRecorder(worker)
    spool = prepare_trace_spool_best_effort(
        recorder,
        root=recovery_store.root / "execution-traces",
        execution_id=record["execution_id"],
        execution_kind=execution_kind,
        generation=record["record_generation"],
    )
    if trace_spool_is_unavailable(spool):
        return "retry"
    if spool is None or not recorder.has_phases:
        return "discarded"
    result = client.put_execution_trace(
        record["project_id"],
        record["execution_id"],
        recorder.to_bytes(
            execution_id=record["execution_id"], execution_kind=execution_kind,
        ),
    )
    outcome = _trace_upload_outcome(result)
    if outcome == "retry":
        return outcome
    _discard_trace_generation(recovery_store, record)
    return outcome


def run_execute_trace_recovery(client, recovery_store, record, worker) -> str:
    """Compatibility wrapper for existing Execute recovery callers."""
    return run_trace_recovery(
        client,
        recovery_store,
        {**record, "execution_kind": record.get("execution_kind", "execute")},
        worker,
    )


def run_execute_task(config, client, container_manager, project, export_yaml, step,
                     worker, identity: ExecuteIdentity, release_key: str, commit_key: str,
                     cancellation, *, recovery_store=None, tool_recovery_store=None,
                     tool_recovery_path=None,
                     resolved_local_command: tuple[str, ...] | None = None,
                     expected_submit_digest: str | None = None) -> str:
    if cancellation is not None and cancellation.shutdown_requested:
        return "cancelled"
    trace_recorder = TraceRecorder(worker)
    trace_spool = (
        prepare_trace_spool_best_effort(
            trace_recorder,
            root=recovery_store.root / "execution-traces",
            execution_id=identity.execution_id,
            execution_kind="execute",
        )
        if recovery_store is not None
        else None
    )
    initial_phase_count = trace_recorder.phase_count
    restored_sealed = trace_spool_restored_sealed(
        trace_spool,
        execution_id=identity.execution_id,
        execution_kind="execute",
    )
    outcome: str | None = None
    try:
        outcome = _run_execute_task(
            config,
            client,
            container_manager,
            project,
            export_yaml,
            step,
            worker,
            identity,
            release_key,
            commit_key,
            cancellation,
            recovery_store=recovery_store,
            tool_recovery_store=tool_recovery_store,
            tool_recovery_path=tool_recovery_path,
            resolved_local_command=resolved_local_command,
            expected_submit_digest=expected_submit_digest,
            trace_recorder=trace_recorder,
        )
        return outcome
    finally:
        flush_trace_best_effort(
            client,
            project_id=project.project.id,
            execution_id=identity.execution_id,
            execution_kind="execute",
            recorder=trace_recorder,
            spool=trace_spool,
            upload=(
                outcome is not None
                and outcome not in {"submit_pending", "summary_pending"}
                and (
                    trace_recorder.phase_count > initial_phase_count
                    or restored_sealed
                )
            ),
        )


def run_execute_commit_replay(
    client: CairnClient,
    project_id: str,
    step_id: str,
    recovery_store,
    identity: ExecuteIdentity,
) -> str:
    """Replay only one validated, journaled conclude command; never launch work."""
    record = recovery_store.load(project_id, step_id)
    if type(record) is not dict or record.get("status") != "commit_pending":
        return "needs_attention"

    def checkpoint(**updates):
        record.update(updates)
        recovery_store.save(record)

    if (
        record.get("execution_id"), record.get("project_epoch"), record.get("generation")
    ) != (identity.execution_id, identity.project_epoch, identity.generation):
        checkpoint(
            status="needs_attention",
            reason="task_execution_identity_changed",
            retry_after=0,
            acquired_execution_identity={
                "execution_id": identity.execution_id,
                "project_epoch": identity.project_epoch,
                "generation": identity.generation,
            },
        )
        return "needs_attention"
    if (
        type(record.get("payload")) is not dict
        or not isinstance(record.get("worker"), str)
        or not record["worker"]
        or not isinstance(record.get("commit_key"), str)
        or not record["commit_key"]
    ):
        checkpoint(status="needs_attention", reason="commit_payload_invalid", retry_after=0)
        return "needs_attention"

    try:
        _, data = validate_execute_payload({"accepted": True, "data": record["payload"]})
    except (TypeError, ValueError):
        checkpoint(status="needs_attention", reason="commit_payload_invalid", retry_after=0)
        return "needs_attention"
    checkpoint(commit_attempts=record.get("commit_attempts", 0) + 1)
    result = write_conclude_result(
        client, project_id, step_id, record["worker"], identity=identity,
        commit_key=record["commit_key"], source="commit_replay", **data,
    )
    if result == "commit_pending":
        checkpoint(status="commit_pending", retry_after=time.time() + 5)
        return result
    post_status = "done" if result == "success" else "needs_attention"
    event_outcome = result
    terminal_reason = None
    if result == PROJECT_REVIEW_REQUIRED:
        record["reason"] = terminal_reason = PROJECT_REVIEW_REQUIRED
        event_outcome = "needs_attention"
    if not record.get("runtime_terminal_recorded"):
        report_runtime_terminal(
            client, project_id, identity, record, terminal_payload(event_outcome, terminal_reason),
            post_status, event_outcome, checkpoint,
        )
        # Sequence 1 is a hard boundary on every platform.  A later scheduler
        # tick owns Windows Job sequence 2 just as a later scan owns Linux.
        return result
    else:
        checkpoint(status=post_status, retry_after=0)
    # Sequence 1 is a hard Linux recovery boundary.  Historical Windows Job
    # proof remains on its verified backend path.
    if (
        record.get("runtime_terminal_recorded")
        and record.get("cleanup_payload") is not None
        and not is_linux_cleanup_payload(record["cleanup_payload"])
        and record.get("cleanup_confirmed") is not True
        and record.get("status") not in {"runtime_event_pending", "commit_pending"}
    ):
        report_cleanup_confirmed(
            client,
            project_id,
            identity,
            record,
            record["cleanup_payload"],
            record["status"],
            checkpoint,
        )
    return result


def _run_execute_task(config, client, container_manager, project, export_yaml, step,
                      worker, identity: ExecuteIdentity, release_key: str, commit_key: str,
                      cancellation, *, recovery_store=None, tool_recovery_store=None,
                      tool_recovery_path=None,
                      resolved_local_command: tuple[str, ...] | None,
                      expected_submit_digest: str | None = None,
                      trace_recorder: TraceRecorder) -> str:
    pid = project.project.id
    runtime_observation: dict[str, dict[str, object | None]] = {}
    if recovery_store is None:
        if expected_submit_digest is not None:
            return "needs_attention"
        runtime_terminal_key = uuid.uuid4().hex
        result = _run_execute_task_once(
            config, client, container_manager, project, export_yaml, step, worker,
            identity, release_key, commit_key, cancellation,
            tool_recovery_store=tool_recovery_store,
            tool_recovery_path=tool_recovery_path,
            resolved_local_command=resolved_local_command,
            runtime_observation=runtime_observation,
            trace_recorder=trace_recorder,
        )
        report_runtime_terminal_best_effort(
            client,
            pid,
            identity,
            runtime_terminal_key,
            runtime_observation.get("payload", terminal_payload(result, cancellation.reason)),
        )
        return result

    if expected_submit_digest is not None:
        record, digest = recovery_store.load_with_digest(pid, step.id)
        if (
            digest != expected_submit_digest or record is None
            or record.get("status") != "submit_pending"
            or record.get("instance") != [project.project.created_at, step.created_at]
        ):
            return "needs_attention"
    else:
        record = recovery_store.for_step(project, step)
    if record is not None and isinstance(record.get("cleanup_observation"), dict):
        runtime_observation["cleanup_observation"] = dict(record["cleanup_observation"])
    if record is not None and record.get("reason") == "checkpoint_unreadable":
        return "needs_attention"
    if recovery_store.sdk_finish_record(record):
        # Confirmed domain authority may recover only through the event-only task.
        return "needs_attention"

    def checkpoint(**updates):
        updated = {**record, **updates}
        recovery_store.save(updated)
        record.update(updates)

    if record is not None and record.get("status") == "commit_pending":
        journal_identity = (
            record.get("execution_id"), record.get("project_epoch"), record.get("generation")
        )
        if journal_identity != (
            identity.execution_id, identity.project_epoch, identity.generation
        ):
            checkpoint(
                status="needs_attention",
                reason="task_execution_identity_changed",
                retry_after=0,
                acquired_execution_identity={
                    "execution_id": identity.execution_id,
                    "project_epoch": identity.project_epoch,
                    "generation": identity.generation,
                },
            )
            return "needs_attention"
        return run_execute_commit_replay(client, pid, step.id, recovery_store, identity)

    if (
        record is not None
        and isinstance(record.get("cleanup_observation"), dict)
        and record["cleanup_observation"].get("version") != 2
        and getattr(container_manager, "linux_supervisor_store", None) is not None
    ):
        checkpoint(
            status="needs_attention",
            reason="legacy_cleanup_observation_unresolved",
            retry_after=0,
            cleanup_delivery_blocked=True,
        )
        return "needs_attention"

    if record is not None and not recovery_store.ready(record, identity):
        updates = {
            "status": "needs_attention",
            "reason": "task_execution_identity_changed",
            "acquired_execution_identity": {
                "execution_id": identity.execution_id,
                "project_epoch": identity.project_epoch,
                "generation": identity.generation,
            },
        }
        if not record.get("payload") and not record.get("session"):
            release = best_effort_release(client, pid, step.id, worker.name, identity, release_key)
            updates["release_outcome"] = {
                "status_code": release.status_code,
                "uncertain": release.uncertain,
            }
        checkpoint(**updates)
        return "needs_attention"
    try:
        task_worker_identity = worker_identity(worker)
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        task_worker_identity = None
    if record is not None and record.get("worker_identity") != task_worker_identity:
        mismatch_status = (
            "summary_pending"
            if record.get("status") == "summary_pending"
            else "needs_attention"
        )
        updates = {
            "status": mismatch_status,
            "reason": "worker_identity_changed",
            "retry_after": 0,
        }
        if not record.get("payload") and not record.get("session"):
            release = best_effort_release(
                client, pid, step.id, worker.name, identity, release_key,
            )
            updates["release_outcome"] = {
                "status_code": release.status_code,
                "uncertain": release.uncertain,
            }
        checkpoint(**updates)
        return mismatch_status
    if record is not None and record.get("commit_key") != commit_key:
        checkpoint(status="needs_attention", reason="commit_key_changed")
        return "needs_attention"
    submit_running_digest = None
    if record is not None and record.get("status") == "submit_pending":
        if expected_submit_digest is None or record["release_key"] != release_key:
            return "needs_attention"
        running = {**record, "status": "running", "retry_after": 0}
        if running.get("reason") == "submit_admission_heartbeat_unresolved":
            running.pop("reason")
        # Only a still-exact pre-launch record may cross this boundary. No
        # backend work or heartbeat may start unless this write succeeds.
        try:
            submit_running_digest = hashlib.sha256(recovery_store.encoded_checkpoint(running)).hexdigest()
            if cancellation.shutdown_requested:
                return "cancelled"
            if not recovery_store.save_if_digest(running, expected_submit_digest):
                return "needs_attention"
        except Exception:
            LOG.exception("Execute running checkpoint failed project=%s step=%s", pid, step.id)
            return "needs_attention"
        record = running
    if record is None:
        if task_worker_identity is None:
            best_effort_release(
                client, pid, step.id, worker.name, identity, release_key,
            )
            return "needs_attention"
        record = {
            "project_id": pid,
            "step_id": step.id,
            "status": "running",
            "instance": [project.project.created_at, step.created_at],
            "execution_id": identity.execution_id,
            "project_epoch": identity.project_epoch,
            "generation": identity.generation,
            "lease_expires_at": identity.lease_expires_at,
            "worker": worker.name,
            "worker_identity": task_worker_identity,
            "release_key": release_key,
            "commit_key": commit_key,
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": uuid.uuid4().hex,
            "cleanup_confirmed": False,
            "cleanup_event_key": uuid.uuid4().hex,
            "session": None,
            "graph_yaml": export_yaml,
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": time.time(),
        }
        recovery_store.save(record)  # Before any environment action.

    prior_summary_attempts = record.get("summary_attempts", 0)
    try:
        result = _run_execute_task_once(
            config,
            client,
            container_manager,
            project,
            record["graph_yaml"],
            step,
            worker,
            identity,
            release_key,
            commit_key,
            cancellation,
            recovery=record,
            checkpoint=checkpoint,
            tool_recovery_store=tool_recovery_store,
            tool_recovery_path=tool_recovery_path,
            resolved_local_command=resolved_local_command,
            runtime_observation=runtime_observation,
            trace_recorder=trace_recorder,
            pristine_submission=submit_running_digest is not None,
        )
    except Exception:
        LOG.exception("步骤检查点任务失败 项目=%s 步骤=%s", pid, step.id)
        if record.get("payload"):
            result = "commit_pending"
        else:
            best_effort_release(client, pid, step.id, worker.name, identity, release_key)
            result = "failed"

    # A known review denial cannot reopen a submission or schedule a summary.
    # An uncertain exact conclude receipt is still proof recovery, not a launch.
    if result not in {"success", "commit_pending"} and project_review_blocks_work(cancellation):
        result = PROJECT_REVIEW_REQUIRED

    if result == _SUBMIT_ADMISSION_RETRY and submit_running_digest is not None:
        # This outcome is possible only at the initial heartbeat, before backend
        # setup. Reopen just the pristine submission, never a replaced journal.
        attempts = record.get("submit_admission_attempts", 0) + 1
        cancelled = cancellation.is_cancelled
        retry = not cancelled and attempts < config.tasks.execute.recovery_attempts
        updated = {
            **record,
            "status": "submit_pending",
            "submit_admission_attempts": attempts,
            "reason": (
                "submit_admission_heartbeat_unresolved" if retry
                else "submit_admission_cancelled" if cancelled
                else "submit_admission_attempts_exhausted"
            ),
            "retry_after": time.time() + execute_recovery_retry_delay(attempts) if retry else 0,
        }
        if not retry:
            result = "cancelled" if cancelled else "failed"
            # Preserve the exact terminal command in the pre-release CAS.
            updated.update(runtime_terminal_checkpoint(
                record["runtime_seq"], terminal_payload(result, cancellation.reason or updated["reason"]),
                "needs_attention", result,
            ), last_outcome=result)
        try:
            if not recovery_store.save_if_digest(updated, submit_running_digest):
                return "needs_attention"
        except Exception:
            LOG.exception("Execute admission checkpoint failed project=%s step=%s", pid, step.id)
            return "needs_attention"
        if retry:
            return "submit_pending"
        record = updated
        try:
            best_effort_release(client, pid, step.id, worker.name, identity, release_key)
        except Exception:
            LOG.exception("Execute admission release failed project=%s step=%s", pid, step.id)

    if result in {_SUMMARY_ADMISSION_RETRY, _RECOVERY_AUTHORITY_LOST}:
        # The pre-launch gate may have failed after the summary attempt was saved.
        attempts = max(prior_summary_attempts + 1, record.get("summary_attempts", 0))
        if result == _RECOVERY_AUTHORITY_LOST:
            try:
                best_effort_release(client, pid, step.id, worker.name, identity, release_key)
            except Exception:
                LOG.exception("Execute admission release failed project=%s step=%s", pid, step.id)
            recovery_store.archive(pid, step.id)
            LOG.info(
                "步骤恢复权限已转移，归档本地记录 项目=%s 步骤=%s 尝试=%s",
                pid, step.id, attempts,
            )
            return "failed"
        reason = None
        if attempts >= config.tasks.execute.recovery_attempts:
            reason = "recovery_attempts_exhausted"
        if reason is None:
            # Releasing here would fence the identity that the next cycle needs.
            delay = execute_recovery_retry_delay(attempts)
            checkpoint(
                status="summary_pending", summary_attempts=attempts,
                retry_after=time.time() + delay, last_outcome="failed",
            )
            LOG.info(
                "步骤恢复状态 项目=%s 步骤=%s 状态=summary_pending 尝试=%s 重试=%ss 不重新执行原动作",
                pid, step.id, attempts, delay,
            )
            return "summary_pending"
        # Freeze the terminal event before release so a crash cannot lose it.
        # Only the event journal is new; summary admission proves no cleanup.
        terminal_updates = (
            {"status": "needs_attention", "retry_after": 0} if record["runtime_terminal_recorded"]
            else runtime_terminal_checkpoint(
                record["runtime_seq"], terminal_payload("failed", reason), "needs_attention", "failed",
            )
        )
        checkpoint(**terminal_updates, reason=reason, summary_attempts=attempts, last_outcome="failed")
        try:
            release = best_effort_release(client, pid, step.id, worker.name, identity, release_key)
            release_outcome = {"status_code": release.status_code, "uncertain": release.uncertain}
        except Exception:
            LOG.exception("步骤恢复释放失败 项目=%s 步骤=%s", pid, step.id)
            release_outcome = {"status_code": 0, "uncertain": True}
        checkpoint(release_outcome=release_outcome)
        LOG.error(
            "步骤恢复需要人工检查 项目=%s 步骤=%s 原因=%s 尝试=%s",
            pid, step.id, reason, attempts,
        )
        return "needs_attention"

    cleanup_observation = runtime_observation.get("cleanup_observation")
    if cleanup_observation is not None:
        confirmed_cleanup = cleanup_payload(cleanup_observation)
        updates = {
            "cleanup_observation": cleanup_observation,
            "cleanup_payload": confirmed_cleanup,
        }
        if confirmed_cleanup is not None:
            updates.update(
                cleanup_event_key=record.get("cleanup_event_key") or uuid.uuid4().hex,
                cleanup_confirmed=bool(record.get("cleanup_confirmed")),
            )
        checkpoint(**updates)

    if result == "success":
        pending = "done"
        attempts = 0
    elif result in {"cancelled", PROJECT_REVIEW_REQUIRED}:
        pending = "needs_attention"
        attempts = 0
        if result == PROJECT_REVIEW_REQUIRED:
            record["reason"] = PROJECT_REVIEW_REQUIRED
    elif record.get("payload"):
        pending = "commit_pending"
        attempts = record.get("commit_attempts", 0)
    elif record.get("session") and worker.type == "pi":
        pending = "summary_pending"
        attempts = record.get("summary_attempts", 0) + 1
    else:
        pending, attempts = "needs_attention", 0

    summary_attempts_exhausted = (
        result not in {"rejected", "needs_attention"}
        and pending == "summary_pending"
        and attempts >= config.tasks.execute.recovery_attempts
    )
    if result in {"rejected", "needs_attention"} or (
        result != "commit_pending" and attempts >= config.tasks.execute.recovery_attempts
    ):
        pending = "needs_attention"
    if summary_attempts_exhausted:
        record["summary_attempts"] = attempts
        record["reason"] = "recovery_attempts_exhausted"
    delay = execute_recovery_retry_delay(attempts)

    if pending == "summary_pending":
        checkpoint(
            status=pending,
            summary_attempts=attempts,
            retry_after=time.time() + delay,
            last_outcome=result,
        )
        LOG.info(
            "步骤恢复状态 项目=%s 步骤=%s 状态=%s 尝试=%s 重试=%ss 不重新执行原动作",
            pid, step.id, pending, attempts, delay,
        )
        return pending

    if not record["runtime_terminal_recorded"]:
        record["last_outcome"] = result
        event_outcome = "cancelled" if result == PROJECT_REVIEW_REQUIRED else result
        if result == PROJECT_REVIEW_REQUIRED:
            reason = PROJECT_REVIEW_REQUIRED
        elif summary_attempts_exhausted:
            reason = "recovery_attempts_exhausted"
        else:
            reason = record.get("interruption_reason") or cancellation.reason
        try:
            report_runtime_terminal(
                client,
                pid,
                identity,
                record,
                runtime_observation.get("payload", terminal_payload(event_outcome, reason)),
                pending,
                event_outcome,
                checkpoint,
            )
        except Exception:
            LOG.exception("runtime_terminal send failed project=%s step=%s", pid, step.id)
            if record.get("status") != "runtime_event_pending":
                raise
            checkpoint(
                status="runtime_event_pending",
                retry_after=time.time() + 5,
            )
    else:
        checkpoint(
            status=pending,
            retry_after=0 if pending in {"done", "needs_attention"} else time.time() + delay,
            last_outcome=result,
        )

    if (
        record.get("runtime_terminal_recorded")
        and record.get("cleanup_payload") is not None
        and not is_linux_cleanup_payload(record.get("cleanup_payload"))
        and record.get("cleanup_confirmed") is not True
        and record.get("status") not in {"runtime_event_pending", "commit_pending"}
    ):
        cleanup_post_status = record["status"]
        try:
            report_cleanup_confirmed(
                client,
                pid,
                identity,
                record,
                record["cleanup_payload"],
                cleanup_post_status,
                checkpoint,
                linux_store=getattr(container_manager, "linux_supervisor_store", None),
            )
        except Exception:
            LOG.exception("cleanup_confirmed send failed project=%s step=%s", pid, step.id)
            if record.get("status") != "cleanup_event_pending":
                raise
            checkpoint(status="cleanup_event_pending", retry_after=time.time() + 5)

    LOG.log(
        logging.ERROR if pending == "needs_attention" else logging.INFO,
        "步骤恢复状态 项目=%s 步骤=%s 状态=%s 尝试=%s 重试=%ss 不重新执行原动作",
        pid, step.id, pending, attempts, delay,
    )
    return result


def _pi_sdk_runtime_payload(
    result, cancellation_reason: str | None,
) -> dict[str, object | None]:
    if cancellation_reason is not None and not result.process.cancelled:
        return {
            "outcome": "cancelled",
            "exit_code": result.process.returncode if result.process.reaped else None,
            "reason": cancellation_reason,
        }
    return result.runtime_terminal_payload


def _run_pi_sdk_task(
    config: DispatchConfig,
    client: CairnClient,
    container_manager: ContainerManager,
    project: ProjectDetail,
    export_yaml: str,
    step: Step,
    worker: WorkerConfig,
    identity: ExecuteIdentity,
    release_key: str,
    cancellation: TaskCancellation,
    *,
    recovery: dict | None,
    checkpoint,
    tool_recovery_store,
    tool_recovery_path,
    runtime_observation: dict[str, dict[str, object | None]],
    pristine_submission: bool = False,
) -> str:
    lease = HeartbeatLease.for_step(
        client,
        project.project.id,
        step.id,
        worker.name,
        identity,
        config.runtime.interval,
        project_review_required=lambda: project_review_blocks_work(cancellation),
    )
    if cancellation.is_cancelled or not lease.admit() or cancellation.is_cancelled:
        if project_review_blocks_work(cancellation, lease):
            return PROJECT_REVIEW_REQUIRED
        if not cancellation.is_cancelled and _execute_heartbeat_authority_lost(lease):
            return _RECOVERY_AUTHORITY_LOST
        if pristine_submission and not cancellation.is_cancelled:
            return _SUBMIT_ADMISSION_RETRY
        best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
        return "cancelled" if cancellation.is_cancelled else lease_failure_outcome(lease)
    lease.start()
    lease_stopped = False
    domain_finished = False
    process_launch_recorded = False
    cleanup_attempt = None
    linux_supervisor_store = getattr(
        container_manager, "linux_supervisor_store", None,
    )
    try:
        if linux_supervisor_store is not None and checkpoint is None:
            raise WorkerProcessAdmissionError(
                "managed Linux SDK launch requires a durable recovery checkpoint"
            )
        if cancellation.is_cancelled or lease.failure is not None:
            raise PiSdkBridgeError("sdk_authority_stopped")
        timeout = config.tasks.execute.timeout
        deadline = time.monotonic() + timeout
        if tool_recovery_store is None and tool_recovery_path is not None:
            from cairn.dispatcher.tools import ToolRecoveryStore

            tool_recovery_store = ToolRecoveryStore(
                tool_recovery_path,
                timeout_seconds=max(0.0, deadline - time.monotonic()),
                deadline_monotonic=deadline,
            )
        if tool_recovery_store is None:
            raise PiSdkBridgeError("tool_recovery_unavailable")
        cwd = Path(container_manager.ensure_running(project.project.id))
        if cancellation.is_cancelled or lease.failure is not None or project.project.status != "active":
            best_effort_release(
                client, project.project.id, step.id, worker.name, identity, release_key,
            )
            return "cancelled"
        observation_resources = snapshot_task_input_resource(cwd)
        prompt_template = render_prompt(
            load_prompt(config.runtime.prompt_group, "execute_sdk.md"),
            {
                "observation_workflow": (
                    "1. Call `capture_local_observation` with resource ID `task-input`.\n"
                    "2. Interpret the returned content, then call `publish_artifact_observation` "
                    "with the returned Artifact ID and your concise description.\n"
                    "3. Wait for its successful Fact result.\n"
                    "4. Call `finish_step` with that exact Fact ID."
                    if observation_resources
                    else
                    "1. Call `publish_observation` with concise objective evidence bytes and a "
                    "description of the incremental result or confirmed blocker.\n"
                    "2. Wait for its successful Fact result.\n"
                    "3. Call `finish_step` with that exact Fact ID."
                ),
            },
        )
        task_prompt = render_prompt(
            prompt_template,
            {
                "graph_yaml": export_yaml.strip(),
                "step_id": step.id,
                "step_description": step.description,
            },
        )
        prompt = compose_execute_prompt(
            project=project,
            current_step=step,
            task_prompt=task_prompt,
            full_graph=FullGraphReread(
                kind="inline",
                reference="the inline full-graph snapshot section in this prompt",
                graph_yaml=export_yaml.strip(),
                managed_artifact_tool_available=True,
            ),
            max_prompt_utf8_bytes=PI_SDK_PROMPT_MAX_UTF8_BYTES,
        )
        dispatcher = ToolDispatcher(
            client,
            ExecutionToolContext(
                project_id=project.project.id,
                step_id=step.id,
                identity=identity,
                deadline_monotonic=deadline,
                max_calls=8,
                max_artifact_bytes=1024 * 1024,
                max_result_bytes=1024 * 1024,
                cancellation=lambda: (
                    cancellation.is_cancelled or lease.failure is not None or domain_finished
                ),
                observation_resources=observation_resources,
            ),
            tool_recovery_store,
        )

        def finished(fact_id: str) -> None:
            nonlocal lease_stopped, domain_finished
            domain_finished = True
            lease.stop()
            lease_stopped = True
            if checkpoint is not None:
                # Next lifecycle unit: recover a missing runtime event from this marker after a crash.
                checkpoint(sdk_domain_finished=True, sdk_outcome_fact_id=fact_id)

        def process_launching():
            nonlocal process_launch_recorded, cleanup_attempt
            cleanup_attempt = begin_cleanup_observation(
                runtime_observation,
                checkpoint,
                owner_digest=cleanup_owner_digest(
                    "execute", project.project.id, project.project.created_at,
                    step.id, step.created_at, identity.execution_id,
                    identity.project_epoch, identity.generation, "pi_sdk",
                ),
                allow_legacy_aggregate=(
                    getattr(container_manager, "linux_supervisor_store", None) is None
                ),
            )
            process_launch_recorded = True
            return cleanup_attempt if isinstance(cleanup_attempt, CleanupAttempt) else None

        result = run_pi_sdk_execute(
            worker=worker,
            prompt=prompt,
            cwd=cwd,
            dispatcher=dispatcher,
            cancellation=cancellation,
            deadline_monotonic=deadline,
            on_domain_finish=finished,
            on_process_launch=process_launching,
            pre_start_admission=lease.admit,
            lease=lease,
            linux_supervisor_store=linux_supervisor_store,
            shutdown_grace_seconds=config.runtime.shutdown_grace_seconds,
        )
        runtime_observation["payload"] = _pi_sdk_runtime_payload(result, cancellation.reason)
        if not process_launch_recorded:
            # Compatibility adapters may return a concrete process result
            # without invoking the pre-spawn hook; the result proves a launch.
            process_launching()
        record_cleanup_observation(
            runtime_observation,
            result.process,
            attempt=cleanup_attempt,
            attempt_recorded=True,
            checkpoint=checkpoint,
        )
        if result.domain_finished:
            return "success"
        best_effort_release(
            client, project.project.id, step.id, worker.name, identity, release_key,
        )
        return "cancelled" if cancellation.is_cancelled else "failed"
    except PiSdkBridgeError as exc:
        runtime_observation["payload"] = exc.runtime_terminal_payload
        if exc.code == "sidecar_spawn_failed" and process_launch_recorded:
            rollback_rejected_cleanup_attempt(
                runtime_observation,
                cleanup_attempt,
                checkpoint,
            )
            process_launch_recorded = False
        if exc.result is not None:
            if not process_launch_recorded:
                process_launching()
            record_cleanup_observation(
                runtime_observation,
                exc.result.process,
                attempt=cleanup_attempt,
                attempt_recorded=True,
                checkpoint=checkpoint,
            )
        if cancellation.is_cancelled and exc.result is None:
            runtime_observation["payload"] = {
                "outcome": "cancelled",
                "exit_code": None,
                "reason": cancellation.reason,
            }
        LOG.warning(
            "Pi SDK Execute failed project=%s step=%s code=%s",
            project.project.id,
            step.id,
            exc.code,
        )
        if domain_finished:
            return "success"
        if not cancellation.is_cancelled and _execute_heartbeat_authority_lost(lease):
            return _RECOVERY_AUTHORITY_LOST
        best_effort_release(
            client, project.project.id, step.id, worker.name, identity, release_key,
        )
        if cancellation.is_cancelled:
            return "cancelled"
        if lease.failure is not None:
            return lease_failure_outcome(lease)
        return "failed"
    except Exception:
        runtime_observation["payload"] = {
            "outcome": "failed", "exit_code": None, "reason": "sdk_bridge_failure",
        }
        LOG.exception(
            "Pi SDK Execute bridge failure project=%s step=%s",
            project.project.id,
            step.id,
        )
        if domain_finished:
            return "success"
        best_effort_release(
            client, project.project.id, step.id, worker.name, identity, release_key,
        )
        return "cancelled" if cancellation.is_cancelled else "failed"
    finally:
        if not lease_stopped:
            lease.stop()


def _execute_heartbeat_authority_lost(lease: HeartbeatLease) -> bool:
    failure = lease.failure
    return failure is not None and is_definitive_heartbeat_rejection(failure)


def _has_saved_summary(recovery: dict | None) -> bool:
    return bool(recovery and recovery.get("status") == "summary_pending" and recovery.get("session"))


def _run_execute_task_once(
    config: DispatchConfig,
    client: CairnClient,
    container_manager: ContainerManager,
    project: ProjectDetail,
    export_yaml: str,
    step: Step,
    worker: WorkerConfig,
    identity: ExecuteIdentity,
    release_key: str,
    commit_key: str,
    cancellation: TaskCancellation,
    *, recovery=None, checkpoint=None, tool_recovery_store=None,
    tool_recovery_path=None,
    resolved_local_command: tuple[str, ...] | None,
    runtime_observation=None,
    trace_recorder: TraceRecorder,
    pristine_submission: bool = False,
) -> str:
    if recovery and recovery.get("payload"):
        checkpoint(commit_attempts=recovery.get("commit_attempts", 0) + 1)
        _, data = validate_execute_payload({"accepted": True, "data": recovery["payload"]})
        return write_conclude_result(
            client, project.project.id, step.id, worker.name, identity=identity,
            commit_key=commit_key, source="commit_replay", **data,
        )

    if project_review_blocks_work(cancellation):
        return PROJECT_REVIEW_REQUIRED
    if cancellation.is_cancelled:
        best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
        return "cancelled"
    if worker.type == "pi" and worker.pi_execute_backend == "sdk":
        return _run_pi_sdk_task(
            config, client, container_manager, project, export_yaml, step, worker,
            identity, release_key, cancellation,
            recovery=recovery, checkpoint=checkpoint,
            tool_recovery_store=tool_recovery_store,
            tool_recovery_path=tool_recovery_path,
            runtime_observation=runtime_observation if runtime_observation is not None else {},
            pristine_submission=pristine_submission,
        )

    lease = HeartbeatLease.for_step(
        client,
        project.project.id,
        step.id,
        worker.name,
        identity,
        config.runtime.interval,
        project_review_required=lambda: project_review_blocks_work(cancellation),
    )
    # A replayed receipt proves identity, not authority to start a worker.
    if cancellation.is_cancelled or not lease.admit() or cancellation.is_cancelled:
        if project_review_blocks_work(cancellation, lease):
            return PROJECT_REVIEW_REQUIRED
        if not cancellation.is_cancelled:
            if _execute_heartbeat_authority_lost(lease):
                return _RECOVERY_AUTHORITY_LOST
            if _has_saved_summary(recovery):
                return _SUMMARY_ADMISSION_RETRY
            if pristine_submission:
                return _SUBMIT_ADMISSION_RETRY
        best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
        return "cancelled" if cancellation.is_cancelled else lease_failure_outcome(lease)

    driver = get_driver(worker.type, config.runtime.execution)
    if (
        config.runtime.execution == "local"
        and worker.type == "pi"
        and worker.pi_execute_backend == "cli"
    ):
        if resolved_local_command is None:
            best_effort_release(
                client, project.project.id, step.id, worker.name, identity, release_key,
            )
            return "unhealthy"
        driver = driver.with_frozen_local_command(resolved_local_command)
    task_started = time.perf_counter()
    healthcheck_timeout = config.runtime.healthcheck_timeout
    lease.start()
    try:
        container_name = container_manager.ensure_running(project.project.id)
        if cancellation.is_cancelled or project.project.status != "active":
            best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
            return "cancelled"
        if recovery and recovery.get("session"):
            return _try_conclude_fallback(config, client, container_manager, container_name,
                worker, identity, release_key, commit_key, driver, project.project.id, step,
                export_yaml, project, recovery["session"],
                lease, cancellation, config.tasks.execute.conclude_timeout,
                task_started=task_started, checkpoint=checkpoint, recovery=recovery,
                runtime_observation=runtime_observation, trace_recorder=trace_recorder)

        if task_healthcheck_enabled(config):
            LOG.info(
                "检查工人健康 项目=%s 步骤=%s 工人=%s",
                project.project.id, step.id, worker.name,
            )
            health = driver.check_health(worker, timeout=healthcheck_timeout)
            if cancellation.is_cancelled:
                best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
                return "cancelled"
            if lease.failure is not None:
                if _execute_heartbeat_authority_lost(lease):
                    return _RECOVERY_AUTHORITY_LOST
                best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
                return lease_failure_outcome(lease)
            if not health.ok:
                best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
                return "unhealthy"

        execute_timeout = config.tasks.execute.timeout if config.tasks.execute else 300
        conclude_timeout = config.tasks.execute.conclude_timeout if config.tasks.execute else 90
        reserve = min(config.tasks.execute.conclude_reserve_seconds, execute_timeout // 2)
        phase_timeout = execute_timeout - reserve if worker.type == "pi" else execute_timeout

        with write_graph_snapshot_reference(
            container_manager,
            container_name,
            export_yaml.strip(),
            phase="execute",
        ) as graph_reference:
            task_prompt = render_prompt(
                load_prompt(config.runtime.prompt_group, "execute.md"),
                {
                    "step_evidence_path": step_evidence_path(step.id) or "Not assigned",
                    "graph_yaml": graph_reference,
                    "step_id": step.id,
                    "step_description": step.description,
                },
            )

            if worker.type != "mock":
                task_prompt += (f"\nExecution time budget: {phase_timeout} seconds before mandatory summary. "
                                "Return the required JSON as soon as this bounded Step has a confirmed result. "
                                "Use finite tool timeouts within the remaining budget. Do not start another "
                                "investigation after this Step is answered; leave follow-up work to Decide.\n")
                if config.runtime.execution == "local":
                    task_prompt += (
                        'Local runtime: CAIRN_PYTHON contains the exact Python executable path. '
                        'Invoke that path using the current host shell syntax; do not assume a '
                        'python alias or a POSIX shell. Check optional executables before using '
                        'them; do not assume convert/magick is installed. Pillow is the declared '
                        'Python image-processing dependency.\n'
                    )
                    environment = LocalBackend.environment_summary()
                    modules = {**environment["modules"], **environment["optional_modules"]}
                    task_prompt += "Detected Python module availability: " + ", ".join(
                        f"{name}={'available' if present else 'absent'}"
                        for name, present in modules.items()
                    ) + ".\n"
                prompt = compose_execute_prompt(
                    project=project,
                    current_step=step,
                    task_prompt=task_prompt,
                    full_graph=FullGraphReread(
                        kind="staged",
                        reference=graph_reference,
                        graph_yaml=export_yaml.strip(),
                    ),
                    max_prompt_utf8_bytes=COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES,
                )
            else:
                prompt = task_prompt
            session = driver.prepare_session()
            with stage_worker_prompt(container_manager, worker, prompt) as process_prompt:
                execute = driver.build_execute(worker, process_prompt, session)
                session = execute.session
                execute_started = time.perf_counter()
                first = _run_observed_process(
                    container_manager, container_name, worker, execute.argv,
                    phase="execute", timeout=phase_timeout, lease=lease,
                    owner_digest=cleanup_owner_digest(
                        "execute", project.project.id, project.project.created_at,
                        step.id, step.created_at, identity.execution_id,
                        identity.project_epoch, identity.generation, "execute",
                    ),
                    cancellation=cancellation,
                    runtime_observation=runtime_observation,
                    checkpoint=checkpoint,
                    driver=driver, trace_recorder=trace_recorder,
                )
        execute_ms = int((time.perf_counter() - execute_started) * 1000)
        if project_review_blocks_work(cancellation, lease):
            return PROJECT_REVIEW_REQUIRED
        session = driver.extract_session(session, first.stdout_for_session(), first.stderr)
        if checkpoint:
            if first.docker_stop_pending:
                # Keep session provenance without making a summary recoverable.
                checkpoint(session=session, status="needs_attention", interruption_reason="docker_stop_pending")
            else:
                checkpoint(session=session, status="summary_pending" if session else "needs_attention")
        cancelled = cancel_reason(first, cancellation)
        if cancelled is not None:
            if checkpoint:
                checkpoint(interruption_reason=cancellation.reason or "cancelled")
            best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
            return "cancelled"
        if first.docker_stop_pending:
            LOG.warning("Conclude blocked by pending Docker stop project=%s step=%s", project.project.id, step.id)
            best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
            return "needs_attention"
        if lease.failure is not None:
            if _execute_heartbeat_authority_lost(lease):
                return _RECOVERY_AUTHORITY_LOST
            best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
            return lease_failure_outcome(lease)
        if not did_timeout(first) and first.returncode == 0:
            parse_error_type = None
            try:
                model_output = driver.extract_response_text(first.stdout_for_response(), first.stderr)
                payload = parse_json_output(model_output)
                kind, data = validate_execute_payload(payload)
            except Exception as exc:
                parse_error_type = type(exc).__name__
            if parse_error_type is not None:
                reason = first.stdout_response_error or (
                    response_failure_reason(first.retained_response_stdout)
                    if worker.type == "pi" else "invalid_response"
                )
                LOG.warning(
                    "执行解析失败 项目=%s 步骤=%s 错误类型=%s",
                    project.project.id, step.id, parse_error_type,
                )
                return _try_conclude_fallback(
                    config, client, container_manager, container_name, worker, identity,
                    release_key, commit_key, driver, project.project.id, step, export_yaml,
                    project, session, lease, cancellation,
                    conclude_timeout, task_started=task_started, checkpoint=checkpoint, recovery=recovery,
                    interruption_reason=reason,
                    runtime_observation=runtime_observation,
                    trace_recorder=trace_recorder,
                )
            if kind == "rejected":
                best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
                return "rejected"
            if project_review_blocks_work(cancellation, lease):
                return PROJECT_REVIEW_REQUIRED
            if checkpoint:
                checkpoint(payload=data, status="commit_pending", commit_attempts=1)
            return write_conclude_result(
                client, project.project.id, step.id, worker.name, identity=identity,
                commit_key=commit_key, source="execute",
                phase_ms=execute_ms,
                total_ms=int((time.perf_counter() - task_started) * 1000),
                **data,
            )
        if did_timeout(first):
            if phase_timeout < execute_timeout:
                LOG.info("执行预算到达，转入只读收尾 项目=%s 步骤=%s 探索=%ss 原上限=%ss",
                         project.project.id, step.id, phase_timeout, execute_timeout)
            else:
                LOG.warning("执行超时 项目=%s 步骤=%s", project.project.id, step.id)
            return _try_conclude_fallback(
                config, client, container_manager, container_name, worker, identity,
                release_key, commit_key, driver, project.project.id, step, export_yaml,
                project, session, lease, cancellation,
                conclude_timeout, task_started=task_started, checkpoint=checkpoint, recovery=recovery,
                interruption_reason="execution_timeout",
                runtime_observation=runtime_observation,
                trace_recorder=trace_recorder,
            )
        LOG.warning("执行命令失败 项目=%s 步骤=%s 返回码=%s", project.project.id, step.id, first.returncode)
        if checkpoint:
            checkpoint(interruption_reason="process_exit")
        best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
        return "failed"
    except WorkerProcessAdmissionError:
        if project_review_blocks_work(cancellation, lease):
            return PROJECT_REVIEW_REQUIRED
        if lease.failure is not None and not cancellation.is_cancelled:
            if _execute_heartbeat_authority_lost(lease):
                return _RECOVERY_AUTHORITY_LOST
            if _has_saved_summary(recovery):
                return _SUMMARY_ADMISSION_RETRY
        best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
        return "cancelled" if cancellation.is_cancelled else lease_failure_outcome(lease)
    except Exception:
        LOG.exception("执行任务崩溃 项目=%s 步骤=%s", project.project.id, step.id)
        if recovery and recovery.get("payload"):
            return "commit_pending"
        best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
        return "failed"
    finally:
        lease.stop()


def _matching_conclude_advisory_project(
    latest_project: ProjectDetail,
    advisory_project: ProjectDetail,
    step: Step,
    expected_worker: str,
) -> ProjectDetail:
    """Use the already-held evidence projection only when it matches conclude authority."""
    expected = latest_project.project
    actual = advisory_project.project
    if (
        actual.id != expected.id
        or actual.created_at != expected.created_at
        or actual.project_epoch != expected.project_epoch
        or actual.status != expected.status
    ):
        return latest_project
    latest_matches = [item for item in latest_project.steps if item.id == step.id]
    advisory_matches = [item for item in advisory_project.steps if item.id == step.id]
    if len(latest_matches) != 1 or len(advisory_matches) != 1:
        return latest_project

    def relevant_state(item: Step):
        return (
            item.id,
            item.created_at,
            item.goal_id,
            tuple(item.from_),
            item.to,
            item.concluded_at,
            item.abandoned,
        )

    latest_step = latest_matches[0]
    advisory_step = advisory_matches[0]
    if not (
        relevant_state(latest_step)
        == relevant_state(advisory_step)
        == relevant_state(step)
    ):
        return latest_project
    if advisory_step.worker != step.worker:
        return latest_project
    if latest_step.worker != advisory_step.worker and not (
        advisory_step.worker is None and latest_step.worker == expected_worker
    ):
        return latest_project
    return advisory_project


def _try_conclude_fallback(
    config, client, container_manager, container_name, worker,
    identity: ExecuteIdentity, release_key: str, commit_key: str, driver,
    project_id, step, export_yaml, advisory_project, session, lease, cancellation, conclude_timeout,
    *, task_started=None, checkpoint=None, recovery=None, interruption_reason=None,
    runtime_observation=None, trace_recorder=None,
) -> str:
    if project_review_blocks_work(cancellation, lease):
        return PROJECT_REVIEW_REQUIRED
    reason = interruption_reason or (recovery or {}).get("interruption_reason", "unknown_interruption")
    if checkpoint:
        checkpoint(interruption_reason=reason)
    conclude_started = time.perf_counter()
    task_started = conclude_started if task_started is None else task_started
    if not driver.supports_conclude() or not session:
        LOG.warning("收尾不可用 项目=%s 步骤=%s 原因=%s", project_id, step.id,
                    "no_session" if not session else "unsupported_driver")
        best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
        return "failed"
    if lease.failure is not None or cancellation.is_cancelled:
        if not cancellation.is_cancelled:
            if _execute_heartbeat_authority_lost(lease):
                return _RECOVERY_AUTHORITY_LOST
            if _has_saved_summary(recovery):
                return _SUMMARY_ADMISSION_RETRY
        best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
        return "cancelled" if cancellation.is_cancelled else lease_failure_outcome(lease)

    if not project_allows_conclude_fallback(
        client,
        project_id,
        worker_name=worker.name,
        step_id=step.id,
        expected_project_epoch=identity.project_epoch,
    ):
        best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
        return "cancelled"

    if project_review_blocks_work(cancellation, lease):
        return PROJECT_REVIEW_REQUIRED
    container_name = container_manager.ensure_running(project_id)
    # Summary is read-only, so it can safely use the newest guidance/evidence
    # without replaying any action from the persisted original graph.
    latest_project = client.get_project_without_evidence(project_id)
    if (
        latest_project.project.status != "active"
        or latest_project.project.project_epoch != identity.project_epoch
    ):
        best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
        return "cancelled"
    export_yaml = serialize_graph(latest_project)
    context_project = (
        _matching_conclude_advisory_project(
            latest_project, advisory_project, step, worker.name,
        )
        if worker.type != "mock"
        else latest_project
    )
    with write_graph_snapshot_reference(
        container_manager,
        container_name,
        export_yaml.strip(),
        phase="execute_conclude",
    ) as graph_reference:
        task_prompt = render_prompt(
            load_prompt(config.runtime.prompt_group, "execute_conclude.md"),
            {
                "step_evidence_path": step_evidence_path(step.id) or "Not assigned",
                "graph_yaml": graph_reference,
                "step_id": step.id,
                "step_description": step.description,
            },
        )
        if worker.type != "mock":
            task_prompt += (f"\nDispatcher interruption reason: {reason}. "
                            "Only execution_timeout means the execution deadline was reached. output_limit "
                            "means the provider response exhausted its output allowance; invalid_response "
                            "means the final answer failed parsing or schema validation. operator_update "
                            "means newer operator guidance interrupted the old task. Do not relabel these "
                            "as timeouts or invent a network failure. If no new result was verified, state "
                            "that explicitly and distinguish the execution limitation from domain facts.\n")
            prompt = compose_execute_prompt(
                project=context_project,
                operator_project=latest_project,
                current_step=step,
                task_prompt=task_prompt,
                full_graph=FullGraphReread(
                    kind="staged",
                    reference=graph_reference,
                    graph_yaml=export_yaml.strip(),
                ),
                max_prompt_utf8_bytes=COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES,
            )
        else:
            prompt = task_prompt
        if checkpoint:
            checkpoint(status="summary_pending", session=session,
                       summary_attempts=recovery.get("summary_attempts", 0) + 1)
        LOG.info("starting conclude fallback project=%s step=%s reason=%s", project_id, step.id, reason)
        with stage_worker_prompt(container_manager, worker, prompt) as process_prompt:
            conclude_argv = driver.build_conclude(worker, process_prompt, session)
            repair_budget_started = time.perf_counter()
            result = _run_observed_process(
                container_manager, container_name, worker, conclude_argv,
                phase="execute_conclude", timeout=conclude_timeout, lease=lease,
                owner_digest=cleanup_owner_digest(
                    "execute", project_id, advisory_project.project.created_at,
                    step.id, step.created_at, identity.execution_id,
                    identity.project_epoch, identity.generation, "execute_conclude",
                ),
                cancellation=cancellation,
                runtime_observation=runtime_observation,
                checkpoint=checkpoint,
                driver=driver, trace_recorder=trace_recorder,
            )
    format_retries = config.tasks.execute.format_retries if worker.type == "pi" else 0
    for attempt in range(format_retries + 1):
        if project_review_blocks_work(cancellation, lease):
            return PROJECT_REVIEW_REQUIRED
        cancelled = cancel_reason(result, cancellation)
        if result.docker_stop_pending:
            # Fence the saved session before release: the previous Conclude may still be running.
            if checkpoint:
                checkpoint(
                    status="needs_attention", interruption_reason=cancelled or "docker_stop_pending", retry_after=0,
                )
            try:
                best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
            except Exception:
                LOG.exception("Conclude release failed with Docker stop pending project=%s step=%s", project_id, step.id)
            return "cancelled" if cancelled is not None else "needs_attention"
        if cancelled is not None:
            if checkpoint and cancellation.reason:
                checkpoint(interruption_reason=cancellation.reason)
            best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
            return "cancelled"
        if lease.failure is not None:
            if _execute_heartbeat_authority_lost(lease):
                return _RECOVERY_AUTHORITY_LOST
            best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
            return lease_failure_outcome(lease)
        if did_timeout(result) or result.returncode != 0:
            LOG.warning("收尾失败 项目=%s 步骤=%s 原因=%s 返回码=%s 耗时=%sms",
                        project_id, step.id, "timeout" if did_timeout(result) else "process_exit",
                        result.returncode, int((time.perf_counter() - conclude_started) * 1000))
            best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
            return "failed"
        response_read_error_type = None
        try:
            model_output = driver.extract_response_text(result.stdout_for_response(), result.stderr)
        except Exception as exc:
            response_read_error_type = type(exc).__name__
        if response_read_error_type is not None:
            LOG.warning(
                "收尾响应读取失败 项目=%s 步骤=%s 错误类型=%s",
                project_id, step.id, response_read_error_type,
            )
            best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
            return "failed"
        parse_error_type = None
        try:
            payload = parse_json_output(model_output)
            kind, data = validate_execute_payload(payload)
        except (TypeError, ValueError) as exc:
            parse_error_type = type(exc).__name__
        if parse_error_type is None:
            break
        remaining = int(conclude_timeout - (time.perf_counter() - repair_budget_started))
        LOG.warning(
            "收尾解析失败 项目=%s 步骤=%s 错误类型=%s 修复次数=%s 剩余=%ss",
            project_id, step.id, parse_error_type, attempt, remaining,
        )
        if attempt >= format_retries or remaining < 1:
            best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
            return "failed"
        repair = (
            "Your summary failed JSON/schema validation. Return one COMPLETE raw JSON "
            "object: accepted=true, data containing description and any test_result, test, or finding. "
            "Preserve confirmed evidence, test metadata, and all fields of any existing Finding; do not "
            "invent results or run new commands. Only repair serialization, close all "
            "brackets and escape string quotes. No prose or Markdown fences. "
            + serialization_diagnostic(model_output)
        )
        with stage_worker_prompt(container_manager, worker, repair) as process_prompt:
            result = _run_observed_process(
                container_manager, container_name, worker,
                driver.build_conclude(worker, process_prompt, session),
                phase="execute_conclude_format", timeout=remaining,
                owner_digest=cleanup_owner_digest(
                    "execute", project_id, advisory_project.project.created_at,
                    step.id, step.created_at, identity.execution_id,
                    identity.project_epoch, identity.generation,
                    "execute_conclude_format", attempt,
                ),
                lease=lease, cancellation=cancellation,
                runtime_observation=runtime_observation,
                checkpoint=checkpoint,
                driver=driver, trace_recorder=trace_recorder,
            )
    if kind == "rejected":
        best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
        return "rejected"
    if project_review_blocks_work(cancellation, lease):
        return PROJECT_REVIEW_REQUIRED
    if checkpoint:
        checkpoint(payload=data, status="commit_pending", commit_attempts=1)
    return write_conclude_result(
        client, project_id, step.id, worker.name, identity=identity,
        commit_key=commit_key, source="execute_conclude",
        phase_ms=int((time.perf_counter() - conclude_started) * 1000),
        total_ms=int((time.perf_counter() - task_started) * 1000),
        **data,
    )


def _run_observed_process(
    container_manager,
    container_name,
    worker,
    argv,
    *,
    phase,
    timeout,
    lease,
    cancellation,
    runtime_observation,
    checkpoint,
    driver=None,
    trace_recorder=None,
    owner_digest=None,
):
    cleanup_attempt = None
    linux_store = getattr(container_manager, "linux_supervisor_store", None)
    if runtime_observation is not None:
        if linux_store is not None and checkpoint is None:
            raise WorkerProcessAdmissionError(
                "managed Linux launch requires a durable recovery checkpoint"
            )
        cleanup_attempt = begin_cleanup_observation(
            runtime_observation,
            checkpoint,
            owner_digest=owner_digest,
            allow_legacy_aggregate=linux_store is None,
        )
    try:
        result = _run_process(
            container_manager,
            container_name,
            worker,
            argv,
            phase=phase,
            timeout=timeout,
            lease=lease,
            cancellation=cancellation,
            driver=driver,
            trace_recorder=trace_recorder,
            cleanup_attempt=cleanup_attempt,
        )
    except WorkerProcessAdmissionError:
        if runtime_observation is not None:
            rollback_rejected_cleanup_attempt(
                runtime_observation, cleanup_attempt, checkpoint,
            )
        raise
    if runtime_observation is not None:
        record_cleanup_observation(
            runtime_observation,
            result,
            attempt=cleanup_attempt,
            attempt_recorded=True,
            checkpoint=checkpoint,
        )
    return result


def _run_process(
    container_manager, container_name, worker, argv, *, phase, timeout, lease,
    cancellation, driver=None, trace_recorder=None, cleanup_attempt=None,
):
    return run_worker_process(
        container_manager, container_name, worker, argv,
        phase=phase, timeout_seconds=timeout, lease=lease, cancellation=cancellation,
        pre_start_admission=lambda: not cancellation.is_cancelled and lease.admit(),
        driver=driver, trace_recorder=trace_recorder,
        cleanup_attempt=cleanup_attempt,
    )
