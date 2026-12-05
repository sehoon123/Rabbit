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
from cairn.dispatcher.runtime.step_recovery import worker_identity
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
    cleanup_payload,
    report_cleanup_confirmed_best_effort,
    report_runtime_terminal_best_effort,
    rollback_rejected_cleanup_attempt,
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
                     resolved_local_command: tuple[str, ...] | None = None) -> str:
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
                and (
                    trace_recorder.phase_count > initial_phase_count
                    or restored_sealed
                )
            ),
        )
        if recovery_store is not None:
            recovery_store.delete(project.project.id, step.id)


def _run_execute_task(config, client, container_manager, project, export_yaml, step,
                      worker, identity: ExecuteIdentity, release_key: str, commit_key: str,
                      cancellation, *, recovery_store=None, tool_recovery_store=None,
                      tool_recovery_path=None, resolved_local_command: tuple[str, ...] | None,
                      trace_recorder: TraceRecorder) -> str:
    """Run one claimed execution and report its result without recovery policy.

    The local journal is intentionally observational: it is always ``running``
    and is deleted when this call returns.  Failures return to orchestration; no
    summary replay, commit replay, retry budget, or operator-attention state is
    manufactured here.
    """
    pid = project.project.id
    runtime_observation: dict[str, dict[str, object | None]] = {}
    record: dict | None = None

    if recovery_store is not None:
        try:
            task_worker_identity = worker_identity(worker)
        except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
            task_worker_identity = "unknown"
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
            "runtime_terminal_key": uuid.uuid4().hex,
            "graph_yaml": export_yaml,
            "created_at": time.time(),
        }
        recovery_store.save(record)

    def checkpoint(**updates):
        if record is None or recovery_store is None:
            return
        # Process/cleanup observations may be useful while this execution is
        # live, but they never become a dispatch state or retry authority.
        updates.pop("status", None)
        updates.pop("retry_after", None)
        record.update(updates, status="running")
        recovery_store.save(record)

    try:
        result = _run_execute_task_once(
            config, client, container_manager, project, export_yaml, step, worker,
            identity, release_key, commit_key, cancellation,
            checkpoint=checkpoint if record is not None else None,
            tool_recovery_store=tool_recovery_store,
            tool_recovery_path=tool_recovery_path,
            resolved_local_command=resolved_local_command,
            runtime_observation=runtime_observation,
            trace_recorder=trace_recorder,
        )
    except Exception:
        LOG.exception("Execute task failed project=%s step=%s", pid, step.id)
        try:
            best_effort_release(
                client, pid, step.id, worker.name, identity, release_key,
            )
        except Exception:
            LOG.exception("Execute release failed project=%s step=%s", pid, step.id)
        result = "failed"

    if result in {PROJECT_REVIEW_REQUIRED, "rejected"}:
        result = "failed"
    report_runtime_terminal_best_effort(
        client,
        pid,
        identity,
        record.get("runtime_terminal_key") if record is not None else uuid.uuid4().hex,
        runtime_observation.get("payload", terminal_payload(result, cancellation.reason)),
    )
    confirmed_cleanup = cleanup_payload(runtime_observation.get("cleanup_observation"))
    if confirmed_cleanup is not None:
        report_cleanup_confirmed_best_effort(
            client,
            pid,
            identity,
            uuid.uuid4().hex,
            confirmed_cleanup,
        )
    if recovery_store is not None:
        recovery_store.delete(pid, step.id)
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
    checkpoint,
    tool_recovery_store,
    tool_recovery_path,
    runtime_observation: dict[str, dict[str, object | None]],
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
            return "failed"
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
            return "failed"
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
    *, checkpoint=None, tool_recovery_store=None,
    tool_recovery_path=None,
    resolved_local_command: tuple[str, ...] | None,
    runtime_observation=None,
    trace_recorder: TraceRecorder,
) -> str:
    if project_review_blocks_work(cancellation):
        return PROJECT_REVIEW_REQUIRED
    if cancellation.is_cancelled:
        best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
        return "cancelled"
    if worker.type == "pi" and worker.pi_execute_backend == "sdk":
        return _run_pi_sdk_task(
            config, client, container_manager, project, export_yaml, step, worker,
            identity, release_key, cancellation,
            checkpoint=checkpoint,
            tool_recovery_store=tool_recovery_store,
            tool_recovery_path=tool_recovery_path,
            runtime_observation=runtime_observation if runtime_observation is not None else {},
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
        if not cancellation.is_cancelled and _execute_heartbeat_authority_lost(lease):
            return "failed"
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
                    return "failed"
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
            checkpoint(session=session, interruption_reason=(
                "docker_stop_pending" if first.docker_stop_pending else None
            ))
        cancelled = cancel_reason(first, cancellation)
        if cancelled is not None:
            if checkpoint:
                checkpoint(interruption_reason=cancellation.reason or "cancelled")
            best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
            return "cancelled"
        if first.docker_stop_pending:
            LOG.warning("Conclude blocked by pending Docker stop project=%s step=%s", project.project.id, step.id)
            best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
            return "failed"
        if lease.failure is not None:
            if _execute_heartbeat_authority_lost(lease):
                return "failed"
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
                    conclude_timeout, task_started=task_started, checkpoint=checkpoint,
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
                checkpoint(payload=data)
            conclusion = write_conclude_result(
                client, project.project.id, step.id, worker.name, identity=identity,
                commit_key=commit_key, source="execute",
                phase_ms=execute_ms,
                total_ms=int((time.perf_counter() - task_started) * 1000),
                **data,
            )
            return "success" if conclusion == "success" else "failed"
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
                conclude_timeout, task_started=task_started, checkpoint=checkpoint,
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
                return "failed"
        best_effort_release(client, project.project.id, step.id, worker.name, identity, release_key)
        return "cancelled" if cancellation.is_cancelled else lease_failure_outcome(lease)
    except Exception:
        LOG.exception("执行任务崩溃 项目=%s 步骤=%s", project.project.id, step.id)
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
    *, task_started=None, checkpoint=None, interruption_reason=None,
    runtime_observation=None, trace_recorder=None,
) -> str:
    if project_review_blocks_work(cancellation, lease):
        return PROJECT_REVIEW_REQUIRED
    reason = interruption_reason or "unknown_interruption"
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
        if not cancellation.is_cancelled and _execute_heartbeat_authority_lost(lease):
            return "failed"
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
            checkpoint(session=session)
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
                checkpoint(interruption_reason=cancelled or "docker_stop_pending")
            try:
                best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
            except Exception:
                LOG.exception("Conclude release failed with Docker stop pending project=%s step=%s", project_id, step.id)
            return "cancelled" if cancelled is not None else "failed"
        if cancelled is not None:
            if checkpoint and cancellation.reason:
                checkpoint(interruption_reason=cancellation.reason)
            best_effort_release(client, project_id, step.id, worker.name, identity, release_key)
            return "cancelled"
        if lease.failure is not None:
            if _execute_heartbeat_authority_lost(lease):
                return "failed"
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
        checkpoint(payload=data)
    conclusion = write_conclude_result(
        client, project_id, step.id, worker.name, identity=identity,
        commit_key=commit_key, source="execute_conclude",
        phase_ms=int((time.perf_counter() - conclude_started) * 1000),
        total_ms=int((time.perf_counter() - task_started) * 1000),
        **data,
    )
    return "success" if conclusion == "success" else "failed"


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
