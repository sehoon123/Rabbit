from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor, wait
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, replace
from pathlib import Path

import requests

from cairn.context_capacity import DecisionCapacityReport
from cairn.dispatcher.config import DispatchConfig, LocalConfig, WorkerConfig
from cairn.dispatcher.contracts import validate_execute_payload
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import (
    SELECTED_DECISION_CONTEXT_POLICY,
    DecisionContextBudgetError,
    DecisionRequiredPrefix,
    decision_context_budget_inputs_sha256,
)
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import (
    ApiResult,
    CairnClient,
    DecisionClaim,
    DecisionIdentity,
    ExecuteExecutionState,
    ExecuteIdentity,
    ProjectEvidenceProjectionTooLarge,
    ProjectEvidenceProjectionUnavailable,
    ProtocolError,
    SchedulingMetadataUnavailable,
    SchedulingProjectDetail,
    _project_evidence_projection_unavailable,
)
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.cleanup_delivery import (
    CleanupDeliveryStore,
    deliver_cleanup_record,
)
from cairn.dispatcher.runtime.cleanup_recovery import (
    is_linux_cleanup_payload,
    reconcile_current_linux_cleanup,
    reconcile_dispatcher_local_cleanup,
    verified_cleanup_payload,
)
from cairn.dispatcher.runtime.decision_recovery import (
    DecisionRecoveryStore,
    decision_capacity_report_needs_terminal_proof,
    persist_decision_admission_failure,
)
from cairn.dispatcher.runtime.fs import local_dispatcher_lock
from cairn.dispatcher.runtime.local_backend import LocalBackend, resolve_local_cli_command
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.project_review import (
    PROJECT_REVIEW_REQUIRED,
    ProjectInstance,
    ProjectReviewInterlock,
    ProjectReviewRefusal,
    project_instance,
    project_review_refusal,
    project_review_retry_delay,
)
from cairn.dispatcher.runtime.runtime_terminal import cleanup_payload
from cairn.dispatcher.runtime.startup_healthcheck import (
    format_failure_summary,
    run_single_startup_healthcheck,
    run_startup_healthchecks,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.scheduler.worker_select import choose_worker
from cairn.dispatcher.workers.registry import get_driver
from cairn.dispatcher.tasks.decide import (
    decision_cleanup_verification_available,
    legacy_linux_decision_cleanup_ledger,
    prior_decision_cleanup_unconfirmed,
    run_decide_task,
    run_decision_cleanup_recovery,
    run_decision_receipt_recovery,
)
from cairn.dispatcher.tasks.execute import (
    run_diagnostic_trace_sweep,
    run_execute_commit_replay,
    run_execute_task,
)
from cairn.dispatcher.tasks.runtime_event import (
    run_runtime_cleanup_task,
    run_runtime_event_task,
    sdk_finish_marker_project_reason,
)
from cairn.server.models import (
    PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
    DecisionState,
    ProjectDetail,
    ProjectMeta,
    ProjectSummary,
    Step,
)

LOG = logging.getLogger(__name__)


def resolve_runtime_root(config_path: Path) -> Path:
    configured = os.environ.get("CAIRN_RUNTIME_ROOT", "").strip()
    if configured:
        return Path(configured).expanduser().resolve()
    return config_path.resolve().parent / ".runtime"
UNHEALTHY_RETRY_AFTER_SECONDS = 5
REJECTED_RETRY_AFTER_SECONDS = 5
FAILED_RETRY_BASE_SECONDS = 5
FAILED_RETRY_MAX_SECONDS = 300
DECIDE_READY_STEP_MARGIN = 1
DECIDE_MAX_KNOWLEDGE_WAIT_SECONDS = 120
_REQUIRED_CONTEXT_WARNING_UTF8_BYTES = 26_214
_DOCKER_CLEANUP_SUPERVISOR = "docker-container-teardown-v1"


def _quarantine_decision_context(
    store: DecisionRecoveryStore,
    record: dict,
    *,
    reason: str,
) -> None:
    record.update(status="needs_attention", reason=reason, retry_after=0)
    try:
        store.save(record)
    except Exception:
        LOG.exception(
            "保存 scheduler DecisionContext quarantine 失败 项目=%s 原因=%s",
            record.get("project_id"), reason,
        )


def _decision_budget_inputs_match(record: dict, project: ProjectDetail) -> bool:
    live_digest = decision_context_budget_inputs_sha256(project)
    if live_digest == record.get("context_budget_inputs_sha256"):
        return True
    # Pre-P10 checkpoints can have the original title/status/open-Step digest.
    # Compare with their validated frozen material, without reissuing the report or rewriting the journal.
    if record.get("version") == 2 and "snapshot_json" in record:
        frozen_detail = ProjectDetail.model_validate_json(record["snapshot_json"], strict=True)
        return live_digest == decision_context_budget_inputs_sha256(frozen_detail)
    return False


@dataclass(slots=True)
class WorkerSelection:
    worker: WorkerConfig | None
    blocked_busy: list[str]
    blocked_unhealthy: list[str]
    blocked_rejected: list[str]
    blocked_failed: list[str]
    blocked_task_type: list[str]
    available_slots: int = 0


@dataclass(frozen=True, slots=True)
class DecisionKnowledgeObservation:
    created_at: str
    acknowledged_revision: int
    observed_revision: int
    pending_since: float | None
    hint_count: int
    hint_revision_upper_bound: int


class DispatcherLoop:
    _shutdown_requested = False

    def __init__(self, config_path: Path):
        self.config_path = config_path
        self.config = DispatchConfig.load(config_path)
        self._project_review = ProjectReviewInterlock()
        self._review_summaries: list[ProjectSummary] = []
        self.client = CairnClient(
            self.config.server,
            project_review=self._project_review,
            **({"dispatcher_local_reap": True} if self.config.dispatcher_local_reap_enabled else {}),
        )
        namespace = hashlib.sha256(str(self.config.server).encode()).hexdigest()[:16]
        # Claim and recovery keys are authority state. Keep them under an explicit
        # persistent root so a process or container replacement can recover them.
        runtime_root = resolve_runtime_root(config_path)
        self._local_runtime_root = runtime_root if self.config.runtime.execution == "local" else None
        self.step_recovery = StepRecoveryStore(
            runtime_root / "step-recovery" / namespace)
        self.decision_recovery = DecisionRecoveryStore(
            runtime_root / "decision-recovery" / namespace)
        self.cleanup_delivery = CleanupDeliveryStore(
            runtime_root / "cleanup-delivery" / namespace)
        # A path is inert; SDK executions create their own isolated store lazily.
        self.tool_recovery_root = runtime_root / "tool-recovery" / namespace
        if self.config.runtime.execution == "local":
            self.container_manager = LocalBackend(
                self.config.local or LocalConfig(),
                supervisor_root=runtime_root / "linux-supervision" / namespace,
                shutdown_grace_seconds=self.config.runtime.shutdown_grace_seconds,
            )
        else:
            assert self.config.container is not None
            self.container_manager = ContainerManager(self.config.container)
        self.executor = ThreadPoolExecutor(max_workers=self.config.runtime.max_workers)
        self.cleanup_executor = ThreadPoolExecutor(max_workers=max(1, min(8, self.config.runtime.max_workers)))
        self.diagnostic_executor = ThreadPoolExecutor(max_workers=1)
        self.diagnostic_future: Future[tuple[str, dict[str, str | None]]] | None = None
        self.diagnostic_cursor: dict[str, str | None] = {}
        self.futures: dict[Future[str], RunningTask] = {}
        self.cleanup_futures: dict[Future[bool], tuple[str, str | None, str | None]] = {}
        self.runtime_project_ids: set[str] = set()
        self.worker_unhealthy_until: dict[str, float] = {}
        self.worker_rejected_until: dict[tuple[str, str, str], float] = {}
        self.worker_failed_until: dict[tuple[str, str, str], float] = {}
        self.worker_failure_counts: dict[tuple[str, str, str], int] = {}
        self._local_ready_probe_prefixes: set[tuple[str, ...]] = set()
        self._local_ready_worker_signatures: set[str] = set()
        self._local_ready_sdk = False
        self.local_startup_unready_workers: set[str] = {
            worker.name
            for worker in self.config.workers
            if self.config.runtime.execution == "local" and worker.enabled
        }
        self.task_history: deque[dict[str, object]] | None = None
        self._log_state: dict[str, tuple[int, str, tuple[object, ...]]] = {}
        self._decision_knowledge: dict[str, DecisionKnowledgeObservation] = {}
        self._scheduling_views: dict[
            str, tuple[ProjectDetail, SchedulingProjectDetail | None, bool] | None
        ] = {}
        self._cleanup_pending: set[str] = set()
        self._inactive_cleanup_done: dict[str, str] = {}
        self.project_cursor = 0
        self._settings_checked = False
        self._startup_healthchecks_checked = False
        self._config_lock = threading.RLock()

    def apply_config(self, config: DispatchConfig) -> None:
        """Atomically replace the live config for internal API readers."""
        with self._config_lock:
            self.config = config
            if config.runtime.execution == "local":
                ready_sdk = getattr(self, "_local_ready_sdk", False)
                ready_prefixes = getattr(self, "_local_ready_probe_prefixes", set())
                ready_worker_signatures = getattr(
                    self, "_local_ready_worker_signatures", None,
                )
                if ready_worker_signatures is not None:
                    enabled_signatures = {
                        DispatcherLoop._local_probe_signature(worker)
                        for worker in config.workers
                        if worker.enabled
                    }
                    ready_worker_signatures = (
                        set(ready_worker_signatures) & enabled_signatures
                    )
                    self._local_ready_worker_signatures = ready_worker_signatures
                self.local_startup_unready_workers = {
                    worker.name
                    for worker in config.workers
                    if worker.enabled
                    and not DispatcherLoop._worker_has_startup_readiness(
                        worker,
                        ready_sdk=ready_sdk,
                        ready_prefixes=ready_prefixes,
                        ready_worker_signatures=ready_worker_signatures,
                    )
                }
                if self.local_startup_unready_workers:
                    # A live edit changed the exact command/environment that was
                    # probed at startup. Re-probe it now rather than silently
                    # accepting a worker the scheduler will never select.
                    reprobe = getattr(self, "_run_local_binary_check", None)
                    if callable(reprobe):
                        reprobe()
                    else:  # compatibility for embedders binding only apply_config
                        DispatcherLoop._run_local_binary_check(self)
            else:
                self.local_startup_unready_workers = set()

    @staticmethod
    def _worker_has_startup_readiness(
        worker: WorkerConfig,
        *,
        ready_sdk: bool,
        ready_prefixes: set[tuple[str, ...]],
        ready_worker_signatures: set[str] | None,
    ) -> bool:
        if worker.type == "pi" and worker.pi_execute_backend == "sdk":
            if ready_worker_signatures is not None:
                return DispatcherLoop._local_probe_signature(worker) in ready_worker_signatures
            return ready_sdk
        prefix = get_driver(worker.type, "local").local_probe_prefix(worker)
        if prefix is None:
            return True
        if ready_worker_signatures is not None:
            return DispatcherLoop._local_probe_signature(worker) in ready_worker_signatures
        return prefix in ready_prefixes

    def _frozen_local_pi_command(
        self, worker: WorkerConfig,
    ) -> tuple[str, ...] | None:
        if not (
            self.config.runtime.execution == "local"
            and worker.type == "pi"
            and worker.pi_execute_backend == "cli"
        ):
            return None
        driver = get_driver("pi", "local")
        resolved_command = driver.resolved_local_command(worker)
        if resolved_command is None:
            self.local_startup_unready_workers.add(worker.name)
            raise RuntimeError(
                f"local Pi worker {worker.name!r} has no frozen startup-probe command"
            )
        return tuple(resolved_command)

    @staticmethod
    def _local_probe_signature(worker: WorkerConfig) -> str:
        prefix = (
            ()
            if worker.type == "pi" and worker.pi_execute_backend == "sdk"
            else get_driver(worker.type, "local").local_probe_prefix(worker)
        )
        encoded = json.dumps(
            [
                worker.name,
                worker.type,
                worker.pi_execute_backend,
                prefix,
                sorted(worker.env.items()),
            ],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def enable_internal_state_tracking(self, history_size: int = 200) -> None:
        """Enable the optional bounded history consumed by the internal API."""
        self.task_history = deque(maxlen=max(1, history_size))

    def _record_task_history(self, task: RunningTask, outcome: str) -> None:
        # A few embedders and focused tests construct the loop through
        # ``__new__`` and only initialise the scheduler state they exercise.
        # Internal-state tracking is optional, so a missing attribute must be
        # treated the same as tracking being disabled.
        if getattr(self, "task_history", None) is None:
            return
        completed = time.time()
        normalized = {
            "continue": "success",
            "cancelled": "released",
            "unhealthy": "failed",
        }.get(outcome, outcome)
        if normalized not in {"success", "failed", "rejected", "released", PROJECT_REVIEW_REQUIRED}:
            normalized = "failed"
        self.task_history.append(
            {
                "worker_name": task.worker_name,
                "project_id": task.project_id,
                "task_type": task.task_type,
                "step_id": task.step_id,
                "intent_id": task.step_id,  # response compatibility only
                "started_at": task.started_at,
                "completed_at": completed,
                "duration_seconds": round(max(0.0, completed - task.started_at), 3),
                "outcome": normalized,
            }
        )

    def _tool_recovery_path(
        self, identity: ExecuteIdentity, worker: WorkerConfig,
    ) -> Path | None:
        root = getattr(self, "tool_recovery_root", None)
        if root is None or worker.type != "pi" or worker.pi_execute_backend != "sdk":
            return None
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        digest = hashlib.sha256(identity.execution_id.encode("ascii")).hexdigest()
        return root / f"{digest}.sqlite"

    def request_shutdown(self) -> None:
        self._shutdown_requested = True

    def _wait_for_next_tick(self) -> None:
        deadline = time.monotonic() + self.config.runtime.interval
        while not self._shutdown_requested and (remaining := deadline - time.monotonic()) > 0:
            time.sleep(min(remaining, 0.2))

    def close(self, *, drain: bool = False) -> None:
        pending = {future for future in self.futures if not future.done()}
        # --once may learn of a review denial from its own in-flight batch.
        while drain and not self._shutdown_requested:
            self._contain_project_reviews(getattr(self, "_review_summaries", []))
            if not pending:
                break
            _, pending = wait(pending, timeout=0.2)
        self.request_shutdown()
        for future in pending:
            self._cancel_task(self.futures[future], "dispatcher_shutdown")
        if pending:
            grace = self.config.runtime.shutdown_grace_seconds
            _, pending = wait(pending, timeout=grace)
        for future in pending:
            task = self.futures[future]
            if task.cancellation is not None:
                try:
                    task.cancellation.force_stop()
                except Exception:
                    LOG.exception("Force stop failed project=%s task=%s", task.project_id, task.task_type)
        if pending:
            _, pending = wait(pending, timeout=5)
        for future in pending:
            task = self.futures[future]
            LOG.error("Shutdown cleanup not confirmed project=%s task=%s worker=%s",
                      task.project_id, task.task_type, task.worker_name)
        # Task finalizers own durable cleanup evidence and still need the client.
        self.executor.shutdown(wait=True)
        self.cleanup_executor.shutdown(wait=True)
        diagnostic_executor = getattr(self, "diagnostic_executor", None)
        if diagnostic_executor is not None:
            diagnostic_executor.shutdown(wait=True)
        self.container_manager.close()
        self.client.close()

    def run(self, once: bool = False) -> None:
        drain = bool(once)
        ownership = ExitStack()
        try:
            if self._local_runtime_root is not None:
                ownership.enter_context(local_dispatcher_lock(self._local_runtime_root))
            self.run_startup_healthchecks(allow_receipt_only=True)
            while not self._shutdown_requested:
                try:
                    if not self._settings_checked:
                        self._validate_server_settings()
                        self._settings_checked = True
                    self._reap_futures()
                    self._reap_cleanup_futures()
                    self._reap_diagnostic_future()
                    self._cancel_reviewed_tasks()
                    summaries = self.client.list_projects()
                    self._refresh_runtime_projects(summaries)
                    project_review = getattr(self, "_project_review", None)
                    if project_review is not None:
                        project_review.observe_summaries(summaries)
                        self._review_summaries = summaries
                    self._cancel_inactive_tasks(summaries)
                    self._contain_project_reviews(summaries)
                    if self._shutdown_requested:
                        break
                    if not self._reconcile_linux_cleanup():
                        if once or self._shutdown_requested:
                            break
                        self._wait_for_next_tick()
                        continue
                    if self._shutdown_requested:
                        break
                    if self.config.dispatcher_local_reap_enabled:
                        reconcile_dispatcher_local_cleanup(
                            client=self.client,
                            step_store=self.step_recovery,
                            decision_store=self.decision_recovery,
                            active_execution_ids=frozenset(
                                identity.execution_id for task in self.futures.values()
                                if (identity := task.execution_identity) is not None
                            ),
                            shutting_down=lambda: self._shutdown_requested,
                        )
                    self._queue_container_cleanups(summaries)
                    self._dispatch_available(summaries)
                    self._contain_project_reviews(summaries)
                    if not self._shutdown_requested:
                        self._queue_execute_trace_sweep()
                except requests.RequestException as exc:
                    if once:
                        raise
                    LOG.warning(
                        "调度器请求失败 错误=%s 重试=%ss",
                        exc, self.config.runtime.interval,
                    )
                    self._wait_for_next_tick()
                    continue
                if once:
                    break
                self._wait_for_next_tick()
        finally:
            with ownership:
                self.close(drain=drain)

    def _reconcile_linux_cleanup(self) -> bool:
        linux_store = getattr(getattr(self, "container_manager", None), "linux_supervisor_store", None)
        if linux_store is None:
            return True
        active_execution_ids = frozenset(
            identity.execution_id
            for task in self.futures.values()
            if (identity := task.execution_identity) is not None
        )

        def scan_once():
            return reconcile_current_linux_cleanup(
                step_store=self.step_recovery,
                decision_store=self.decision_recovery,
                linux_store=linux_store,
                cleanup_delivery_store=self.cleanup_delivery,
                active_execution_ids=active_execution_ids,
            )

        try:
            scan = scan_once()
        except Exception:
            LOG.exception("Linux cleanup reconciliation failed; skipping dispatch")
            return False

        attempted: set[str] = set()
        budget = max(1, self.config.runtime.max_workers)
        while len(attempted) < budget:
            now = time.time()
            archive_records = {
                record["execution_id"]: record
                for record in self.cleanup_delivery.pending()
                if record["execution_id"] in scan.authorized
                and record["retry_after"] <= now
                and record["execution_id"] not in attempted
            }
            candidates = [
                (grant.due_at, execution_id, "canonical", grant)
                for execution_id, grant in scan.canonical_authorized.items()
                if grant.due_at <= now and execution_id not in attempted
            ]
            candidates.extend(
                (record["retry_after"], execution_id, "archive", scan.authorized[execution_id])
                for execution_id, record in archive_records.items()
            )
            if not candidates:
                break
            _due, execution_id, lane, authority = min(
                candidates, key=lambda item: (item[0], item[1], item[2]),
            )
            attempted.add(execution_id)
            try:
                if lane == "archive":
                    deliver_cleanup_record(
                        self.client, self.cleanup_delivery, execution_id,
                        capability=authority,
                    )
                elif authority.kind == "execute":
                    run_runtime_cleanup_task(
                        self.client, authority.project_id, authority.step_id,
                        self.step_recovery, linux_store=linux_store,
                        cleanup_grant=authority,
                    )
                else:
                    run_decision_cleanup_recovery(
                        self.client, self.decision_recovery, authority.project_id,
                        linux_store=linux_store, cleanup_grant=authority,
                    )
            except Exception:
                LOG.exception(
                    "Linux cleanup delivery failed execution=%s lane=%s",
                    execution_id, lane,
                )
            if len(attempted) >= budget:
                break
            try:
                # Every attempt may change a journal or outbox represented in all
                # other grants.  Refresh exact authority before considering more.
                scan = scan_once()
            except Exception:
                LOG.exception("Linux cleanup rescan failed; skipping remaining delivery")
                return False
        return True

    def run_startup_healthchecks_only(self) -> None:
        try:
            self.run_startup_healthchecks(show_commands=True, force=True)
        finally:
            self.close()

    def run_startup_healthchecks(
        self,
        *,
        show_commands: bool = False,
        force: bool = False,
        allow_receipt_only: bool = False,
    ) -> None:
        if self._shutdown_requested or self._startup_healthchecks_checked:
            return
        if self.config.runtime.execution == "local":
            self._run_local_binary_check(allow_receipt_only=allow_receipt_only)
            self._startup_healthchecks_checked = True
            return
        if not force and self.config.runtime.worker_healthcheck == "disabled":
            LOG.info("跳过启动健康检查 runtime.worker_healthcheck=disabled")
            self._startup_healthchecks_checked = True
            return
        self._run_startup_healthchecks(
            show_commands=show_commands,
            allow_receipt_only=allow_receipt_only,
        )
        self._startup_healthchecks_checked = True

    def _run_local_binary_check(self, *, allow_receipt_only: bool = False) -> None:
        config_lock = getattr(self, "_config_lock", None)
        with config_lock if config_lock is not None else nullcontext():
            if allow_receipt_only:
                self._run_local_binary_check_with_stable_config(
                    allow_receipt_only=True,
                )
            else:
                self._run_local_binary_check_with_stable_config()

    @staticmethod
    def _startup_probe_requires_attempt_state() -> bool:
        return os.name == "nt"

    def _run_local_binary_check_with_stable_config(
        self, *, allow_receipt_only: bool = False,
    ) -> None:
        if self._shutdown_requested:
            return
        cli_workers: list[tuple[WorkerConfig, tuple[str, ...]]] = []
        sdk_workers: list[WorkerConfig] = []
        available: list[str] = []
        unavailable: list[str] = []
        unready_workers: set[str] = set()
        self._local_ready_probe_prefixes = set()
        self._local_ready_worker_signatures = set()
        self._local_ready_sdk = False
        for worker in self.config.workers:
            if not worker.enabled:
                continue
            if worker.type == "pi" and worker.pi_execute_backend == "sdk":
                sdk_workers.append(worker)
                continue
            prefix = get_driver(worker.type, "local").local_probe_prefix(worker)
            if prefix is None:
                continue
            cli_workers.append((worker, prefix))
        if sdk_workers:
            sdk_groups: dict[str, list[WorkerConfig]] = {}
            for worker in sdk_workers:
                try:
                    worker_identity(worker)
                    context_key = json.dumps(
                        sorted(worker.env.items()),
                        ensure_ascii=False,
                        separators=(",", ":"),
                    )
                except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
                    unready_workers.add(worker.name)
                    unavailable.append(
                        f"pi-sdk/{worker.name}: invalid worker configuration"
                    )
                    LOG.error(
                        "[-] %-8s 无效 worker 配置 (worker: %s)",
                        "pi-sdk",
                        worker.name,
                    )
                    continue
                sdk_groups.setdefault(context_key, []).append(worker)
            for group in sdk_groups.values():
                if self._shutdown_requested:
                    return
                result = run_single_startup_healthcheck(self.config, None, group[0])
                worker_names = sorted(worker.name for worker in group)
                workers = ", ".join(worker_names)
                if result.ok:
                    self._local_ready_sdk = True
                    self._local_ready_worker_signatures.update(
                        self._local_probe_signature(worker) for worker in group
                    )
                    available.append("pi-sdk")
                    LOG.info("[+] %-8s %s (workers: %s)", "pi-sdk", result.detail, workers)
                else:
                    unready_workers.update(worker_names)
                    unavailable.append(f"pi-sdk/{workers}: {result.detail}")
                    LOG.error("[-] %-8s %s (workers: %s)", "pi-sdk", result.detail, workers)
        if self._shutdown_requested:
            return
        if not cli_workers and not sdk_workers:
            self.local_startup_unready_workers = set()
            return
        LOG.info("[*] 本地执行: 检查 %d 个 CLI/SDK 后端", len(cli_workers) + bool(sdk_workers))
        local_backend = getattr(self, "container_manager", None)
        private_root = getattr(local_backend, "private_root", None)
        probe_parent = private_root / "startup-probes" if private_root is not None else None
        if probe_parent is not None:
            probe_parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        for worker, prefix in sorted(cli_workers, key=lambda item: item[0].name):
            if self._shutdown_requested:
                return
            binary = prefix[0]
            probe_target: str | tuple[str, ...] = prefix[0] if len(prefix) == 1 else prefix
            driver = get_driver(worker.type, "local")
            process_state = None
            resolved_command: tuple[str, ...] | None = None
            runnable = False
            cleanup_safe = True
            try:
                if self._startup_probe_requires_attempt_state():
                    process_state = driver.prepare_process_state(worker)
                probe_env = dict(worker.env)
                if process_state is not None:
                    probe_env.update(process_state.env)
                effective_env = LocalBackend.worker_environment(probe_env)
                with tempfile.TemporaryDirectory(dir=probe_parent) as probe_cwd:
                    if self._shutdown_requested:
                        return
                    resolved_command, runnable, cleanup_safe = self._probe_local_cli(
                        probe_target,
                        cwd=probe_cwd,
                        env=effective_env,
                    )
            except Exception:
                cleanup_safe = False
                LOG.exception(
                    "本地 CLI 启动探测准备失败 worker=%s binary=%s",
                    worker.name,
                    binary,
                )
            finally:
                if process_state is not None and cleanup_safe:
                    try:
                        process_state.cleanup()
                    except Exception:
                        LOG.warning(
                            "本地 CLI 启动探测清理失败 worker=%s", worker.name,
                        )
                elif process_state is not None:
                    LOG.error(
                        "本地 CLI 探测未证明进程树退出；保留临时凭据 worker=%s",
                        worker.name,
                    )
            path = resolved_command[0] if resolved_command is not None else None
            if path is None:
                unready_workers.add(worker.name)
                unavailable.append(f"{worker.name}/{binary}: not found or unsupported prefix")
                LOG.error("[-] %-8s 未找到或 prefix 不受支持 (worker: %s)", binary, worker.name)
            elif runnable and cleanup_safe:
                bind_resolution = getattr(driver, "bind_local_probe_resolution", None)
                if callable(bind_resolution):
                    bind_resolution(worker, prefix, resolved_command)
                self._local_ready_probe_prefixes.add(prefix)
                self._local_ready_worker_signatures.add(
                    self._local_probe_signature(worker),
                )
                available.append(binary)
                LOG.info("[+] %-8s %s (worker: %s)", binary, path, worker.name)
            else:
                unready_workers.add(worker.name)
                failure = (
                    "process-tree cleanup unconfirmed"
                    if not cleanup_safe
                    else "--help failed"
                )
                unavailable.append(f"{worker.name}/{binary}: {failure}")
                LOG.error(
                    "[-] %-8s %s 已找到但启动探测失败: %s (worker: %s)",
                    binary, path, failure, worker.name,
                )
        if self._shutdown_requested:
            return
        self.local_startup_unready_workers = unready_workers
        if not available:
            message = (
                "local execution: none of the configured worker CLIs/SDK backends are available ("
                + ", ".join(sorted(unavailable))
                + "). Install them and make sure each runs directly from your shell, then retry."
            )
            if not allow_receipt_only:
                raise RuntimeError(message)
            LOG.error("%s Continuing in receipt-only mode.", message)
            return
        if unavailable:
            LOG.warning("[!] 不可用 CLI，对应工人已禁用: %s", ", ".join(sorted(unavailable)))
        LOG.warning(
            "[!] 本地模式直接运行主机 CLI: 确保 %s 可非交互运行，且已通过 CLI 配置或 worker env 配好模型凭据",
            ", ".join(sorted(available)),
        )

    @staticmethod
    def _probe_local_cli(
        prefix: str | tuple[str, ...],
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
    ) -> tuple[tuple[str, ...] | None, bool, bool]:
        resolved_command = resolve_local_cli_command(
            (prefix,) if isinstance(prefix, str) else prefix,
            search_path=env.get("PATH") if env is not None else None,
        )
        if resolved_command is None:
            return None, False, True
        process = LocalProcess(
            [*resolved_command, "--help"],
            cwd=cwd or os.getcwd(),
            env=env or LocalBackend.worker_environment({}),
            timeout_seconds=15,
        )
        try:
            process.start()
            result = process.communicate(timeout=30)
        except Exception:
            process.kill()
            return resolved_command, False, process.transient_state_cleanup_safe()
        return (
            resolved_command,
            result.returncode == 0 and not result.timed_out and not result.cancelled,
            process.transient_state_cleanup_safe(),
        )

    # ── Dispatch main loop ─────────────────────────────────────────────

    def _dispatch_available(self, summaries: list[ProjectSummary]) -> None:
        config_lock = getattr(self, "_config_lock", None)
        with config_lock if config_lock is not None else nullcontext():
            self._dispatch_available_with_stable_config(summaries)

    def _dispatch_available_with_stable_config(
        self, summaries: list[ProjectSummary],
    ) -> None:
        if self._shutdown_requested:
            return
        self._scheduling_views = {}
        self._scheduling_ordinary_step_generations: dict[str, dict[str, int]] = {}
        self._scheduling_step_generations: dict[str, dict[str, int]] = {}
        # Observe pending knowledge even when capacity or recovery prevents admission.
        self._observe_decision_knowledge(summaries)
        self._update_reconciliation_attention(summaries)
        if getattr(self, "decision_recovery", None) is not None:
            for summary in summaries:
                self._transition_decision_cleanup_proof(summary)
        if len(self.futures) >= self.config.runtime.max_workers:
            self._log_changed("dispatch/global", logging.INFO,
                              "跳过调度 max_workers 已满 运行任务=%s", len(self.futures))
            return
        step_store = getattr(self, "step_recovery", None)
        inspect_commits = getattr(step_store, "commit_pending_for_project", None)
        has_local_commits = bool(
            callable(inspect_commits)
            and any(inspect_commits(summary.id) for summary in summaries)
        )
        if has_local_commits:
            # Keep one fair order for this phase and traverse it repeatedly.
            # A held replay excludes only its Step, allowing another eligible
            # receipt (including from the same project) to use remaining slots.
            commit_order = self._ordered_projects(summaries)
            while len(self.futures) < self.config.runtime.max_workers:
                admitted = False
                for summary in commit_order:
                    if self._shutdown_requested:
                        return
                    if self._try_dispatch_execute_commit_replay(summary):
                        admitted = True
                        if len(self.futures) >= self.config.runtime.max_workers:
                            return
                if not admitted:
                    break
        decision_store = getattr(self, "decision_recovery", None)
        if decision_store is not None:
            for summary in self._ordered_projects(summaries):
                if self._shutdown_requested:
                    return
                if self._try_dispatch_decision_receipt(summary):
                    if len(self.futures) >= self.config.runtime.max_workers:
                        return
        store = getattr(self, "step_recovery", None)
        if store is not None:
            for summary in self._ordered_projects(summaries):
                if self._shutdown_requested:
                    return
                if self._try_dispatch_runtime_event(summary):
                    if len(self.futures) >= self.config.runtime.max_workers:
                        return
        active = [summary for summary in summaries if summary.status == "active"]
        if not active:
            self._log_changed("dispatch/global", logging.INFO, "跳过调度 没有活跃项目")
            return

        running_projects = self._ordered_projects(
            [summary for summary in active if summary.id in self.runtime_project_ids]
        )
        idle_projects = self._ordered_projects(
            [summary for summary in active if summary.id not in self.runtime_project_ids]
        )

        dispatched = True
        while dispatched and len(self.futures) < self.config.runtime.max_workers:
            dispatched = False
            for summary in running_projects:
                if self._shutdown_requested:
                    return
                if self._try_dispatch_project(summary):
                    dispatched = True
                    if len(self.futures) >= self.config.runtime.max_workers:
                        return
            if dispatched:
                continue
            if self._running_project_count(active) >= self.config.runtime.max_running_projects:
                return
            for summary in idle_projects:
                if self._shutdown_requested:
                    return
                if self._running_project_count(active) >= self.config.runtime.max_running_projects:
                    return
                running_before = self._project_running_task_count(summary.id)
                if self._try_dispatch_project(summary):
                    dispatched = True
                    if self._project_running_task_count(summary.id) > running_before:
                        # This project became running during this pass. Revisit
                        # it through the running lane so one scheduler sweep can
                        # fill all of its remaining Execute slots.
                        running_projects.append(summary)
                        idle_projects.remove(summary)
                    break

    def _update_reconciliation_attention(
        self, summaries: list[ProjectSummary],
    ) -> None:
        current_scopes = {
            f"project:{summary.id}:{suffix}"
            for summary in summaries
            for suffix in (
                "needs_reconciliation",
                "evidence_projection_unavailable",
                "scheduling_metadata_unavailable",
                "scheduling_metadata_invalid",
            )
        }
        for scope in list(self._log_state):
            if scope.startswith("project:") and scope.endswith((
                ":needs_reconciliation",
                ":evidence_projection_unavailable",
                ":scheduling_metadata_unavailable",
                ":scheduling_metadata_invalid",
            )) and scope not in current_scopes:
                self._clear_log_state(scope)
        for summary in summaries:
            self._update_project_reconciliation_attention(summary)

    def _update_project_reconciliation_attention(
        self,
        summary: ProjectSummary,
        scheduling: SchedulingProjectDetail | None = None,
    ) -> None:
        scope = f"project:{summary.id}:needs_reconciliation"
        if scheduling is None:
            status = summary.status
            decide = summary.decide
            working_step_count = summary.working_step_count
            unclaimed_step_count = summary.unclaimed_step_count
            reconciliation_required_count = summary.reconciliation_required_count
            sample_complete = summary.reconciliation_sample_complete
        else:
            detail = scheduling.project
            status = detail.project.status
            decide = detail.project.decide
            working_step_count = sum(
                step.to is None
                and step.concluded_at is None
                and not step.abandoned
                and step.worker is not None
                for step in detail.steps
            )
            unclaimed_step_count = scheduling.unclaimed_step_count
            reconciliation_required_count = scheduling.reconciliation_required_count
            sample_complete = scheduling.reconciliation_sample_complete
        decision_trigger = (
            scheduling.decision_trigger
            if scheduling is not None
            else self._decision_trigger(summary)
        )
        legitimate_work = status == "active" and (
            decide is not None
            or decision_trigger is not None
            or working_step_count > 0
            or (sample_complete and unclaimed_step_count > 0)
        )
        if not reconciliation_required_count or legitimate_work:
            self._clear_log_state(scope)
            return
        self._log_changed(
            scope,
            logging.WARNING,
            "needs_reconciliation 项目=%s count=%s",
            summary.id,
            reconciliation_required_count,
        )

    def _ordered_projects(self, summaries: list[ProjectSummary]) -> list[ProjectSummary]:
        if not summaries:
            return []
        ids = [summary.id for summary in summaries]
        ids.sort()
        offset = self.project_cursor % len(ids)
        ordered_ids = ids[offset:] + ids[:offset]
        by_id = {summary.id: summary for summary in summaries}
        self.project_cursor += 1
        return [by_id[project_id] for project_id in ordered_ids]

    def _try_dispatch_execute_commit_replay(self, summary: ProjectSummary) -> bool:
        """Admit frozen conclude receipt recovery before lifecycle/backend gates."""
        if getattr(self, "_shutdown_requested", False):
            return False
        inspect = getattr(self.step_recovery, "commit_pending_for_project", None)
        if not callable(inspect):
            return False
        pending = inspect(summary.id)
        if not pending:
            return False
        try:
            # Receipt replay needs only the ordinary project/Step instance,
            # never scheduling metadata or an evidence projection.
            project = self.client.get_project_without_evidence(summary.id)
        except Exception:
            LOG.exception("commit receipt project read failed project=%s", summary.id)
            return False
        if self._project_running_task_count(summary.id) >= self.config.runtime.max_project_workers:
            return False
        running_step_ids = self._project_running_execute_steps(summary.id)
        pending_by_step = {
            record.get("step_id"): record for record in pending
            if type(record) is dict
        }
        due: list[tuple[Step, dict]] = []
        for step in project.steps:
            if step.id in running_step_ids:
                continue
            record = (
                self.step_recovery.for_step(project, step)
                if step.id in pending_by_step
                else None
            )
            if type(record) is not dict or record.get("status") != "commit_pending":
                continue
            try:
                validate_execute_payload({"accepted": True, "data": record.get("payload")})
            except (TypeError, ValueError):
                record.update(
                    status="needs_attention",
                    reason="malformed_commit_pending_payload",
                    retry_after=0,
                )
                self.step_recovery.save(record)
                continue
            if self.step_recovery.eligible(record):
                due.append((step, record))
        if not due:
            return False
        due.sort(key=lambda item: (
            item[1].get("retry_after", 0),
            -item[0].priority,
            item[0].created_at,
            item[0].id,
        ))
        step, record = due[0]
        if getattr(self, "_shutdown_requested", False):
            return False
        return self._dispatch_execute_commit_replay(summary.id, step.id, record)

    def _transition_decision_cleanup_proof(self, summary: ProjectSummary) -> dict | None:
        store = self.decision_recovery
        record = store.for_project(summary)
        if record is None or self._project_has_running_decide(summary.id):
            return record
        linux_store = getattr(getattr(self, "container_manager", None), "linux_supervisor_store", None)
        derived_cleanup = verified_cleanup_payload(
            record, "decide", linux_store, cleanup_payload(record.get("cleanup_observation")),
        )
        changed = False
        if record.get("cleanup_event") is None:
            if derived_cleanup is not None and record.get("cleanup_payload") != derived_cleanup:
                record["cleanup_payload"] = derived_cleanup
                changed = True
            if record.get("cleanup_payload") is not None and not record.get("cleanup_event_key"):
                record["cleanup_event_key"] = str(uuid.uuid4())
                changed = True
        if (
            record.get("status") == "running"
            and verified_cleanup_payload(
                record, "decide", linux_store, record.get("cleanup_payload"),
            ) is not None
        ):
            # This local transition consumes no executor capacity and preserves
            # the existing deadline verbatim.
            record.update(
                status="authority_pending",
                authority_mode="state_recheck",
                authority_context="running",
                authority_attempts=record.get("authority_attempts", 0),
                reason="stopped_authority_recheck",
            )
            changed = True
        if changed:
            store.save(record)
        return record

    def _try_dispatch_decision_receipt(self, summary: ProjectSummary) -> bool:
        if getattr(self, "_shutdown_requested", False):
            return False
        store = self.decision_recovery
        record = self._transition_decision_cleanup_proof(summary)
        if record is None or self._project_has_running_decide(summary.id):
            return False
        if self._project_running_task_count(summary.id) >= self.config.runtime.max_project_workers:
            return False
        linux_store = getattr(getattr(self, "container_manager", None), "linux_supervisor_store", None)
        capacity_terminal_proof = decision_capacity_report_needs_terminal_proof(record)
        domain_status = capacity_terminal_proof or record.get("status") in {
            "commit_pending", "release_pending", "authority_pending",
        }
        domain_pending = domain_status and (
            record["retry_after"] <= time.time() if capacity_terminal_proof else store.eligible(record)
        )
        cleanup_due = (
            record.get("status") not in {"claim_pending", "snapshot_pending", "running"}
            and record.get("cleanup_payload") is not None
            and record.get("cleanup_confirmed") is not True
            and record.get("cleanup_delivery_blocked") is not True
            and record.get("cleanup_retry_after", 0) <= time.time()
            and not is_linux_cleanup_payload(record.get("cleanup_payload"))
            and not legacy_linux_decision_cleanup_ledger(record, linux_store)
        )
        if domain_status and not domain_pending:
            return False
        if not domain_pending and not cleanup_due:
            return False
        configured_worker = None if capacity_terminal_proof else next(
            (worker for worker in self.config.workers if worker.name == record.get("worker")),
            None,
        )
        cleanup_only = cleanup_due and not domain_pending
        identity_changed = configured_worker is None
        if not identity_changed:
            try:
                identity_changed = (
                    worker_identity(configured_worker) != record.get("worker_identity")
                )
            except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
                identity_changed = True
        if (
            not cleanup_only
            and not capacity_terminal_proof
            and record["status"] != "authority_pending"
            and identity_changed
        ):
            record.update(
                status="needs_attention",
                reason="worker_identity_changed",
                retry_after=0,
            )
            store.save(record)
            return False
        if getattr(self, "_shutdown_requested", False):
            return False
        try:
            future = self.executor.submit(
                run_decision_receipt_recovery,
                self.client,
                store,
                record,
                configured_worker,
                **({"linux_store": linux_store} if linux_store is not None else {}),
            )
        except Exception:
            LOG.exception("提交 Decision receipt 恢复失败 项目=%s", summary.id)
            return False
        self.futures[future] = RunningTask(
            summary.id, "decision_receipt", record["worker"], None,
            execution_identity=store.identity(record),
            release_key=record["release_key"],
        )
        self._clear_project_log_state(summary.id)
        LOG.info("提交 Decision receipt 恢复 项目=%s 状态=%s", summary.id, record["status"])
        return True

    def _project_scheduling_view(
        self, summary: ProjectSummary,
    ) -> tuple[ProjectDetail, SchedulingProjectDetail | None, bool] | None:
        views = getattr(self, "_scheduling_views", None)
        if views is not None and summary.id in views:
            return views[summary.id]
        if not hasattr(self.client, "get_project_for_scheduling"):
            view = (self.client.get_project(summary.id), None, True)
        else:
            review = getattr(self, "_project_review", None)
            instance = project_instance(summary)
            recheck_at = review.recheck_deadline(instance, scheduling_capacity=True) if review is not None else None
            try:
                scheduling = self.client.get_project_for_scheduling(summary.id)
            except ProjectEvidenceProjectionUnavailable as exc:
                if (
                    isinstance(exc, ProjectEvidenceProjectionTooLarge)
                    and (report := exc.capacity_report) is not None
                    and summary.status == "active"
                    and not summary.project_review_held
                    and not self._project_review_blocks(summary)
                    and (report.project_created_at, report.project_epoch)
                    == (summary.created_at, summary.project_epoch)
                ):
                    self.client.report_scheduling_capacity(summary.id, report)
                self._log_changed(
                    f"project:{summary.id}:evidence_projection_unavailable",
                    logging.ERROR,
                    "evidence projection unavailable; Project unavailable for this tick "
                    "项目=%s code=%s",
                    summary.id,
                    exc.code,
                )
                view = None
            except SchedulingMetadataUnavailable as exc:
                self._log_changed(
                    f"project:{summary.id}:scheduling_metadata_unavailable",
                    logging.WARNING,
                    "scheduling metadata unavailable; reconciliation/fresh claims disabled 项目=%s",
                    summary.id,
                )
                view = (exc.project, None, False)
            except ValueError:
                self._log_changed(
                    f"project:{summary.id}:scheduling_metadata_invalid",
                    logging.WARNING,
                    "scheduling_metadata_invalid 项目=%s",
                    summary.id,
                )
                view = None
            else:
                if recheck_at is not None and project_instance(scheduling.project.project) == instance:
                    review.confirm_recheck(instance, recheck_at)
                self._clear_log_state(f"project:{summary.id}:evidence_projection_unavailable")
                self._clear_log_state(f"project:{summary.id}:scheduling_metadata_unavailable")
                self._clear_log_state(f"project:{summary.id}:scheduling_metadata_invalid")
                self._update_project_reconciliation_attention(summary, scheduling)
                generation_views = getattr(
                    self, "_scheduling_ordinary_step_generations", None,
                )
                if generation_views is not None:
                    generation_views[summary.id] = dict(
                        scheduling.authoritative_ordinary_step_generations
                    )
                step_generation_views = getattr(
                    self, "_scheduling_step_generations", None,
                )
                if step_generation_views is not None:
                    step_generation_views[summary.id] = dict(
                        scheduling.step_generations
                    )
                view = (scheduling.project, scheduling, True)
        if views is not None and (view is None or not view[2]):
            views[summary.id] = view
        return view

    def _extend_scheduling_admission(
        self,
        summary: ProjectSummary,
        scheduling: SchedulingProjectDetail,
    ) -> tuple[SchedulingProjectDetail, bool]:
        if (
            not scheduling.pagination_supported
            or scheduling.next_ordinary_step_offset is None
        ):
            return scheduling, True
        fetch_page = getattr(self.client, "get_project_scheduling_page", None)
        snapshot_event_seq = scheduling.scheduling_snapshot_event_seq

        ordinary_generations = dict(
            scheduling.authoritative_ordinary_step_generations
        )
        step_generations = dict(scheduling.step_generations)
        ordered_ids = list(ordinary_generations)
        next_offset = scheduling.next_ordinary_step_offset
        max_pages = (
            scheduling.unclaimed_step_count
            + PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT - 1
        ) // PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
        page_count = 1

        def decide_identity(project: ProjectDetail) -> tuple[str, str, str] | None:
            decide = project.project.decide
            return (
                None
                if decide is None
                else (decide.worker, decide.trigger, decide.started_at)
            )

        def scheduling_step_identity(project: ProjectDetail) -> tuple[tuple, ...]:
            return tuple(
                (
                    step.id,
                    step.to,
                    step.worker,
                    step.concluded_at,
                    step.abandoned,
                    step.priority,
                    step.created_at,
                )
                for step in project.steps
            )

        initial_step_identity = scheduling_step_identity(scheduling.project)

        def reject_page() -> tuple[SchedulingProjectDetail, bool]:
            generation_views = getattr(
                self, "_scheduling_ordinary_step_generations", None,
            )
            if generation_views is not None:
                generation_views[summary.id] = {}
            self._log_changed(
                f"project:{summary.id}:scheduling_pagination_invalid",
                logging.WARNING,
                "scheduling pagination unavailable; fresh claims disabled 项目=%s",
                summary.id,
            )
            return scheduling, False

        if not callable(fetch_page) or snapshot_event_seq is None:
            return reject_page()

        while next_offset is not None:
            if page_count >= max_pages:
                return reject_page()
            try:
                page = fetch_page(
                    summary.id,
                    offset=next_offset,
                    event_seq=snapshot_event_seq,
                )
            except (
                ProjectEvidenceProjectionUnavailable,
                ProtocolError,
                requests.RequestException,
                ValueError,
            ):
                return reject_page()
            if (
                page.project.project.id != scheduling.project.project.id
                or page.project.project.status != scheduling.project.project.status
                or page.project.project.project_epoch
                    != scheduling.project.project.project_epoch
                or decide_identity(page.project) != decide_identity(scheduling.project)
                or scheduling_step_identity(page.project) != initial_step_identity
                or page.unclaimed_step_count != scheduling.unclaimed_step_count
                or page.reconciliation_required_count
                    != scheduling.reconciliation_required_count
                or page.reconciliation_required_step_ids
                    != scheduling.reconciliation_required_step_ids
                or page.decision_trigger != scheduling.decision_trigger
                or not page.pagination_supported
                or page.scheduling_snapshot_event_seq != snapshot_event_seq
                or page.claim_receipt_replay_supported
                    != scheduling.claim_receipt_replay_supported
                or page.ordinary_step_page_offset != next_offset
                or page.generation_map_complete != scheduling.generation_map_complete
            ):
                return reject_page()
            page_ordinary = page.authoritative_ordinary_step_generations
            if set(page_ordinary) & set(ordinary_generations):
                return reject_page()
            for step_id, generation in page.step_generations.items():
                if (
                    step_id in step_generations
                    and step_generations[step_id] != generation
                ):
                    return reject_page()
                step_generations[step_id] = generation
            ordinary_generations.update(page_ordinary)
            ordered_ids.extend(page_ordinary)
            ordered_project_ids = [
                step.id
                for step in sorted(
                    (
                        step for step in scheduling.project.steps
                        if step.id in ordinary_generations
                    ),
                    key=lambda step: (-step.priority, step.created_at, step.id),
                )
            ]
            if ordered_ids != ordered_project_ids:
                return reject_page()
            next_offset = page.next_ordinary_step_offset
            page_count += 1

        if len(ordinary_generations) != scheduling.unclaimed_step_count:
            return reject_page()
        extended = replace(
            scheduling,
            step_generations=step_generations,
            authoritative_ordinary_step_generations=ordinary_generations,
            next_ordinary_step_offset=None,
        )
        generation_views = getattr(
            self, "_scheduling_ordinary_step_generations", None,
        )
        if generation_views is not None:
            generation_views[summary.id] = dict(ordinary_generations)
        step_generation_views = getattr(
            self, "_scheduling_step_generations", None,
        )
        if step_generation_views is not None:
            step_generation_views[summary.id] = dict(step_generations)
        self._clear_log_state(
            f"project:{summary.id}:scheduling_pagination_invalid"
        )
        return extended, True

    def _queue_execute_trace_sweep(self) -> None:
        """Queue one bounded diagnostic sweep outside authority worker capacity."""
        if (
            getattr(self, "_shutdown_requested", False)
            or getattr(self, "diagnostic_future", None) is not None
            or getattr(self, "step_recovery", None) is None
        ):
            return
        active_execution_ids = frozenset(
            identity.execution_id
            for task in self.futures.values()
            if (identity := task.execution_identity) is not None
        )
        if getattr(self, "_shutdown_requested", False):
            return
        try:
            self.diagnostic_future = self.diagnostic_executor.submit(
                run_diagnostic_trace_sweep,
                self.client,
                self.step_recovery,
                self.decision_recovery,
                tuple(self.config.workers),
                active_execution_ids,
                getattr(self, "diagnostic_cursor", None),
            )
        except Exception:
            self.diagnostic_future = None
            LOG.exception("execution trace 진단 sweep 제출 실패")

    def _reap_diagnostic_future(self) -> None:
        future = getattr(self, "diagnostic_future", None)
        if future is None or not future.done():
            return
        self.diagnostic_future = None
        try:
            outcome, cursor = future.result()
            self.diagnostic_cursor = cursor
            if outcome not in {"idle", "success"}:
                LOG.warning("execution trace 진단 sweep 결과=%s", outcome)
        except Exception:
            # Diagnostics must not stop or back off authority scheduling.
            LOG.exception("execution trace 진단 sweep 실패")

    @staticmethod
    def _checkpoint_digest_for_record(
        store: StepRecoveryStore, record: dict,
    ) -> str | None:
        """Bind a mutation to one bounded, store-validated checkpoint read."""
        try:
            stored, digest = store.load_with_digest(
                record["project_id"], record["step_id"],
            )
        except (KeyError, OSError, TypeError, ValueError, UnicodeError):
            return None
        expected = {**record, "version": 1}
        if digest is None or stored != expected:
            return None
        return digest

    @staticmethod
    def _save_checkpoint_if_current(
        store: StepRecoveryStore,
        value: dict,
        expected_digest: str | None,
    ) -> str | None:
        if expected_digest is None:
            return None
        encoded = store.encoded_checkpoint(value)
        if not store.save_if_digest(value, expected_digest):
            return None
        return hashlib.sha256(encoded).hexdigest()

    def _prepare_execute_cleanup_recovery(
        self,
        project: ProjectDetail,
        step: Step,
        record: dict,
        scheduling: SchedulingProjectDetail | None,
    ) -> dict | None:
        linux_store = getattr(getattr(self, "container_manager", None), "linux_supervisor_store", None)
        confirmed_cleanup = verified_cleanup_payload(
            record, "execute", linux_store, cleanup_payload(record.get("cleanup_observation")),
        )
        if confirmed_cleanup is None or record.get("cleanup_confirmed") is True:
            return record

        original_record = dict(record)
        expected_digest = self._checkpoint_digest_for_record(
            self.step_recovery, original_record,
        )
        if expected_digest is None:
            return None

        # Import verified helper proof regardless of current server liveness.
        # Proof alone never creates a synthetic terminal event or changes a
        # commit-owned phase.
        updates: dict[str, object] = {
            "cleanup_payload": confirmed_cleanup,
            "cleanup_event_key": record.get("cleanup_event_key") or uuid.uuid4().hex,
        }
        if any(record.get(key) != value for key, value in updates.items()):
            prepared = {**record, **updates}
            written_digest = self._save_checkpoint_if_current(
                self.step_recovery, prepared, expected_digest,
            )
            if written_digest is None:
                return None
            record = prepared
            expected_digest = written_digest
        if (
            record.get("cleanup_delivery_blocked") is True
            or record.get("runtime_delivery_blocked") is True
            or record.get("status") in {"cleanup_event_pending", "commit_pending"}
            or StepRecoveryStore.sdk_finish_marker(record)
        ):
            return record
        if record.get("status") == "runtime_event_pending":
            # Preserve transport backoff for an already-pending receipt.
            return record

        if record.get("runtime_terminal_recorded") is True:
            # Sequence 2 is always a later-tick event-only transition. Linux is
            # materialized only by its complete scanner; other platforms can be
            # frozen here without selecting a worker or provider.
            if is_linux_cleanup_payload(confirmed_cleanup):
                return record
            updates.update(
                status="cleanup_event_pending",
                retry_after=0,
                cleanup_event={
                    "runtime_seq": record["runtime_seq"] + 1,
                    "type": "cleanup_confirmed",
                    "payload": confirmed_cleanup,
                },
                cleanup_post_event_status=(
                    "done" if record.get("status") == "done" else "needs_attention"
                ),
            )
            prepared = {**record, **updates}
            if self._save_checkpoint_if_current(
                self.step_recovery, prepared, expected_digest,
            ) is None:
                return None
            return prepared

        record_generation = record.get("generation")
        reconciliation_generation_fenced = (
            scheduling is not None
            and scheduling.generation_map_complete
            and step.id in scheduling.reconciliation_required_step_ids
            and type(record_generation) is int
            and scheduling.step_generations.get(step.id) == record_generation + 1
        )
        ordinary_unclaimed_generation_current = (
            scheduling is not None
            and step.id in scheduling.authoritative_ordinary_step_generations
            and type(record_generation) is int
            and scheduling.authoritative_ordinary_step_generations.get(step.id)
            == record_generation
        )
        stopped_projection = project.project.status == "stopped"
        exact_non_runnable_projection = (
            step.worker is None
            and step.to is None
            and step.concluded_at is None
            and (stopped_projection or not step.abandoned)
            and (
                stopped_projection
                or reconciliation_generation_fenced
                or ordinary_unclaimed_generation_current
            )
        )
        if not exact_non_runnable_projection:
            return record

        try:
            identity = ExecuteIdentity.from_headers({
                "X-Rabbit-Execution-Id": record["execution_id"],
                "X-Rabbit-Project-Epoch": str(record["project_epoch"]),
                "X-Rabbit-Generation": str(record["generation"]),
                "X-Rabbit-Lease-Expires-At": record["lease_expires_at"],
            })
            observe = getattr(self.client, "get_execute_execution_state", None)
            if not callable(observe):
                return record
            observation = observe(project.project.id, step.id, identity)
        except (KeyError, TypeError, ValueError):
            return record
        state = observation.data if observation.ok and not observation.uncertain else None
        if (
            not isinstance(state, ExecuteExecutionState)
            or state.project_id != project.project.id
            or state.step_id != step.id
            or state.execution_id != identity.execution_id
            or state.project_epoch != identity.project_epoch
            or state.generation != identity.generation
            or not state.historical_non_runnable
            or (stopped_projection and state.project_status != "stopped")
        ):
            return record

        updates.update(
            status="runtime_event_pending",
            retry_after=0,
            runtime_event={
                "runtime_seq": record["runtime_seq"] + 1,
                "type": "runtime_terminal",
                "payload": {
                    "outcome": "lost",
                    "exit_code": None,
                    "reason": "runtime_observation_recovered_after_non_runnable_projection",
                },
            },
            post_event_status="needs_attention",
            runtime_event_outcome="failed",
            last_outcome="failed",
        )
        prepared = {**record, **updates}
        if self._save_checkpoint_if_current(
            self.step_recovery, prepared, expected_digest,
        ) is None:
            return None
        return prepared

    def _prepare_stopped_cleanup_recovery(
        self,
        project: ProjectDetail,
        record: dict,
    ) -> dict | None:
        """Compatibility seam for direct stopped-project recovery callers."""
        if self._checkpoint_digest_for_record(self.step_recovery, record) is None:
            return None
        step = next(
            (candidate for candidate in project.steps if candidate.id == record.get("step_id")),
            None,
        )
        if step is None:
            return record
        prepared = self._prepare_execute_cleanup_recovery(
            project, step, record, None,
        )
        if prepared is None:
            return None
        if self._checkpoint_digest_for_record(self.step_recovery, prepared) is None:
            return None
        if (
            project.project.status == "stopped"
            and prepared.get("runtime_terminal_recorded") is True
            and prepared.get("cleanup_confirmed") is not True
            and prepared.get("status") not in {"cleanup_event_pending", "commit_pending"}
            and is_linux_cleanup_payload(prepared.get("cleanup_payload"))
        ):
            expected_digest = self._checkpoint_digest_for_record(
                self.step_recovery, prepared,
            )
            transitioned = {
                **prepared,
                "status": "cleanup_event_pending",
                "retry_after": 0,
                "cleanup_event": {
                    "runtime_seq": prepared["runtime_seq"] + 1,
                    "type": "cleanup_confirmed",
                    "payload": prepared["cleanup_payload"],
                },
                "cleanup_post_event_status": (
                    "done" if prepared.get("status") == "done" else "needs_attention"
                ),
            }
            if self._save_checkpoint_if_current(
                self.step_recovery, transitioned, expected_digest,
            ):
                return transitioned
            return None
        return prepared

    def _try_dispatch_runtime_event(self, summary: ProjectSummary) -> bool:
        if getattr(self, "_shutdown_requested", False):
            return False
        if self._project_running_task_count(summary.id) >= self.config.runtime.max_project_workers:
            return False
        running_step_ids = self._project_running_execute_steps(summary.id)
        store = self.step_recovery
        inspect = getattr(store, "journaled_runtime_proof_for_project", None)
        journaled = {
            record["step_id"]: record for record in (inspect(summary.id) if callable(inspect) else ())
            if record["step_id"] not in running_step_ids
        }
        bound_steps: set[str] = set()
        if journaled:
            try:
                project = self.client.get_project_without_evidence(summary.id)
            except Exception:
                LOG.exception("runtime proof project read failed project=%s", summary.id)
                return False
            if project_instance(project.project) != project_instance(summary):
                return False
            bound_steps = {
                step.id for step in project.steps if step.id in journaled
                and journaled[step.id].get("instance") == [project.project.created_at, step.created_at]
            }
        if bound_steps:
            scheduling = None  # Never feed a proof-only read to scheduling or fresh admission.
        else:
            view = self._project_scheduling_view(summary)
            if view is None:
                return False
            project, scheduling, _metadata_available = view
        pending_steps: list[tuple[Step, bool, dict, str, float | int]] = []
        for step in project.steps:
            if step.id in running_step_ids or (bound_steps and step.id not in bound_steps):
                continue
            record = store.for_step(project, step)
            if record is None or (step.id in journaled and (
                step.id not in bound_steps or record != journaled[step.id]
            )):
                continue
            record = self._prepare_execute_cleanup_recovery(
                project, step, record, scheduling,
            )
            if record is None:
                continue
            expected_digest = self._checkpoint_digest_for_record(store, record)
            if expected_digest is None:
                continue
            if (
                record.get("status") in {"runtime_event_pending", "cleanup_event_pending"}
                and not (
                    record.get("status") == "cleanup_event_pending"
                    and (
                        record.get("cleanup_delivery_blocked") is True
                        or is_linux_cleanup_payload(record.get("cleanup_payload"))
                    )
                )
                and store.eligible(record)
            ):
                pending_steps.append((
                    step, False, record, expected_digest,
                    record.get("retry_after", 0),
                ))
                continue
            if not store.sdk_finish_marker_due(record):
                continue
            reason = sdk_finish_marker_project_reason(project, step, record)
            if reason is not None:
                store.save_if_digest({
                    **record,
                    "status": "needs_attention",
                    "reason": reason,
                    "retry_after": 0,
                }, expected_digest)
                continue
            pending_steps.append((
                step, True, record, expected_digest,
                record.get("retry_after", 0),
            ))
        if not pending_steps:
            return False
        pending_steps.sort(key=lambda item: (-item[0].priority, item[0].created_at))
        step, marker, record, expected_digest, admitted_due_at = pending_steps[0]
        linux_store = getattr(getattr(self, "container_manager", None), "linux_supervisor_store", None)
        try:
            args = (self.client, project.project.id, step.id, store)
            if marker:
                args += (project,)
            identity = ExecuteIdentity.from_headers({
                "X-Rabbit-Execution-Id": record["execution_id"],
                "X-Rabbit-Project-Epoch": str(record["project_epoch"]),
                "X-Rabbit-Generation": str(record["generation"]),
                "X-Rabbit-Lease-Expires-At": record["lease_expires_at"],
            })
            task_kwargs = {
                "expected_digest": expected_digest,
                "admitted_due_at": admitted_due_at,
            }
            if linux_store is not None:
                task_kwargs["linux_store"] = linux_store
            if getattr(self, "_shutdown_requested", False):
                return False
            future = self.executor.submit(
                run_runtime_event_task, *args, **task_kwargs,
            )
        except Exception:
            LOG.exception(
                "提交 runtime_terminal 恢复任务失败 项目=%s 步骤=%s",
                project.project.id,
                step.id,
            )
            return False
        self.futures[future] = RunningTask(
            project.project.id,
            "runtime_event",
            None,
            None,
            execution_identity=identity,
            step_id=step.id,
            intent_id=step.id,
        )
        self._clear_project_log_state(project.project.id)
        LOG.info("提交 runtime_terminal 恢复 项目=%s 步骤=%s", project.project.id, step.id)
        return True

    def _try_dispatch_project(self, summary: ProjectSummary) -> bool:
        # Scheduler-wide receipt, runtime event and cleanup passes remain separate.
        if summary.project_review_held or self._project_review_blocks(summary):
            return False
        container_name = self.container_manager.container_name(summary.id)
        if container_name in self._cleanup_pending:
            return False
        if self._project_running_task_count(summary.id) >= self.config.runtime.max_project_workers:
            return False

        view = self._project_scheduling_view(summary)
        if view is None or self._shutdown_requested:
            return False
        project, scheduling, metadata_available = view
        if project.project.status != "active":
            return False
        fresh_admission_available = True

        def fresh_claim_admitted(step_id: str) -> bool:
            return bool(
                fresh_admission_available
                and scheduling is not None
                and scheduling.ordinary_admission_complete
                and step_id in scheduling.authoritative_ordinary_step_generations
            )

        running_step_ids = self._project_running_execute_steps(summary.id)
        decision_store = getattr(self, "decision_recovery", None)
        decision_record = decision_store.for_project(project) if decision_store else None
        if decision_record and "context_capacity_report" in decision_record and decision_record["status"] != "done":
            return False  # Only the receipt/proof lane may run while the report is unresolved.

        def dispatch_decision_when_execute_idle(trigger: str) -> bool:
            if any(self._project_running_execute_tasks(summary.id)):
                return False
            return self._dispatch_decision(project, summary, trigger, record=decision_record)

        store = getattr(self, "step_recovery", None)
        quarantined_step_ids = set(
            scheduling.reconciliation_required_step_ids
            if scheduling is not None
            else summary.reconciliation_required_step_ids
        )
        reconciliation_sample_complete = (
            scheduling.reconciliation_sample_complete
            if scheduling is not None
            else summary.reconciliation_sample_complete
        )

        # Existing Execute authority continues before any fresh Decision or
        # Server display barrier; these paths do not create a new claim.
        if store is not None:
            recovery_steps = []
            for step in project.steps:
                if step.id in running_step_ids:
                    continue
                step_record = store.for_step(project, step)
                if step_record is None or step_record.get("status") not in {
                    "submit_pending", "summary_pending",
                } and not (
                    step_record.get("status") == "needs_attention"
                    and step_record.get("payload") is not None
                    and step_record.get("execution_id") is not None
                ):
                    continue
                step_record = self._normalize_execute_recovery_epoch(project, step, step_record)
                if step_record is None or not store.eligible(step_record):
                    continue
                if step_record["status"] == "submit_pending" and (
                    step.worker != step_record["worker"] or step.to is not None
                    or step.concluded_at is not None or step.abandoned or step.id in quarantined_step_ids
                ):
                    continue
                recovery_steps.append(step)
            if recovery_steps:
                recovery_steps.sort(key=lambda s: (-s.priority, s.created_at))
                return self._dispatch_execute(
                    project, None, recovery_steps[0], fresh_claim_allowed=False,
                )

        pending_decision = decision_record and decision_record.get("status") in {
            "claim_pending", "snapshot_pending", "running",
            "commit_pending", "release_pending", "authority_pending",
            "cleanup_event_pending",
        }
        # EXECUTIONS_ACTIVE guarantees there is no new claim to recover. Recheck
        # the ordinary queue policy before retrying that key on the next pass.
        waiting_for_executions = (
            pending_decision and decision_record.get("status") == "claim_pending"
            and decision_record.get("reason") == "executions_active"
        )
        if pending_decision and not waiting_for_executions:
            if self._project_has_running_decide(project.project.id):
                return False
            if decision_record.get("status") == "claim_pending" and not metadata_available:
                return False
            if decision_record.get("status") in {
                "commit_pending", "release_pending", "authority_pending",
                "cleanup_event_pending",
            }:
                return False  # The scheduler-wide receipt pass owns these states.
            if decision_store.eligible(decision_record):
                return dispatch_decision_when_execute_idle(decision_record.get("trigger", "recovery"))
            return False
        if decision_record and decision_record.get("status") == "needs_attention":
            if (
                decision_record.get("reason") == "prior_decision_cleanup_unconfirmed"
                and not decision_record.get("cleanup_delivery_blocked")
                and not self._project_has_running_decide(summary.id)
                and self._decision_cleanup_resolved(summary.id, decision_record)
                and decision_store.archive(summary.id, expected_record=decision_record)
            ):
                decision_record = None
            else:
                self._log_changed(
                    f"decision-recovery:{summary.id}", logging.ERROR,
                    "决策恢复需要人工检查 项目=%s 原因=%s",
                    summary.id, decision_record.get("reason"),
                )
                return False
        if (
            decision_record
            and decision_record.get("cleanup_payload") is not None
            and decision_record.get("cleanup_confirmed") is not True
        ):
            # The scheduler-wide receipt pass owns terminal publishable proof.
            # A running journal instead re-enters Decision authority recovery above.
            return False

        if (
            decision_record and (budget_failure := decision_record.get("context_budget_failure"))
            and (
                summary.created_at != project.project.created_at
                or (
                    summary.knowledge_revision <= decision_record["knowledge_revision"]
                    and summary.planning_revision <= decision_record["planning_revision"]
                    and _decision_budget_inputs_match(decision_record, project)
                )
            )
        ):
            # Release advances the event sequence, not required material.
            # Conversely, required material can change without advancing either graph revision.
            self._log_changed(
                f"decision-recovery:{summary.id}", logging.ERROR,
                "Decide context budget blocks dispatch project=%s: %s", summary.id, budget_failure,
            )
            return False

        if not metadata_available:
            return False

        decide_trigger = (
            scheduling.decision_trigger
            if scheduling is not None
            else self._decision_trigger(summary)
        )
        knowledge = getattr(self, "_decision_knowledge", {}).get(summary.id)
        if decide_trigger is not None:
            if self._project_has_running_decide(project.project.id):
                return False
            if project.project.decide is not None:
                return False
            reasons = decide_trigger.split(",")
            observed_hints = knowledge.hint_count if knowledge is not None else summary.hint_count
            hint_pending = len(project.hints) > observed_hints or (
                knowledge is not None
                and knowledge.hint_revision_upper_bound > knowledge.acknowledged_revision
            )
            if "initial" in reasons or "knowledge" not in reasons or hint_pending:
                return dispatch_decision_when_execute_idle(decide_trigger)

        if scheduling is not None:
            scheduling, fresh_admission_available = (
                self._extend_scheduling_admission(summary, scheduling)
            )

        def claimable_steps() -> list[Step]:
            return [
                s for s in project.steps
                if reconciliation_sample_complete
                and s.id not in quarantined_step_ids
                and fresh_claim_admitted(s.id)
                and s.to is None and s.worker is None
                and s.concluded_at is None
                and s.id not in running_step_ids
                and not s.abandoned
                and (store is None or self._step_ready(
                    project.project.id, s.id, project=project, step=s, require_available_worker=True,
                ))
            ]

        unclaimed_steps: list[Step] | None = None
        if decide_trigger is not None:
            unclaimed_steps = claimable_steps()
            execute_slots = self._available_execute_slots(summary.id) if unclaimed_steps else 0
            sufficient = execute_slots > 0 and (
                len(unclaimed_steps) >= execute_slots + DECIDE_READY_STEP_MARGIN
            )
            if not sufficient:
                return dispatch_decision_when_execute_idle(decide_trigger)
            scope = f"project:{summary.id}:decision_queue_policy"
            if (
                knowledge is not None and knowledge.pending_since is not None
                and time.monotonic() - knowledge.pending_since >= DECIDE_MAX_KNOWLEDGE_WAIT_SECONDS
            ):
                dispatched = dispatch_decision_when_execute_idle(decide_trigger)
                if dispatched:
                    self._log_changed(
                        scope, logging.INFO,
                        "Decide forced: max staleness project=%s max_wait_seconds=%s",
                        summary.id, DECIDE_MAX_KNOWLEDGE_WAIT_SECONDS,
                    )
                return dispatched
            self._log_changed(
                scope, logging.INFO,
                "Decide deferred: sufficient ready work project=%s", summary.id,
            )

        claim_receipt_replay_available = bool(
            scheduling is not None
            and scheduling.claim_receipt_replay_supported
            and callable(getattr(self.client, "replay_step_claim_receipt", None))
        )
        deferred_receipt_reasons = {
            "claim_receipt_not_committed",
            "claim_receipt_replay_unsupported",
        }

        # A claim_pending journal precedes the request and therefore proves no
        # Execute identity. Replay it only after both Decision barriers clear.
        deferred_receipt_steps: list[Step] = []
        if store is not None:
            deferred_receipt_steps = [
                step for step in project.steps
                if reconciliation_sample_complete
                and step.id not in quarantined_step_ids
                and step.id not in running_step_ids
                and step.to is None
                and step.concluded_at is None
                and not step.abandoned
                and (step_record := store.for_step(project, step)) is not None
                and step_record.get("status") == "claim_pending"
                and step_record.get("reason") in deferred_receipt_reasons
                and not fresh_claim_admitted(step.id)
                and claim_receipt_replay_available
                and (
                    step_record.get("claim_project_epoch") is None
                    or (
                        type(step_record.get("claim_project_epoch")) is int
                        and step_record["claim_project_epoch"]
                            == project.project.project_epoch
                    )
                )
                and store.eligible(step_record)
            ]
            pending_steps = [
                step for step in project.steps
                if reconciliation_sample_complete
                and step.id not in quarantined_step_ids
                and step.id not in running_step_ids
                and step.to is None
                and step.concluded_at is None
                and not step.abandoned
                and (step_record := store.for_step(project, step)) is not None
                and step_record.get("status") == "claim_pending"
                and (
                    fresh_claim_admitted(step.id)
                    or (
                        claim_receipt_replay_available
                        and step_record.get("reason") != PROJECT_REVIEW_REQUIRED
                        and step_record.get("reason") not in deferred_receipt_reasons
                        and (
                            step_record.get("claim_project_epoch") is None
                            or (
                                type(step_record.get("claim_project_epoch")) is int
                                and step_record["claim_project_epoch"]
                                    == project.project.project_epoch
                            )
                        )
                    )
                )
                and store.eligible(step_record)
            ]
            if pending_steps:
                if project.project.decide is not None or self._project_has_running_decide(summary.id):
                    return False
                for step in sorted(pending_steps, key=lambda s: (-s.priority, s.created_at, s.id)):
                    record = store.for_step(project, step)
                    if record is None or record.get("status") != "claim_pending":
                        continue
                    if record.get("execution_id") is not None:
                        record.update(
                            status="needs_attention",
                            reason="claim_pending_has_execution_identity",
                            retry_after=0,
                        )
                        store.save(record)
                        return False
                    if not self._claim_pending_worker_available(summary.id, record):
                        continue
                    return self._dispatch_execute(
                        project, None, step, fresh_claim_allowed=fresh_claim_admitted(step.id),
                    )

        # Unclaimed steps → Execute. Both the server display and an unreaped
        # local Decide future are admission barriers for a new claim.
        if unclaimed_steps is None:
            unclaimed_steps = claimable_steps()
        if unclaimed_steps:
            if project.project.decide is not None or self._project_has_running_decide(summary.id):
                return False
            # Sort by priority (desc) then created_at (asc)
            unclaimed_steps.sort(key=lambda s: (-s.priority, s.created_at, s.id))
            return self._dispatch_execute(
                project, None, unclaimed_steps[0], fresh_claim_allowed=True,
            )

        if deferred_receipt_steps:
            if project.project.decide is not None or self._project_has_running_decide(summary.id):
                return False
            for step in sorted(deferred_receipt_steps, key=lambda s: (-s.priority, s.created_at, s.id)):
                record = store.for_step(project, step)
                if record is None or record.get("status") != "claim_pending":
                    continue
                if record.get("execution_id") is not None:
                    record.update(
                        status="needs_attention",
                        reason="claim_pending_has_execution_identity",
                        retry_after=0,
                    )
                    store.save(record)
                    return False
                if self._claim_pending_worker_available(summary.id, record):
                    return self._dispatch_execute(project, None, step, fresh_claim_allowed=False)

        return False

    # ── Decide dispatch ────────────────────────────────────────────────

    def _decision_cleanup_resolved(self, project_id: str, record: dict) -> bool:
        try:
            identity = self.decision_recovery.identity(record)
            result = self.client.get_decision_state(project_id, identity)
        except (AttributeError, KeyError, TypeError, ValueError, ProtocolError, requests.RequestException):
            return False
        if not isinstance(result, ApiResult) or result.status_code != 200 or not result.ok:
            return False
        state = result.data
        if not (
            isinstance(state, DecisionState)
            and state.project_id == project_id
            and state.execution_id == identity.execution_id
            and state.owner_actor == "service:dispatcher"
            and state.project_epoch == identity.project_epoch
            and state.generation == identity.generation
            and not state.current
            and state.status in {"succeeded", "failed", "rejected", "cancelled", "expired", "uncertain"}
        ):
            return False
        if state.cleanup_resolution in {"host_reboot_attestation", "process_absence_attestation"}:
            return state.status != "uncertain"
        if (
            state.cleanup_resolution != "trusted_supervisor"
            or record.get("status") != "needs_attention"
            or record.get("reason") != "prior_decision_cleanup_unconfirmed"
            or record.get("cleanup_confirmed") is not True
        ):
            return False
        payload = record.get("cleanup_payload")
        linux_store = getattr(self.container_manager, "linux_supervisor_store", None)
        return is_linux_cleanup_payload(payload) and verified_cleanup_payload(
            record, "decide", linux_store, payload,
        ) is not None

    def _dispatch_decision(
        self,
        project: ProjectDetail,
        summary: ProjectSummary,
        trigger: str,
        *,
        record: dict | None = None,
    ) -> bool:
        if (
            self._shutdown_requested or summary.project_review_held or self._project_review_blocks(project.project)
            or record is not None and "shadow_review_pin" in record
        ):
            return False
        store = self.decision_recovery
        if (
            record
            and record.get("status") != "running"
            and record.get("cleanup_payload") is not None
            and record.get("cleanup_confirmed") is not True
        ):
            return False
        if record is not None and record.get("status") == "done":
            linux_store = getattr(self.container_manager, "linux_supervisor_store", None)
            if (
                self.config.runtime.execution == "local"
                and prior_decision_cleanup_unconfirmed(record, linux_store)
                and not self._decision_cleanup_resolved(project.project.id, record)
            ):
                self._log_changed(
                    f"project:{project.project.id}:decision_cleanup", logging.WARNING,
                    "Decision cleanup unconfirmed; dispatch blocked project=%s", project.project.id,
                )
                return False
            observation = record.get("cleanup_observation")
            if (
                self.config.runtime.execution == "local"
                and observation
                and observation.get("process_count")
                and not decision_cleanup_verification_available(linux_store)
            ):
                self._log_changed(
                    f"project:{project.project.id}:decision_cleanup_unverifiable",
                    logging.WARNING,
                    "Decision cleanup cannot be verified on this platform; allowing dispatch project=%s",
                    project.project.id,
                )
            if not store.archive(project.project.id):
                return False
            record = None
        preferred = record.get("worker") if record else None
        selection = self._select_worker(
            project.project.id, "decide", preferred_worker=preferred,
        )
        live_worker = selection.worker
        if live_worker is None:
            if (
                record is not None
                and preferred is not None
                and f"{preferred}(invalid-config)" in selection.blocked_unhealthy
            ):
                record.update(
                    status="needs_attention",
                    reason="worker_identity_changed",
                    retry_after=0,
                )
                store.save(record)
            return False
        try:
            worker = live_worker.model_copy(deep=True)
            current_worker_identity = worker_identity(worker)
        except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
            LOG.error(
                "拒绝无效 Decision worker 配置 worker=%s",
                getattr(live_worker, "name", "<unknown>"),
            )
            if record is not None:
                record.update(
                    status="needs_attention",
                    reason="worker_identity_changed",
                    retry_after=0,
                )
                store.save(record)
            return False
        try:
            resolved_local_command = self._frozen_local_pi_command(worker)
        except RuntimeError as exc:
            LOG.error("拒绝未探测的本地 Pi Decision worker=%s error=%s", worker.name, exc)
            return False
        if record and record.get("worker_identity") != current_worker_identity:
            record.update(status="needs_attention", reason="worker_identity_changed")
            store.save(record)
            return False
        if record is None:
            record = store.new_record(
                project.project, worker, trigger, current_worker_identity,
            )
            store.save(record)  # All three logical command keys precede HTTP.

        status = record["status"]
        if status == "claim_pending":
            if not store.eligible(record):
                return False
            record.update(
                claim_attempts=record.get("claim_attempts", 0) + 1,
                retry_after=0,
            )
            store.save(record)
            if self._shutdown_requested or self._project_review_blocks(project.project):
                return False
            review = getattr(self, "_project_review", None)
            instance = project_instance(project.project)
            recheck_at = review.recheck_deadline(instance) if review is not None else None
            claim = self.client.claim_decision(
                project.project.id,
                worker.name,
                record["trigger"],
                record["claim_key"],
            )
            if (refusal := self._record_project_review_refusal(instance, claim)) is not None:
                self._record_claim_review_denial(record, refusal, uncertain=claim.uncertain)
                store.save(record)
                return False
            if not claim.ok:
                detail = claim.data.get("detail") if isinstance(claim.data, dict) else None
                projection_error = _project_evidence_projection_unavailable(
                    claim.status_code, claim.data, project.project.id
                )
                if (
                    claim.status_code == 409 and isinstance(detail, dict)
                    and detail.get("code") == "EXECUTIONS_ACTIVE"
                ):
                    record.update(status="claim_pending", reason="executions_active", retry_after=0)
                elif projection_error is not None:
                    record.update(
                        status="claim_pending",
                        reason=f"claim_projection_unavailable:{projection_error.code}",
                        retry_after=time.time() + min(
                            60, 2 ** min(record["claim_attempts"], 5)
                        ),
                    )
                elif claim.status_code == 0 or claim.uncertain or claim.status_code >= 500:
                    record.update(
                        status="claim_pending",
                        reason="claim_outcome_uncertain",
                        retry_after=time.time() + min(
                            60, 2 ** min(record["claim_attempts"], 5)
                        ),
                    )
                else:
                    record.update(
                        status="needs_attention",
                        reason=f"claim_rejected:{claim.status_code}",
                        retry_after=0,
                    )
                store.save(record)
                return False
            if not isinstance(claim.data, DecisionClaim):
                record.update(status="claim_pending", reason="claim_identity_unreadable")
                store.save(record)
                return False
            identity = claim.data.identity
            previous_execution = record.get("execution_id")
            if previous_execution is not None and not all(
                record.get(field) == getattr(identity, field)
                for field in ("execution_id", "project_epoch", "generation")
            ):
                self.client.release_decision(
                    project.project.id, worker.name, identity, record["release_key"],
                )
                record.update(status="needs_attention", reason="decision_identity_changed")
                store.save(record)
                return False
            if (
                recheck_at is not None and project_instance(claim.data.project) == instance
                and claim.headers.get("X-Rabbit-Receipt-Replayed") == "false"
            ):
                review.confirm_recheck(instance, recheck_at)
            record.update(
                status="snapshot_pending",
                execution_id=identity.execution_id,
                project_epoch=identity.project_epoch,
                generation=identity.generation,
                lease_expires_at=identity.lease_expires_at,
                knowledge_revision=identity.knowledge_revision,
                planning_revision=identity.planning_revision,
                event_seq=identity.event_seq,
                snapshot_sha256=identity.snapshot_sha256,
                reason="",
                retry_after=0,
            )
            store.save(record)
            status = "snapshot_pending"

        # A present legacy snapshot is a checkpoint, not an optional cache.  Validate
        # it before renewing authority so malformed evidence cannot keep a claim alive
        # or reach the v2 upgrade's encode step.
        if status == "snapshot_pending" and record.get("version") == 1:
            try:
                store.validate_legacy_snapshot_pending(record)
            except Exception:
                LOG.exception(
                    "旧版 Decision snapshot checkpoint 无效 项目=%s",
                    project.project.id,
                )
                return False

        identity = store.identity(record)

        def warn_required_prefix(prefix: DecisionRequiredPrefix) -> None:
            if prefix.utf8_bytes >= _REQUIRED_CONTEXT_WARNING_UTF8_BYTES:
                LOG.warning(
                    "Decision context capacity warning project=%s source=dispatcher execution=%s snapshot_sha256=%s "
                    "required_utf8_bytes=%d warning_utf8_bytes=%d component_counts=%s",
                    project.project.id, identity.execution_id, identity.snapshot_sha256,
                    prefix.utf8_bytes, _REQUIRED_CONTEXT_WARNING_UTF8_BYTES, prefix.component_counts,
                )

        if status == "running" and record.get("version") == 2:
            snapshot_bytes = record["snapshot_json"].encode("utf-8")
            try:
                context_pin = derive_decision_context_pin(
                    snapshot_bytes,
                    identity,
                    project_id=project.project.id,
                    project_created_at=record["project_instance"][0],
                    policy=record["context_policy"],
                    on_required_prefix=warn_required_prefix,
                )
            except Exception as exc:
                detail = str(exc) if isinstance(exc, DecisionContextBudgetError) else type(exc).__name__
                _quarantine_decision_context(
                    store,
                    record,
                    reason=f"context_rebuild_failed:{detail}",
                )
                return False
            if not context_pin.matches(
                record.get("context_policy"), record.get("context_sha256")
            ):
                _quarantine_decision_context(
                    store,
                    record,
                    reason="decision_context_pin_mismatch",
                )
                return False

        if status in {"snapshot_pending", "running"}:
            state_result = self.client.get_decision_state(project.project.id, identity)
            if not state_result.ok:
                attempts = record.get("authority_attempts", 0) + 1
                quarantine = attempts >= 3
                context = record["status"]
                record.update(
                    status="authority_pending" if quarantine else context,
                    authority_attempts=attempts,
                    reason=f"authority_state_unresolved:{state_result.status_code}",
                    retry_after=time.time() + min(60, 2 ** min(attempts, 6)),
                )
                if quarantine:
                    record.update(
                        authority_mode="state_recheck", authority_context=context,
                    )
                store.save(record)
                return False
            state = state_result.data
            if state.status not in {"claimed", "running"} and not state.current:
                record.update(
                    status="done",
                    reason=f"authority_terminal:{state.status}",
                    retry_after=0,
                )
                store.save(record)
                return False
            if not state.current or state.status not in {"claimed", "running"}:
                attempts = record.get("authority_attempts", 0) + 1
                quarantine = attempts >= 3
                context = record["status"]
                record.update(
                    status="authority_pending" if quarantine else context,
                    authority_attempts=attempts,
                    reason=f"authority_nonterminal:{state.status}:{str(state.current).lower()}",
                    retry_after=time.time() + min(60, 2 ** min(attempts, 6)),
                )
                if quarantine:
                    record.update(
                        authority_mode="state_recheck", authority_context=context,
                    )
                store.save(record)
                return False
            if self._project_review_blocks(project.project):
                return False
            try:
                heartbeat = self.client.heartbeat_decision(
                    project.project.id, worker.name, identity,
                )
            except Exception as exc:
                persist_decision_admission_failure(
                    store, record, reason=f"authority_heartbeat_exception:{type(exc).__name__}",
                )
                return False
            if not heartbeat.ok:
                self._record_project_review_refusal(project_instance(project.project), heartbeat)
                persist_decision_admission_failure(
                    store, record, reason=f"authority_heartbeat_unresolved:{heartbeat.status_code}",
                    heartbeat=heartbeat,
                )
                return False
            try:
                refreshed = DecisionIdentity.from_headers(heartbeat.headers)
                if not refreshed.same_fence(identity):
                    raise ValueError("heartbeat changed Decision fence")
            except ValueError:
                record.update(
                    status="needs_attention",
                    reason="authority_heartbeat_malformed",
                    retry_after=0,
                )
                store.save(record)
                return False
            identity = refreshed
            record.update(lease_expires_at=identity.lease_expires_at, retry_after=0)
            store.save(record)

            if record.get("version") == 1 and record["status"] == "running":
                record.update(
                    status="release_pending",
                    release_outcome="snapshot_rejected",
                    reason="legacy_context_unpinned",
                    retry_after=0,
                )
                store.save(record)
                return False

        status = record["status"]
        if status == "snapshot_pending":
            if "snapshot_json" in record:
                snapshot_bytes = record["snapshot_json"].encode("utf-8")
                if record.get("version") == 1:
                    record.update(version=2, reason="", retry_after=0)
                    try:
                        store.save(record)
                    except Exception:
                        LOG.exception(
                            "升级 Decision snapshot checkpoint 失败 项目=%s",
                            project.project.id,
                        )
                        return False
            else:
                try:
                    snapshot_bytes = self.client.get_decision_snapshot(
                        project.project.id, identity,
                    )
                except ProtocolError as exc:
                    if exc.status_code == 0 or exc.status_code >= 500:
                        record.update(
                            status="snapshot_pending",
                            reason="snapshot_outcome_uncertain",
                            retry_after=time.time() + 2,
                        )
                    else:
                        record.update(
                            status="release_pending",
                            release_outcome="snapshot_rejected",
                            reason=f"snapshot_rejected:{exc.status_code}",
                            retry_after=0,
                        )
                    store.save(record)
                    return False

                record.update(
                    version=2,
                    status="snapshot_pending",
                    snapshot_json=snapshot_bytes.decode("utf-8"),
                    reason="",
                    retry_after=0,
                )
                try:
                    store.save(record)
                except Exception:
                    LOG.exception(
                        "保存 Decision snapshot checkpoint 失败 项目=%s",
                        project.project.id,
                    )
                    return False

            try:
                context_pin = derive_decision_context_pin(
                    snapshot_bytes,
                    identity,
                    project_id=project.project.id,
                    project_created_at=record["project_instance"][0],
                    policy=SELECTED_DECISION_CONTEXT_POLICY,
                    on_required_prefix=warn_required_prefix,
                )
            except Exception as exc:
                detail = str(exc) if isinstance(exc, DecisionContextBudgetError) else type(exc).__name__
                if isinstance(exc, DecisionContextBudgetError):
                    record["context_budget_failure"] = detail
                    record["context_budget_inputs_sha256"] = decision_context_budget_inputs_sha256(
                        ProjectDetail.model_validate_json(snapshot_bytes, strict=True),
                    )
                    if (measurement := exc.measurement) is not None:
                        LOG.warning(
                            "Decision context capacity refusal project=%s execution=%s snapshot_sha256=%s "
                            "component=%s observed_value=%d unit=%s limit=%d is_lower_bound=%s item_count=%s",
                            project.project.id, identity.execution_id, identity.snapshot_sha256, measurement.component,
                            measurement.observed_value, measurement.unit, measurement.limit,
                            measurement.is_lower_bound, measurement.item_count,
                        )
                        record["context_capacity_report"] = DecisionCapacityReport(
                            snapshot_sha256=identity.snapshot_sha256, measurement=measurement,
                        ).model_dump(mode="json")
                    else:
                        LOG.warning("Decide context does not fit project=%s: %s", project.project.id, detail)
                record.update(
                    version=2,
                    status="release_pending",
                    release_outcome="snapshot_rejected",
                    reason=f"snapshot_rejected:{detail}",
                    retry_after=0,
                )
                store.save(record)
                return False

            record.update(
                version=2,
                status="running",
                context_policy=context_pin.policy,
                context_sha256=context_pin.sha256,
                reason="",
                retry_after=0,
            )
            try:
                store.save(record)
            except Exception:
                LOG.exception(
                    "保存 DecisionContext pin 失败 项目=%s", project.project.id,
                )
                return False
        elif status == "running":
            if record.get("version") != 2:
                return False
        else:
            return False

        if self._shutdown_requested or self._project_review_blocks(project.project):
            return False
        cancellation = self._task_cancellation(project.project)
        try:
            future = self.executor.submit(
                run_decide_task,
                self.config,
                self.client,
                self.container_manager,
                project.project.id,
                worker,
                identity,
                record["release_key"],
                record["commit_key"],
                cancellation,
                store,
                resolved_local_command,
            )
        except Exception:
            LOG.exception("提交决策任务失败 项目=%s", project.project.id)
            if record.get("status") == "commit_pending":
                record.update(
                    status="needs_attention",
                    reason="executor_submit_failed_after_commit_pending",
                    retry_after=0,
                )
            else:
                record.update(
                    status="release_pending",
                    release_outcome="executor_submit_failed",
                    reason="executor_submit_failed",
                    retry_after=0,
                )
            store.save(record)
            return False
        self.futures[future] = RunningTask(
            project.project.id,
            "decide",
            worker.name,
            cancellation,
            execution_identity=identity,
            release_key=record["release_key"],
        )
        self.runtime_project_ids.add(project.project.id)
        self._clear_project_log_state(project.project.id)
        LOG.info(
            "派发决策 项目=%s 工人=%s 触发=%s 恢复状态=%s",
            project.project.id, worker.name, record["trigger"], status,
        )
        return True

    def _project_has_running_decide(self, project_id: str) -> bool:
        return any(
            task.project_id == project_id and task.task_type in {"decide", "decision_receipt"}
            for task in self.futures.values()
        )

    def _observe_decision_knowledge(self, summaries: list[ProjectSummary]) -> None:
        previous = getattr(self, "_decision_knowledge", {})
        observations: dict[str, DecisionKnowledgeObservation] = {}
        now = time.monotonic()
        for summary in summaries:
            last = previous.get(summary.id)
            if last is not None and last.created_at != summary.created_at:
                last = None
            acknowledged = summary.acknowledged_knowledge_revision
            observed = max(summary.knowledge_revision, last.observed_revision if last is not None else 0)
            pending_since = None
            hint_revision_upper_bound = 0
            if observed > acknowledged:
                # A partial acknowledgement leaves the previously observed gap open.
                if last is not None and acknowledged < last.observed_revision:
                    pending_since = last.pending_since
                if pending_since is None:
                    pending_since = now
                    self._clear_log_state(f"project:{summary.id}:decision_queue_policy")
                if last is not None:
                    hint_revision_upper_bound = last.hint_revision_upper_bound
                    # Hints are append-only, but their revisions are not exposed.
                    # Acknowledge the observed tip before dropping hint priority.
                    if summary.hint_count > last.hint_count:
                        hint_revision_upper_bound = observed
            else:
                self._clear_log_state(f"project:{summary.id}:decision_queue_policy")
            observations[summary.id] = DecisionKnowledgeObservation(
                summary.created_at, acknowledged, observed, pending_since,
                summary.hint_count, hint_revision_upper_bound,
            )
        for project_id in previous.keys() - observations.keys():
            self._clear_log_state(f"project:{project_id}:decision_queue_policy")
        self._decision_knowledge = observations

    @staticmethod
    def _decision_trigger(summary: ProjectSummary) -> str | None:
        triggers: list[str] = []
        if summary.decide_generation == 0:
            triggers.append("initial")
        if summary.knowledge_revision > summary.acknowledged_knowledge_revision:
            triggers.append("knowledge")
        if (
            summary.event_seq > summary.acknowledged_decision_event_seq
            and summary.decision_event_pending
        ):
            triggers.append("event")
        return ",".join(triggers) if triggers else None

    # ── Execute dispatch ───────────────────────────────────────────────

    def _dispatch_execute_commit_replay(
        self, project_id: str, step_id: str, record: dict,
    ) -> bool:
        try:
            identity = ExecuteIdentity(
                execution_id=record["execution_id"],
                project_epoch=record["project_epoch"],
                generation=record["generation"],
                lease_expires_at=record["lease_expires_at"],
            )
            if getattr(self, "_shutdown_requested", False):
                return False
            future = self.executor.submit(
                run_execute_commit_replay,
                self.client,
                project_id,
                step_id,
                self.step_recovery,
                identity,
            )
        except (KeyError, TypeError, ValueError):
            record.update(status="needs_attention", reason="recovery_authority_incomplete")
            self.step_recovery.save(record)
            return False
        self.futures[future] = RunningTask(
            project_id,
            "execute_commit_replay",
            None,
            None,
            execution_identity=identity,
            step_id=step_id,
            intent_id=step_id,
        )
        self._clear_project_log_state(project_id)
        return True

    def _replay_execute_claim_receipt(
        self,
        replay_claim: Callable[..., ApiResult],
        record: dict,
        checkpoint_digest: str,
        *,
        expected_identity: ExecuteIdentity | None = None,
    ) -> ApiResult | None:
        args = (
            record["project_id"], record["step_id"], record["worker"], record["submission_key"],
        )
        expected_epoch = record["claim_project_epoch"]

        def defer_read() -> None:
            self.step_recovery.save_if_digest({
                **record, "retry_after": time.time() + max(2, self.config.runtime.interval + 1),
            }, checkpoint_digest)

        try:
            receipt = replay_claim(*args, expected_project_epoch=expected_epoch)
            detail = receipt.data.get("detail") if isinstance(receipt.data, dict) else None
            legacy = (
                receipt.status_code == 409 and not receipt.uncertain
                and isinstance(detail, dict) and detail.get("code") == "IDEMPOTENCY_CONFLICT"
            )
            if legacy:
                # The old request hash omitted the epoch. Retry only the receipt read.
                receipt = replay_claim(*args)
        except (requests.RequestException, ConnectionError, TimeoutError):
            defer_read()
            return None

        if self._record_project_review_refusal((record["project_id"], record["instance"][0]), receipt):
            self.step_recovery.save_if_digest({
                **record, "status": "needs_attention", "reason": PROJECT_REVIEW_REQUIRED, "retry_after": 0,
            }, checkpoint_digest)
            return None
        if (
            receipt.uncertain or receipt.status_code in {0, 408, 425, 429} or receipt.status_code >= 500
            or 300 <= receipt.status_code < 400
            or receipt.ok and (
                receipt.status_code != 200 or receipt.headers.get("X-Rabbit-Receipt-Replayed") != "true"
            )
        ):
            defer_read()
            return None
        if receipt.ok:
            try:
                identity = ExecuteIdentity.from_headers(receipt.headers)
                step = Step.model_validate(receipt.data, strict=True)
            except ValueError:
                defer_read()
                return None
            if (
                identity.project_epoch == expected_epoch
                and (expected_identity is None or identity == expected_identity)
                and step.id == record["step_id"] and step.worker == record["worker"]
            ):
                return receipt
        elif not 400 <= receipt.status_code < 500:
            defer_read()
            return None
        elif not legacy and expected_identity is None:
            # A claim_pending journal has not accepted an execution yet. Its
            # caller still distinguishes a missing receipt from a rejected one.
            return receipt
        self.step_recovery.save_if_digest({
            **record, "status": "needs_attention", "retry_after": 0,
            "reason": "legacy_claim_receipt_mismatch" if legacy else "claim_receipt_mismatch",
        }, checkpoint_digest)
        return None

    def _dispatch_execute(
        self,
        project: ProjectDetail,
        export_yaml: str | None,
        step: Step,
        *,
        fresh_claim_allowed: bool,
    ) -> bool:
        if self._shutdown_requested or self._project_review_blocks(project.project):
            return False
        store = getattr(self, "step_recovery", None)
        record = store.for_step(project, step) if store else None
        if store:
            record = self._normalize_execute_recovery_epoch(project, step, record)
            if record and record.get("reason") == "checkpoint_changed_during_normalization":
                return False
            if record is None and not fresh_claim_allowed:
                return False
            if not self._step_ready(
                project.project.id, step.id, project=project, step=step,
            ):
                return False
        preferred = record.get("worker") if record else None
        selection = self._select_worker(project.project.id, "execute", preferred_worker=preferred)
        live_worker = selection.worker
        if live_worker is None:
            if (
                record is not None
                and preferred is not None
                and f"{preferred}(invalid-config)" in selection.blocked_unhealthy
            ):
                record.update(
                    status="needs_attention",
                    reason="worker_identity_changed",
                    retry_after=0,
                )
                store.save(record)
            return False
        try:
            worker = live_worker.model_copy(deep=True)
            current_worker_identity = worker_identity(worker)
        except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
            LOG.error(
                "拒绝无效 Execute worker 配置 worker=%s",
                getattr(live_worker, "name", "<unknown>"),
            )
            return False
        try:
            resolved_local_command = self._frozen_local_pi_command(worker)
        except RuntimeError as exc:
            LOG.error("拒绝未探测的本地 Pi Execute worker=%s error=%s", worker.name, exc)
            return False
        if record and record.get("worker_identity") != current_worker_identity:
            record.update(status="needs_attention", reason="worker_identity_changed")
            store.save(record)
            LOG.error("步骤恢复需要检查：原工人配置已改变 项目=%s 步骤=%s", project.project.id, step.id)
            return False

        if record and record.get("status") in {"submit_pending", "summary_pending", "commit_pending"}:
            lease_expires_at = record.get("lease_expires_at")
            release_key = record.get("release_key")
            if not isinstance(lease_expires_at, str) or not lease_expires_at or not release_key:
                record.update(status="needs_attention", reason="recovery_authority_incomplete")
                store.save(record)
                return False
            identity = ExecuteIdentity(
                execution_id=record["execution_id"],
                project_epoch=record["project_epoch"],
                generation=record["generation"],
                lease_expires_at=lease_expires_at,
            )
            if self._shutdown_requested:
                return False
            expected_submit_digest = None
            if record["status"] == "submit_pending":
                # Receipt-only replay binds the original key to a still-current
                # execution. It cannot create a replacement claim.
                replay_claim = getattr(self.client, "replay_step_claim_receipt", None)
                if not callable(replay_claim):
                    return False
                expected_submit_digest = self._checkpoint_digest_for_record(store, record)
                if expected_submit_digest is None:
                    return False
                receipt = self._replay_execute_claim_receipt(
                    replay_claim, record, expected_submit_digest, expected_identity=identity,
                )
                if receipt is None or self._checkpoint_digest_for_record(store, record) != expected_submit_digest:
                    return False
            try:
                if self._shutdown_requested or self._project_review_blocks(project.project):
                    return False
                tool_recovery_path = self._tool_recovery_path(identity, worker)
                if self._shutdown_requested or self._project_review_blocks(project.project):
                    return False
                cancellation = self._task_cancellation(project.project)
                future = self.executor.submit(
                    run_execute_task, self.config, self.client, self.container_manager,
                    project, record["graph_yaml"], step, worker, identity, release_key,
                    record["commit_key"], cancellation,
                    recovery_store=store,
                    tool_recovery_path=tool_recovery_path,
                    resolved_local_command=resolved_local_command,
                    expected_submit_digest=expected_submit_digest,
                )
            except Exception:
                LOG.exception("提交执行恢复任务失败 项目=%s 步骤=%s", project.project.id, step.id)
                record.update(status="needs_attention", reason="recovery_submit_failed")
                if expected_submit_digest is None:
                    store.save(record)
                else:
                    store.save_if_digest(record, expected_submit_digest)
                return False
            self.futures[future] = RunningTask(
                project.project.id,
                "execute",
                worker.name,
                cancellation,
                execution_identity=identity,
                release_key=release_key,
                step_id=step.id,
                intent_id=step.id,
            )
            self.runtime_project_ids.add(project.project.id)
            self._clear_project_log_state(project.project.id)
            LOG.info("恢复执行提交 项目=%s 步骤=%s 工人=%s", project.project.id, step.id, worker.name)
            return True

        if (
            not fresh_claim_allowed
            and (
                record is None or record.get("status") != "claim_pending"
                or record.get("reason") == PROJECT_REVIEW_REQUIRED
            )
        ):
            return False

        if record is None or record.get("status") != "claim_pending":
            # Only a selected worker needs a graph; receipt recovery uses its frozen copy.
            if export_yaml is None:
                export_yaml = self.client.export_project(project.project.id)
            record = {
                **(record or {}),
                "project_id": project.project.id,
                "step_id": step.id,
                "status": "claim_pending",
                "instance": [project.project.created_at, step.created_at],
                "worker": worker.name,
                "worker_identity": current_worker_identity,
                "submission_key": uuid.uuid4().hex,
                "claim_project_epoch": project.project.project_epoch,
                "release_key": uuid.uuid4().hex,
                "commit_key": (record or {}).get("commit_key", uuid.uuid4().hex),
                "runtime_seq": (record or {}).get("runtime_seq", 0),
                "runtime_terminal_recorded": (
                    record["runtime_terminal_recorded"] if record else False
                ),
                "runtime_terminal_key": (record or {}).get(
                    "runtime_terminal_key", uuid.uuid4().hex
                ),
                "cleanup_confirmed": (record or {}).get("cleanup_confirmed", False),
                "cleanup_event_key": (record or {}).get(
                    "cleanup_event_key", uuid.uuid4().hex
                ),
                "claim_attempts": 0,
                "session": (record or {}).get("session"),
                "graph_yaml": (record or {}).get("graph_yaml", export_yaml),
                "summary_attempts": (record or {}).get("summary_attempts", 0),
                "commit_attempts": (record or {}).get("commit_attempts", 0),
                "created_at": (record or {}).get("created_at", time.time()),
                "retry_after": 0,
            }
            if store:
                store.save(record)  # Claim authority and key are durable before HTTP send.

        record.update(
            claim_attempts=record.get("claim_attempts", 0) + 1,
            last_claim_attempt=time.time(),
            retry_after=0,
        )
        if store:
            store.save(record)
        self._clear_log_state(f"project:{project.project.id}:worker:execute")
        if self._shutdown_requested or self._project_review_blocks(project.project):
            return False
        receipt_digest = None
        review = getattr(self, "_project_review", None)
        instance = project_instance(project.project)
        recheck_at = review.recheck_deadline(instance) if review is not None and fresh_claim_allowed else None
        if fresh_claim_allowed:
            claim = self.client.claim_step(
                project.project.id,
                step.id,
                worker.name,
                record["submission_key"],
                expected_project_epoch=record["claim_project_epoch"],
            )
        else:
            replay_claim = getattr(
                self.client, "replay_step_claim_receipt", None,
            )
            if not callable(replay_claim):
                record.update(
                    status="claim_pending",
                    reason="claim_receipt_replay_unavailable",
                    retry_after=time.time()
                    + max(2, self.config.runtime.interval + 1),
                )
                if store:
                    store.save(record)
                return False
            receipt_digest = self._checkpoint_digest_for_record(store, record)
            if receipt_digest is None:
                return False
            claim = self._replay_execute_claim_receipt(replay_claim, record, receipt_digest)
            if claim is None:
                return False
        if not claim.ok:
            uncertain = claim.status_code == 0 or claim.uncertain or claim.status_code >= 500
            detail = claim.data.get("detail", claim.data) if isinstance(claim.data, dict) else None
            code = detail.get("code") if isinstance(detail, dict) else None
            if (refusal := self._record_project_review_refusal(instance, claim)) is not None:
                self._record_claim_review_denial(record, refusal, uncertain=claim.uncertain)
                record["last_claim_status"] = claim.status_code
            elif uncertain:
                delay = (
                    0
                    if claim.status_code and claim.uncertain
                    else min(60, 2 ** min(record.get("claim_attempts", 1), 5))
                )
                record.update(
                    status="claim_pending",
                    reason="claim_outcome_uncertain",
                    last_claim_status=claim.status_code,
                    retry_after=time.time() + delay,
                )
            elif (
                not fresh_claim_allowed
                and (
                    (
                        claim.status_code == 409
                        and code == "CLAIM_RECEIPT_NOT_FOUND"
                    )
                    or claim.status_code == 404
                )
            ):
                record.update(
                    status="claim_pending",
                    reason=(
                        "claim_receipt_not_committed"
                        if claim.status_code == 409
                        else "claim_receipt_replay_unsupported"
                    ),
                    last_claim_status=claim.status_code,
                    retry_after=time.time()
                    + max(2, self.config.runtime.interval + 1),
                )
            elif fresh_claim_allowed and claim.status_code == 409 and code == "PROJECT_EPOCH_CONFLICT":
                # Keep the key and its original epoch until the next projection
                # can safely roll this pre-claim journal forward.
                record.update(
                    status="claim_pending",
                    reason="stale_project_epoch",
                    last_claim_status=claim.status_code,
                    retry_after=0,
                )
            elif claim.status_code == 409 and code == "ACTIVE_DECISION":
                record.update(
                    status="claim_pending",
                    reason="active_decision",
                    last_claim_status=claim.status_code,
                    retry_after=time.time()
                    + min(60, 2 ** min(record.get("claim_attempts", 1), 5)),
                )
            else:
                record.update(
                    status="needs_attention",
                    reason="claim_rejected",
                    last_claim_status=claim.status_code,
                    retry_after=0,
                )
            if receipt_digest is not None:
                store.save_if_digest(record, receipt_digest)
            elif store:
                store.save(record)
            return False
        try:
            identity = ExecuteIdentity.from_headers(claim.headers)
        except ValueError:
            record.update(status="claim_pending", reason="claim_identity_unreadable")
            if store:
                store.save(record)
            LOG.error(
                "执行 claim 缺少有效身份；保留原 key 重试 项目=%s 步骤=%s",
                project.project.id,
                step.id,
            )
            return False

        original_identity = (
            record.get("execution_id"),
            record.get("project_epoch"),
            record.get("generation"),
        )
        acquired_identity = (
            identity.execution_id,
            identity.project_epoch,
            identity.generation,
        )
        release_key = record["release_key"]
        if (
            identity.project_epoch != record["claim_project_epoch"]
            or (original_identity[0] is not None and original_identity != acquired_identity)
        ):
            release = self._best_effort_release(
                project.project.id, step.id, worker.name, identity, release_key,
            )
            record.update(
                status="needs_attention",
                reason="execution_identity_changed",
                acquired_execution_identity={
                    "execution_id": identity.execution_id,
                    "project_epoch": identity.project_epoch,
                    "generation": identity.generation,
                },
                release_outcome={"status_code": release.status_code, "uncertain": release.uncertain},
            )
            if store:
                store.save(record)
            if release.ok:
                LOG.error("步骤恢复需要检查：新执行已精确释放 项目=%s 步骤=%s", project.project.id, step.id)
            else:
                LOG.error(
                    "步骤恢复需要检查：新执行释放未确认 项目=%s 步骤=%s 状态=%s 不确定=%s",
                    project.project.id, step.id, release.status_code, release.uncertain,
                )
            return False

        if recheck_at is not None and claim.headers.get("X-Rabbit-Receipt-Replayed") == "false":
            review.confirm_recheck(instance, recheck_at)
        record.update(
            status="submit_pending",
            execution_id=identity.execution_id,
            project_epoch=identity.project_epoch,
            generation=identity.generation,
            lease_expires_at=identity.lease_expires_at,
        )
        expected_submit_digest = None
        if store:
            # Bind the accepted identity before task submission.
            if receipt_digest is None:
                store.save(record)
            elif not store.save_if_digest(record, receipt_digest):
                return False
            if self._shutdown_requested:
                return False
            expected_submit_digest = self._checkpoint_digest_for_record(store, record)
            if expected_submit_digest is None:
                return False
        if self._shutdown_requested or self._project_review_blocks(project.project):
            return False
        try:
            tool_recovery_path = self._tool_recovery_path(identity, worker)
            if self._shutdown_requested or self._project_review_blocks(project.project):
                return False
            cancellation = self._task_cancellation(project.project)
            future = self.executor.submit(
                run_execute_task, self.config, self.client, self.container_manager,
                project, record["graph_yaml"], step, worker, identity, release_key,
                record["commit_key"], cancellation,
                tool_recovery_path=tool_recovery_path,
                resolved_local_command=resolved_local_command,
                **({
                    "recovery_store": store,
                    "expected_submit_digest": expected_submit_digest,
                } if store else {}),
            )
        except Exception:
            LOG.exception("提交执行任务失败 项目=%s 步骤=%s", project.project.id, step.id)
            release = self._best_effort_release(
                project.project.id, step.id, worker.name, identity, release_key,
            )
            record.update(
                status="needs_attention",
                reason="executor_submit_failed",
                release_outcome={"status_code": release.status_code, "uncertain": release.uncertain},
            )
            if store:
                store.save(record)
            return False
        self.futures[future] = RunningTask(
            project.project.id,
            "execute",
            worker.name,
            cancellation,
            execution_identity=identity,
            release_key=release_key,
            step_id=step.id,
            intent_id=step.id,
        )
        self.runtime_project_ids.add(project.project.id)
        self._clear_project_log_state(project.project.id)
        LOG.info("派发执行 项目=%s 步骤=%s 工人=%s", project.project.id, step.id, worker.name)
        return True

    def _step_generation_for_recovery(
        self, project_id: str, step: Step,
    ) -> int | None:
        for attribute in (
            "_scheduling_step_generations",
            "_scheduling_ordinary_step_generations",
        ):
            generation_views = getattr(self, attribute, None)
            if isinstance(generation_views, dict):
                generation = generation_views.get(project_id, {}).get(step.id)
                if type(generation) is int:
                    return generation
        return None

    def _normalize_execute_recovery_epoch(
        self,
        project: ProjectDetail,
        step: Step,
        record: dict | None,
    ) -> dict | None:
        if record is None:
            return None
        # Isolation sentinels are non-rolling admission fences. They deliberately
        # carry no claim epoch and must remain byte-exact until explicit repair.
        if record.get("reason") == "checkpoint_identity_isolated":
            return record
        store = self.step_recovery
        current_epoch = project.project.project_epoch
        pre_claim = record.get("execution_id") is None
        observed_epoch = (
            record.get("claim_project_epoch")
            if pre_claim
            else record.get("project_epoch")
        )
        if observed_epoch is None and pre_claim and record.get("status") == "claim_pending":
            # Pre-upgrade claims never launched a process without a server identity.
            # Bind them to the epoch in which they are first retried after upgrade.
            expected_digest = self._checkpoint_digest_for_record(store, record)
            if expected_digest is None:
                return {
                    **record,
                    "status": "needs_attention",
                    "reason": "checkpoint_changed_during_normalization",
                    "retry_after": 0,
                }
            updated = {**record, "claim_project_epoch": current_epoch}
            if self._save_checkpoint_if_current(
                store, updated, expected_digest,
            ) is None:
                return {
                    **record,
                    "status": "needs_attention",
                    "reason": "checkpoint_changed_during_normalization",
                    "retry_after": 0,
                }
            return updated

        step_generation = self._step_generation_for_recovery(
            project.project.id, step,
        )
        payload_commit_attention = (
            record.get("status") == "needs_attention"
            and record.get("payload") is not None
            and record.get("execution_id") is not None
        )
        if payload_commit_attention:
            expected_digest = self._checkpoint_digest_for_record(store, record)
            if expected_digest is None:
                return {
                    **record,
                    "status": "needs_attention",
                    "reason": "checkpoint_changed_during_normalization",
                    "retry_after": 0,
                }
            try:
                validate_execute_payload({"accepted": True, "data": record.get("payload")})
            except (TypeError, ValueError):
                archive_result = store.archive_if_digest(
                    project.project.id, step.id, expected_digest,
                )
                if archive_result in {"archived", "absent"}:
                    return None
                return {
                    **record,
                    "status": "needs_attention",
                    "reason": "checkpoint_changed_during_normalization",
                    "retry_after": 0,
                }
            record_generation = record.get("generation")
            stale_payload = (
                type(step_generation) is int
                and type(record_generation) is int
                and step_generation > record_generation
            )
            current_payload_execution = False
            if step.worker is not None and step.worker == record.get("worker"):
                try:
                    identity = ExecuteIdentity.from_headers({
                        "X-Rabbit-Execution-Id": record["execution_id"],
                        "X-Rabbit-Project-Epoch": str(record["project_epoch"]),
                        "X-Rabbit-Generation": str(record["generation"]),
                        "X-Rabbit-Lease-Expires-At": record["lease_expires_at"],
                    })
                    observation = self.client.get_execute_execution_state(
                        project.project.id, step.id, identity,
                    )
                except (AttributeError, KeyError, TypeError, ValueError):
                    observation = None
                state = (
                    observation.data
                    if observation is not None and observation.ok and not observation.uncertain
                    else None
                )
                current_payload_execution = bool(
                    isinstance(state, ExecuteExecutionState)
                    and state.current
                    and state.project_id == project.project.id
                    and state.step_id == step.id
                    and state.execution_id == identity.execution_id
                    and state.project_epoch == identity.project_epoch
                    and state.generation == identity.generation
                )
            open_payload_target = (
                project.project.status == "active"
                and step.worker in (None, record.get("worker"))
                and step.to is None
                and step.concluded_at is None
                and not step.abandoned
                and (step.worker is None or current_payload_execution)
            )
            idle_payload_generation_current = (
                type(step_generation) is int
                and type(record_generation) is int
                and step_generation <= record_generation
                and step.worker is None
            )
            if stale_payload or step_generation is not None and not open_payload_target:
                archive_result = store.archive_if_digest(
                    project.project.id, step.id, expected_digest,
                )
                if archive_result in {"archived", "absent"}:
                    return None
                return {
                    **record,
                    "status": "needs_attention",
                    "reason": "checkpoint_changed_during_normalization",
                    "retry_after": 0,
                }
            if open_payload_target and (
                idle_payload_generation_current or current_payload_execution
            ):
                updated = {
                    **record,
                    "status": "commit_pending",
                    "retry_after": 0,
                }
                updated.pop("reason", None)
                if self._save_checkpoint_if_current(
                    store, updated, expected_digest,
                ) is None:
                    return {
                        **record,
                        "status": "needs_attention",
                        "reason": "checkpoint_changed_during_normalization",
                        "retry_after": 0,
                    }
                return updated

        terminal_failure_lane = (
            record.get("status") in {"needs_attention", "done"}
            and isinstance(record.get("execution_id"), str)
            and bool(record["execution_id"])
            and type(record.get("generation")) is int
            and record.get("runtime_terminal_recorded") is True
            and record.get("last_outcome") in {
                "cancelled", "failed", "unhealthy", "rejected",
                "needs_attention", PROJECT_REVIEW_REQUIRED,
            }
            and record.get("sdk_domain_finished") is not True
            and record.get("payload") is None
        )
        automatic_retry_authority = (
            project.project.status == "active"
            and step.worker is None
            and step.to is None
            and step.concluded_at is None
            and not step.abandoned
            and step.id not in project.reconciliation_required_step_ids
            and step_generation is not None
            and type(record.get("generation")) is int
            and step_generation >= record["generation"] + 2
            and terminal_failure_lane
        )
        if automatic_retry_authority:
            # The server's g+2 projection is cleanup authority for normal
            # records and the explicit cutover authority for V22 legacy rows.
            expected_digest = self._checkpoint_digest_for_record(store, record)
            if expected_digest is not None:
                archive_result = store.archive_if_digest(
                    project.project.id, step.id, expected_digest,
                )
                if archive_result in {"archived", "absent"}:
                    LOG.info(
                        "清理确认后重新领取步骤 项目=%s 步骤=%s 旧generation=%s 新generation=%s",
                        project.project.id, step.id, record["generation"], step_generation,
                    )
                    return None
            return {
                **record,
                "status": "needs_attention",
                "reason": "checkpoint_changed_during_normalization",
                "retry_after": 0,
            }

        pre_claim_generation = record.get("generation")
        if pre_claim_generation is None:
            pre_claim_generation = record.get("claim_project_epoch")
        pre_claim_generation_advanced = (
            step_generation is not None
            and (
                type(pre_claim_generation) is int
                and pre_claim_generation >= 0
                and step_generation >= pre_claim_generation + 2
                or pre_claim_generation is None
                and step_generation >= 2
            )
        )
        pre_claim_retry_authority = (
            record.get("status") == "needs_attention"
            and record.get("execution_id") is None
            and project.project.status == "active"
            and step.worker is None
            and step.to is None
            and step.concluded_at is None
            and not step.abandoned
            and step.id not in project.reconciliation_required_step_ids
            and pre_claim_generation_advanced
        )
        if pre_claim_retry_authority:
            expected_digest = self._checkpoint_digest_for_record(store, record)
            if expected_digest is not None:
                archive_result = store.archive_if_digest(
                    project.project.id, step.id, expected_digest,
                )
                if archive_result in {"archived", "absent"}:
                    LOG.info(
                        "领取前恢复记录过期，重新领取步骤 项目=%s 步骤=%s 旧generation=%s 新generation=%s",
                        project.project.id, step.id, pre_claim_generation, step_generation,
                    )
                    return None
            return {
                **record,
                "status": "needs_attention",
                "reason": "checkpoint_changed_during_normalization",
                "retry_after": 0,
            }

        if type(observed_epoch) is int and observed_epoch == current_epoch:
            return record

        expected_digest = self._checkpoint_digest_for_record(store, record)
        if expected_digest is None:
            return {
                **record,
                "status": "needs_attention",
                "reason": "checkpoint_changed_during_normalization",
                "retry_after": 0,
            }
        if (
            not pre_claim
            and type(record.get("generation")) is int
            and type(observed_epoch) is int
            and current_epoch >= observed_epoch + 2
            and step_generation is None
        ):
            blocked = dict(record)
            blocked.update(
                status="needs_attention",
                reason="scheduling_generation_unavailable",
                retry_after=0,
            )
            return blocked

        fresh_retry_allowed = (
            type(observed_epoch) is int
            and observed_epoch >= 0
            and current_epoch >= observed_epoch + 2
            and project.project.status == "active"
            and step.worker is None
            and step.to is None
            and step.concluded_at is None
            and not step.abandoned
            and (
                pre_claim
                or type(record.get("generation")) is int
                and step_generation is not None
                and step_generation >= record["generation"] + 2
            )
            and record.get("status") in {
                "claim_pending", "submit_pending", "running", "summary_pending",
                "runtime_event_pending", "cleanup_event_pending", "needs_attention", "done",
            }
            and record.get("sdk_domain_finished") is not True
        )
        if fresh_retry_allowed:
            # Explicit retry-safe approval advanced the Step generation. Keep
            # any frozen payload only in the archived checkpoint as evidence;
            # it must never be replayed under this fresh authority.
            archive_result = store.archive_if_digest(
                project.project.id, step.id, expected_digest,
            )
            if archive_result == "archived":
                LOG.info(
                    "安全恢复后重新领取步骤 项目=%s 步骤=%s 旧epoch=%s 新epoch=%s",
                    project.project.id, step.id, observed_epoch, current_epoch,
                )
                return None
            if archive_result == "absent":
                return None
            return {
                **record,
                "status": "needs_attention",
                "reason": "checkpoint_changed_during_normalization",
                "retry_after": 0,
            }

        updated = {
            **record,
            "status": "needs_attention",
            "reason": "stale_project_epoch",
            "retry_after": 0,
        }
        if self._save_checkpoint_if_current(
            store, updated, expected_digest,
        ) is None:
            return {
                **record,
                "status": "needs_attention",
                "reason": "checkpoint_changed_during_normalization",
                "retry_after": 0,
            }
        LOG.error(
            "步骤恢复epoch过期，禁止继续旧进程 项目=%s 步骤=%s 记录epoch=%s 当前epoch=%s",
            project.project.id, step.id, observed_epoch, current_epoch,
        )
        return updated

    def _step_ready(
        self, project_id: str, step_id: str, *, project=None, step=None,
        require_available_worker: bool = False,
    ) -> bool:
        store = getattr(self, "step_recovery", None)
        if store is None:
            return True
        record = store.for_step(project, step) if project is not None else store.load(project_id, step_id)
        if record and record.get("status") == "commit_pending":
            # Commit replay is scheduler-wide phase-owned work and must never be
            # normalized or admitted by ordinary active-project fallback.
            return False
        if project is not None and step is not None:
            record = self._normalize_execute_recovery_epoch(project, step, record)
        if record and record.get("status") == "commit_pending":
            return False
        if record and record.get("reason") == "checkpoint_changed_during_normalization":
            return False
        if record and record.get("status") in {
            "runtime_event_pending", "cleanup_event_pending",
        }:
            return False
        ready = store.eligible(record)
        if record and not ready and record.get("status") in {"needs_attention", "running"}:
            self._log_changed(f"recovery:{project_id}:{step_id}", logging.ERROR,
                "步骤恢复状态存在歧义，禁止自动重跑 项目=%s 步骤=%s 状态=%s",
                project_id, step_id, record["status"])
        if record and ready and not any(w.name == record.get("worker") for w in self.config.workers):
            self._log_changed(f"recovery:{project_id}:{step_id}", logging.ERROR,
                "步骤恢复缺少原工人 项目=%s 步骤=%s", project_id, step_id)
            return False
        if ready and require_available_worker and record and record["status"] == "claim_pending":
            return self._claim_pending_worker_available(project_id, record)
        return ready

    def _claim_pending_worker_available(self, project_id: str, record: dict) -> bool:
        return self._select_worker(project_id, "execute", preferred_worker=record["worker"]).worker is not None

    def _project_running_execute_tasks(self, project_id: str) -> Iterator[RunningTask]:
        return (
            task for task in self.futures.values()
            if task.project_id == project_id
            and task.task_type in {"execute", "execute_commit_replay", "runtime_event"}
        )

    def _project_running_execute_steps(self, project_id: str) -> set[str]:
        return {
            task.step_id for task in self._project_running_execute_tasks(project_id)
            if task.step_id is not None
        }

    # ── Worker selection ───────────────────────────────────────────────

    def _select_worker(self, project_id: str, task_type: str, *, preferred_worker: str | None = None) -> WorkerSelection:
        now = time.time()
        candidates: list[WorkerConfig] = []
        blocked_busy: list[str] = []
        blocked_unhealthy: list[str] = []
        blocked_rejected: list[str] = []
        blocked_failed: list[str] = []
        blocked_task_type: list[str] = []
        running_counts = self._worker_counts()
        config_lock = getattr(self, "_config_lock", None)
        if config_lock is None:
            configured_workers = tuple(self.config.workers)
            startup_unready = set(
                getattr(self, "local_startup_unready_workers", set()),
            )
        else:
            with config_lock:
                configured_workers = tuple(self.config.workers)
                startup_unready = set(
                    getattr(self, "local_startup_unready_workers", set()),
                )
        for worker in configured_workers:
            if not worker.enabled:
                continue
            if preferred_worker is not None and worker.name != preferred_worker:
                continue
            if task_type not in worker.task_types:
                blocked_task_type.append(worker.name)
                continue
            try:
                worker_identity(worker)
            except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
                blocked_unhealthy.append(f"{worker.name}(invalid-config)")
                continue
            if worker.name in startup_unready:
                blocked_unhealthy.append(f"{worker.name}(startup)")
                continue
            running = running_counts.get(worker.name, 0)
            if running >= worker.max_running:
                blocked_busy.append(f"{worker.name}({running}/{worker.max_running})")
                continue
            unhealthy_until = self.worker_unhealthy_until.get(worker.name, 0)
            if unhealthy_until > now:
                blocked_unhealthy.append(f"{worker.name}({unhealthy_until - now:.1f}s)")
                continue
            rejected_until = self.worker_rejected_until.get((project_id, task_type, worker.name), 0)
            if rejected_until > now:
                blocked_rejected.append(f"{worker.name}({rejected_until - now:.1f}s)")
                continue
            failed_until = self.worker_failed_until.get((project_id, task_type, worker.name), 0)
            if failed_until > now:
                blocked_failed.append(f"{worker.name}({failed_until - now:.1f}s)")
                continue
            candidates.append(worker)
        if not candidates:
            return WorkerSelection(worker=None, blocked_busy=blocked_busy, blocked_unhealthy=blocked_unhealthy,
                                   blocked_rejected=blocked_rejected, blocked_failed=blocked_failed,
                                   blocked_task_type=blocked_task_type)
        ordered = choose_worker(candidates, running_counts)
        return WorkerSelection(
            worker=ordered[0] if ordered else None,
            blocked_busy=blocked_busy, blocked_unhealthy=blocked_unhealthy,
            blocked_rejected=blocked_rejected, blocked_failed=blocked_failed,
            blocked_task_type=blocked_task_type,
            available_slots=sum(
                worker.max_running - running_counts.get(worker.name, 0)
                for worker in candidates
            ),
        )

    def _available_execute_slots(self, project_id: str) -> int:
        return min(
            self.config.runtime.max_workers - len(self.futures),
            self.config.runtime.max_project_workers - self._project_running_task_count(project_id),
            self._select_worker(project_id, "execute").available_slots,
        )

    def _worker_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for task in self.futures.values():
            if task.task_type not in {"decide", "execute"} or task.worker_name is None:
                continue
            counts[task.worker_name] = counts.get(task.worker_name, 0) + 1
        return counts

    # ── Project state helpers ──────────────────────────────────────────

    def _project_running_task_count(self, project_id: str) -> int:
        return sum(1 for task in self.futures.values() if task.project_id == project_id)

    def _running_project_count(self, summaries: list[ProjectSummary]) -> int:
        active_ids = {summary.id for summary in summaries if summary.status == "active"}
        return len(self.runtime_project_ids & active_ids)

    # ── Future reaping ─────────────────────────────────────────────────

    def _reap_futures(self) -> None:
        done = [future for future in self.futures if future.done()]
        for future in done:
            task = self.futures.pop(future)
            if task.task_type in {"runtime_event", "decision_receipt"}:
                try:
                    outcome = future.result()
                    LOG.log(
                        logging.INFO if outcome in {"delivered", "success", "continue"} else logging.WARNING,
                        "%s 恢复完成 项目=%s 步骤=%s 结果=%s",
                        task.task_type,
                        task.project_id,
                        task.step_id,
                        outcome,
                    )
                    if task.task_type == "decision_receipt" and outcome == "failed":
                        decide_task = RunningTask(
                            task.project_id,
                            "decide",
                            task.worker_name,
                            None,
                            execution_identity=task.execution_identity,
                            release_key=task.release_key,
                            started_at=task.started_at,
                        )
                        self._record_task_history(decide_task, outcome)
                        failure_key = (task.project_id, "decide", task.worker_name)
                        failures = self.worker_failure_counts.get(failure_key, 0) + 1
                        delay = min(
                            FAILED_RETRY_MAX_SECONDS,
                            FAILED_RETRY_BASE_SECONDS * (2 ** (failures - 1)),
                        )
                        self.worker_failure_counts[failure_key] = failures
                        self.worker_failed_until[failure_key] = time.time() + delay
                except Exception:
                    LOG.exception(
                        "%s 恢复崩溃 项目=%s 步骤=%s",
                        task.task_type,
                        task.project_id,
                        task.step_id,
                    )
                self._clear_project_log_state(task.project_id)
                continue
            try:
                outcome = future.result()
                self._record_task_history(task, outcome)
                if outcome == "cancelled":
                    LOG.info("任务取消 项目=%s 任务=%s 工人=%s", task.project_id, task.task_type, task.worker_name)
                elif outcome not in ("success", "continue"):
                    LOG.warning("任务完成 项目=%s 任务=%s 工人=%s 结果=%s", task.project_id, task.task_type, task.worker_name, outcome)
                self._clear_project_log_state(task.project_id)
                if outcome == "unhealthy":
                    self.worker_unhealthy_until[task.worker_name] = time.time() + UNHEALTHY_RETRY_AFTER_SECONDS
                else:
                    self.worker_unhealthy_until.pop(task.worker_name, None)
                rejection_key = (task.project_id, task.task_type, task.worker_name)
                if outcome == "rejected":
                    self.worker_rejected_until[rejection_key] = time.time() + REJECTED_RETRY_AFTER_SECONDS
                else:
                    self.worker_rejected_until.pop(rejection_key, None)
                failure_key = (task.project_id, task.task_type, task.worker_name)
                if outcome in {"failed", "unhealthy"}:
                    failures = self.worker_failure_counts.get(failure_key, 0) + 1
                    delay = min(FAILED_RETRY_MAX_SECONDS, FAILED_RETRY_BASE_SECONDS * (2 ** (failures - 1)))
                    self.worker_failure_counts[failure_key] = failures
                    self.worker_failed_until[failure_key] = time.time() + delay
                    LOG.warning(
                        "任务失败退避 项目=%s 任务=%s 工人=%s 连续失败=%s 重试=%ss",
                        task.project_id, task.task_type, task.worker_name, failures, delay,
                    )
                else:
                    self.worker_failure_counts.pop(failure_key, None)
                    self.worker_failed_until.pop(failure_key, None)
            except Exception:
                review_required = task.cancellation is not None and task.cancellation.project_review_required
                self._record_task_history(task, PROJECT_REVIEW_REQUIRED if review_required else "failed")
                LOG.exception("任务崩溃 项目=%s 任务=%s 工人=%s", task.project_id, task.task_type, task.worker_name)
                if review_required:
                    continue
                failure_key = (task.project_id, task.task_type, task.worker_name)
                failures = self.worker_failure_counts.get(failure_key, 0) + 1
                delay = min(FAILED_RETRY_MAX_SECONDS, FAILED_RETRY_BASE_SECONDS * (2 ** (failures - 1)))
                self.worker_failure_counts[failure_key] = failures
                self.worker_failed_until[failure_key] = time.time() + delay

    # ── Container cleanup ──────────────────────────────────────────────

    def _cleanup_completed_containers(self, summaries: list[ProjectSummary]) -> None:
        self._queue_inactive_container_cleanups(
            summaries, "completed", self.container_manager.needs_completed_cleanup,
            lambda project_id: self.container_manager.cleanup_completed(project_id),
        )

    def _cleanup_stopped_containers(self, summaries: list[ProjectSummary]) -> None:
        self._queue_inactive_container_cleanups(
            summaries, "stopped", self.container_manager.needs_stopped_cleanup,
            lambda project_id: self.container_manager.cleanup_stopped(project_id),
        )

    def _queue_inactive_container_cleanups(
        self, summaries: list[ProjectSummary], status: str,
        needs_cleanup: Callable[[str], bool], cleanup: Callable[[str], bool],
    ) -> None:
        docker = isinstance(self.container_manager, ContainerManager)
        for summary in summaries:
            if self._shutdown_requested:
                return
            if summary.status != status or (
                self._inactive_cleanup_done.get(summary.id) == status
                and not (docker and summary.execution_cleanup_pending)
            ):
                continue
            container_name = self.container_manager.container_name(summary.id)
            if container_name in self._cleanup_pending:
                continue
            if docker:
                # Wait for worker finalizers before taking the next runtime event sequence.
                if self._project_running_task_count(summary.id):
                    continue
            elif not needs_cleanup(summary.id):
                self._inactive_cleanup_done[summary.id] = status
                continue
            if self._shutdown_requested:
                return
            if docker:
                future = self.cleanup_executor.submit(self._cleanup_docker_project, summary.id, cleanup)
            else:
                future = self.cleanup_executor.submit(cleanup, summary.id)
            self.cleanup_futures[future] = (container_name, summary.id, status)
            self._cleanup_pending.add(container_name)

    def _cleanup_docker_project(self, project_id: str, cleanup: Callable[[str], bool]) -> bool:
        # Even a container that is already gone needs a delivery pass on restart.
        if not cleanup(project_id):
            return False
        payload = {
            "supervisor_id": _DOCKER_CLEANUP_SUPERVISOR,
            "processes_remaining": 0,
            "reaped": True,
            "pipes_drained": False,
            "note": "The project's Docker container was verified stopped or removed; all processes within it are gone.",
        }
        # All Docker executions of this project share its verified container.
        candidates = [
            candidate for candidate in self.client.list_cleanup_candidates()
            if candidate.project_id == project_id
        ]
        terminal_pending = (
            self.step_recovery.pending_runtime_terminal_ids(project_id)
            if any(candidate.kind == "execute" and candidate.runtime_seq == 1 for candidate in candidates)
            else set()
        )
        delivered = True
        for candidate in candidates:
            if candidate.runtime_seq == 1 and candidate.execution_id in terminal_pending:
                delivered = False
                continue  # Do not take sequence 1 from an already-journaled terminal receipt.
            result = self.client.record_runtime_event(
                project_id,
                ExecuteIdentity(candidate.execution_id, candidate.project_epoch, candidate.generation,
                                candidate.lease_expires_at or ""),
                candidate.runtime_seq, "cleanup_confirmed", payload,
                f"{_DOCKER_CLEANUP_SUPERVISOR}:{candidate.execution_id}", single_attempt=True,
            )
            if not result.ok:
                delivered = False
                LOG.warning("Docker cleanup delivery deferred execution=%s status=%s",
                            candidate.execution_id, result.status_code)
        return delivered

    def _queue_container_cleanups(self, summaries: list[ProjectSummary]) -> None:
        if getattr(self, "_shutdown_requested", False):
            return
        self._cleanup_completed_containers(summaries)
        if getattr(self, "_shutdown_requested", False):
            return
        self._cleanup_stopped_containers(summaries)

    def _reap_cleanup_futures(self) -> None:
        done = [future for future in self.cleanup_futures if future.done()]
        for future in done:
            name, project_id, target_status = self.cleanup_futures.pop(future)
            self._cleanup_pending.discard(name)
            try:
                success = future.result()
                if success and project_id is not None and target_status in ("completed", "stopped"):
                    self._inactive_cleanup_done[project_id] = target_status
                elif project_id is not None:
                    self._inactive_cleanup_done.pop(project_id, None)
            except Exception:
                if project_id is not None:
                    self._inactive_cleanup_done.pop(project_id, None)
                LOG.exception("容器清理失败 container=%s", name)

    def _refresh_runtime_projects(self, summaries: list[ProjectSummary]) -> None:
        active_ids = {summary.id for summary in summaries if summary.status == "active"}
        self.runtime_project_ids.intersection_update(active_ids)
        inactive_status_by_id = {summary.id: summary.status for summary in summaries if summary.status != "active"}
        for project_id, status in list(self._inactive_cleanup_done.items()):
            current_status = inactive_status_by_id.get(project_id)
            if current_status != status:
                self._inactive_cleanup_done.pop(project_id, None)

    @staticmethod
    def _cancel_task(task: RunningTask, reason: str) -> None:
        if task.cancellation is None:
            return
        try:
            if task.cancellation.cancel(reason):
                LOG.info("Task cancelled project=%s task=%s worker=%s reason=%s",
                         task.project_id, task.task_type, task.worker_name, reason)
        except Exception:
            LOG.exception("Task cancellation failed project=%s task=%s", task.project_id, task.task_type)

    def _cancel_inactive_tasks(self, summaries: list[ProjectSummary]) -> None:
        status_by_project = {summary.id: summary.status for summary in summaries}
        for task in self.futures.values():
            status = status_by_project.get(task.project_id, "deleted")
            if status != "active":
                self._cancel_task(task, status)

    # ── Project review interlock ───────────────────────────────────────

    def _project_review_blocks(self, project: ProjectMeta) -> bool:
        review = getattr(self, "_project_review", None)
        return review is not None and review.blocks(project_instance(project))

    def _record_project_review_refusal(
        self, instance: ProjectInstance, result: ApiResult,
    ) -> ProjectReviewRefusal | None:
        refusal = project_review_refusal(result.status_code, result.data)
        review = getattr(self, "_project_review", None)
        if refusal is not None and review is not None:
            review.record_refusal(instance, refusal)
        return refusal

    @staticmethod
    def _record_claim_review_denial(record: dict, refusal: ProjectReviewRefusal, *, uncertain: bool) -> None:
        # Only a definite denial before acquiring authority can re-enter ordinary
        # admission, with the original key. This is not recovery of a granted execution.
        recheck = (
            refusal.hold_persisted is False and not uncertain
            and record["status"] == "claim_pending" and record.get("execution_id") is None
        )
        record.update(
            status="claim_pending" if recheck else "needs_attention",
            reason=PROJECT_REVIEW_REQUIRED,
            retry_after=time.time() + project_review_retry_delay(record["claim_attempts"]) if recheck else 0,
        )

    def _task_cancellation(self, project: ProjectMeta) -> TaskCancellation:
        review = getattr(self, "_project_review", None)
        instance = project_instance(project)
        return TaskCancellation(
            shutdown_requested=lambda: self._shutdown_requested,
            project_review_required=(lambda: review.has_hold(instance)) if review is not None else None,
        )

    def _cancel_reviewed_tasks(self) -> None:
        review = getattr(self, "_project_review", None)
        if review is None:
            return
        for future, task in self.futures.items():
            if not future.done() and task.cancellation is not None and task.cancellation.project_review_required:
                review.note_cleanup_unconfirmed(task.project_id)
                self._cancel_task(task, PROJECT_REVIEW_REQUIRED)

    def _contain_project_reviews(self, summaries: list[ProjectSummary]) -> None:
        review = getattr(self, "_project_review", None)
        if review is None:
            return
        self._cancel_reviewed_tasks()
        for summary in summaries:
            if self._shutdown_requested:
                return
            if not review.reserve_stop(summary):
                continue
            try:
                result = self.client.stop_project_for_review(summary)
            except (ProtocolError, requests.RequestException):
                LOG.warning("Project review Stop unconfirmed project=%s epoch=%s", summary.id, summary.project_epoch)
                continue
            if not result.ok:
                LOG.warning(
                    "Project review Stop unconfirmed project=%s epoch=%s status=%s",
                    summary.id, summary.project_epoch, result.status_code,
                )

    # ── Release helpers ────────────────────────────────────────────────

    def _best_effort_release(
        self,
        project_id: str,
        step_id: str,
        worker_name: str,
        identity: ExecuteIdentity,
        release_key: str,
    ) -> ApiResult:
        response = self.client.release_step(
            project_id, step_id, worker_name, identity, release_key,
        )
        if not response.ok and response.status_code not in (403, 409):
            LOG.warning("释放失败 项目=%s 步骤=%s 工人=%s 状态=%s", project_id, step_id, worker_name, response.status_code)
        return response

    # ── Log state helpers ──────────────────────────────────────────────

    def _log_changed(self, scope: str, level: int, message: str, *args: object) -> None:
        state = (level, message, args)
        if self._log_state.get(scope) == state:
            return
        self._log_state[scope] = state
        LOG.log(level, message, *args)

    def _clear_log_state(self, scope: str) -> None:
        self._log_state.pop(scope, None)

    def _clear_project_log_state(self, project_id: str) -> None:
        prefix = f"project:{project_id}:"
        owned_scopes = {
            f"{prefix}needs_reconciliation",
            f"{prefix}scheduling_metadata_unavailable",
            f"{prefix}decision_queue_policy",
        }
        for scope in list(self._log_state):
            if scope.startswith(prefix) and scope not in owned_scopes:
                self._log_state.pop(scope, None)

    def _validate_server_settings(self) -> None:
        settings = self.client.get_settings()
        interval = self.config.runtime.interval
        for name, value in (("step_timeout", settings.step_timeout), ("decide_timeout", settings.decide_timeout)):
            if value <= interval:
                raise RuntimeError(f"server {name}={value}s must be greater than dispatcher interval={interval}s")
            if value < interval * 2:
                LOG.warning("服务器 %s 偏紧 %s=%s秒 interval=%s秒 心跳余量仅 %s秒", name, name, value, interval, value - interval)
                continue
            LOG.info("服务器设置验证通过 %s=%s秒 interval=%s秒", name, value, interval)

    def _run_startup_healthchecks(
        self,
        *,
        show_commands: bool,
        allow_receipt_only: bool = False,
    ) -> None:
        results = run_startup_healthchecks(
            self.config, show_commands=show_commands,
            stop_requested=lambda: self._shutdown_requested,
        )
        if self._shutdown_requested or any(result.ok for result in results):
            return
        now = time.time()
        failed_workers = {result.worker_name for result in results if not result.ok}
        self.local_startup_unready_workers = set(
            getattr(self, "local_startup_unready_workers", set()),
        ) | failed_workers
        for result in results:
            if not result.ok:
                self.worker_unhealthy_until[result.worker_name] = now + UNHEALTHY_RETRY_AFTER_SECONDS
        message = format_failure_summary(results)
        if allow_receipt_only:
            LOG.warning("%s; continuing receipt-only recovery", message)
            return
        if getattr(self, "_internal_api_started", False):
            LOG.warning("%s; dispatcher remains online for config repair", message)
            return
        raise RuntimeError(message)
