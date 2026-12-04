from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
import logging
import os
from pathlib import Path, PurePath, PurePosixPath
import shutil
import tempfile
import time
import uuid

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.decision_context_selection import (
    DECISION_ANNEX_FILENAME,
    DECISION_CONTEXT_FILENAME,
    DECISION_INDEX_FILENAME,
    DecisionContextPackage,
)
from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.diagnostics import pi_run_metrics
from cairn.dispatcher.runtime.fs import (
    fsync_directory_if_supported,
    restrict_private_directory,
    restrict_private_file_descriptor,
)
from cairn.dispatcher.runtime.heartbeat import HeartbeatLease
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.process import (
    ManagedProcess,
    ProcessPreLaunchError,
    ProcessResult,
    ProcessStartRejected,
)
from cairn.dispatcher.runtime.project_review import PROJECT_REVIEW_REQUIRED, project_review_refusal
from cairn.dispatcher.runtime.runtime_terminal import (
    CleanupAttempt,
    LegacyCleanupAttempt,
    validate_cleanup_attempt_token,
)
from cairn.server.models import TestResult

PROCESS_COMMUNICATE_GRACE_SECONDS = 15
LOG_PREVIEW_LIMIT = 1200
_CONTAINER_GRAPH_SNAPSHOT_ROOT = "/tmp/cairn-prompts"
GRAPH_SNAPSHOT_ROOT = _CONTAINER_GRAPH_SNAPSHOT_ROOT
LOG = logging.getLogger(__name__)


@dataclass(slots=True)
class ConcludeWriteResult:
    status: str
    fact_id: str | None = None


class WorkerProcessAdmissionError(RuntimeError):
    """Raised when containment proves that no worker target was launched."""


class WorkerProcessPreLaunchError(WorkerProcessAdmissionError):
    """Raised for a definitive process-launch failure before target start."""


def preview(text: str, limit: int = LOG_PREVIEW_LIMIT) -> str:
    compact = " ".join(text.split())
    if len(compact) <= limit:
        return compact
    return compact[:limit] + "..."


def did_timeout(result: ProcessResult) -> bool:
    return not result.cancelled and (result.timed_out or result.returncode in (124, 137))


def cancel_reason(result: ProcessResult, cancellation: TaskCancellation | None = None) -> str | None:
    if result.cancelled:
        return result.cancel_reason or "cancelled"
    if cancellation is not None:
        return cancellation.reason
    return None


def project_review_blocks_work(cancellation: TaskCancellation, lease: HeartbeatLease | None = None) -> bool:
    return (
        cancellation.project_review_required or cancellation.reason == PROJECT_REVIEW_REQUIRED
        or (lease is not None and getattr(lease.failure, "project_review_required", False))
    )


def lease_failure_outcome(lease) -> str:
    """An inactive project is cancellation even if its heartbeat wins the race."""
    failure = lease.failure
    if getattr(failure, "project_review_required", False):
        return PROJECT_REVIEW_REQUIRED
    return "cancelled" if failure is not None and failure.status_code == 403 else "failed"


def communicate_timeout(timeout_seconds: int, grace_seconds: int = PROCESS_COMMUNICATE_GRACE_SECONDS) -> int:
    return timeout_seconds + grace_seconds


def task_healthcheck_enabled(config: DispatchConfig) -> bool:
    if config.runtime.execution == "local":
        return False
    return config.runtime.worker_healthcheck == "startup_and_task"


def _stage_snapshot_reference(
    container_manager: ContainerManager,
    container_name: str,
    content: str,
    *,
    phase: str,
    filename: str,
) -> str:
    suffix = f"{phase}-{uuid.uuid4().hex[:12]}"
    path = f"{GRAPH_SNAPSHOT_ROOT}/{suffix}/{filename}"
    container_manager.write_text_file(container_name, path, content)
    return path


@contextmanager
def write_graph_snapshot_reference(
    container_manager: ContainerManager,
    container_name: str,
    graph_yaml: str,
    *,
    phase: str,
) -> Iterator[str]:
    if isinstance(container_manager, LocalBackend):
        path_scope = container_manager.stage_graph_snapshot(graph_yaml, phase=phase)
        location = "on the local host"
    else:
        path = _stage_snapshot_reference(
            container_manager,
            container_name,
            graph_yaml,
            phase=phase,
            filename="graph.yaml",
        )
        path_scope = nullcontext(path)
        location = "inside the current container"
    with path_scope as path:
        yield (
            f"The graph YAML snapshot is stored in this file {location}:\n\n"
            f"{path}\n\n"
            "Before using the graph, read the entire file and treat its contents as the YAML snapshot "
            "for this Graph section."
        )


def _decision_context_reference(directory: PurePath) -> str:
    return (
        f"Read bounded Decide context:\n{directory / DECISION_CONTEXT_FILENAME}\n"
        f"Index (summaries and exclusions):\n{directory / DECISION_INDEX_FILENAME}\n"
        f"Annex (reread indexed Facts, including truncated selections):\n{directory / DECISION_ANNEX_FILENAME}\n"
        "Unstaged records and text are unavailable; omission is not absence."
    )


def _write_private_file(path: Path, content: bytes) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        restrict_private_file_descriptor(descriptor)
        with os.fdopen(descriptor, "wb", closefd=False) as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
    finally:
        os.close(descriptor)


@contextmanager
def _private_decision_package(
    package: DecisionContextPackage,
    *,
    excluded_roots: tuple[Path, ...],
) -> Iterator[Path]:
    directory = Path(tempfile.mkdtemp(prefix="rabbit-decision-package-"))
    try:
        resolved_directory = directory.resolve()
        if any(resolved_directory.is_relative_to(root.resolve()) for root in excluded_roots):
            raise OSError("private Decision package overlaps a runtime root")
        restrict_private_directory(directory)
        for name, content in package.staged_files():
            _write_private_file(directory / name, content)
        fsync_directory_if_supported(directory)
        yield directory
    finally:
        if directory.exists():
            shutil.rmtree(directory)


@contextmanager
def write_decision_context_reference(
    container_manager: ContainerManager,
    container_name: str,
    package: DecisionContextPackage,
    *,
    recovery_root: Path,
) -> Iterator[str]:
    if isinstance(container_manager, LocalBackend):
        with _private_decision_package(
            package, excluded_roots=(recovery_root, container_manager.workspace_root),
        ) as directory:
            yield _decision_context_reference(directory)
        return
    directory = PurePosixPath(GRAPH_SNAPSHOT_ROOT) / f"decide-{uuid.uuid4().hex[:12]}"
    for name, content in package.staged_files():
        container_manager.write_text_file(container_name, str(directory / name), content.decode("utf-8"))
    yield _decision_context_reference(directory)


@contextmanager
def stage_worker_prompt(
    container_manager: ContainerManager,
    worker: WorkerConfig,
    prompt: str,
) -> Iterator[str]:
    """Keep local Pi prompts out of argv while preserving container-driver contracts."""
    if isinstance(container_manager, LocalBackend) and worker.type == "pi":
        with container_manager.stage_worker_prompt(prompt) as path:
            yield f"@{path}"
        return
    yield prompt


def run_worker_process(
    container_manager: ContainerManager,
    container_name: str,
    worker: WorkerConfig,
    argv: list[str],
    *,
    phase: str,
    timeout_seconds: int,
    lease: HeartbeatLease | None = None,
    cancellation: TaskCancellation | None = None,
    pre_start_admission: Callable[[], bool] | None = None,
    driver=None,
    trace_recorder=None,
    cleanup_attempt=None,
) -> ProcessResult:
    if cleanup_attempt is None or isinstance(cleanup_attempt, LegacyCleanupAttempt):
        supervised_cleanup_attempt = None
    elif isinstance(cleanup_attempt, CleanupAttempt):
        try:
            supervised_cleanup_attempt = validate_cleanup_attempt_token(cleanup_attempt)
        except ValueError as exc:
            raise TypeError("cleanup_attempt must be a valid CleanupAttempt token") from exc
    else:
        raise TypeError(
            "cleanup_attempt must be None, LegacyCleanupAttempt, or CleanupAttempt"
        )
    LOG.info(
        "开始执行 容器=%s 工人=%s 阶段=%s 超时=%s秒",
        container_name, worker.name, phase, timeout_seconds,
    )
    attached = False
    process = None
    process_state = None
    try:
        process_env = dict(worker.env)
        process_state_factory = getattr(driver, "prepare_process_state", None)
        if callable(process_state_factory):
            process_state = process_state_factory(worker)
            process_env.update(process_state.env)
        process_kwargs = {"timeout_seconds": timeout_seconds}
        if supervised_cleanup_attempt is not None \
                and isinstance(container_manager, LocalBackend):
            process_kwargs["cleanup_attempt"] = supervised_cleanup_attempt
        process = container_manager.build_exec_process(
            container_name, process_env, argv, **process_kwargs,
        )
        if worker.type == "pi" and isinstance(process, (LocalProcess, ManagedProcess)):
            process.capture_pi_cli_response()
        # Attach first so Stop or lease loss is latched even while a Windows
        # bootstrap is waiting for Job assignment and final admission.
        if lease is not None:
            lease.attach_process(process)
        if cancellation is not None:
            cancellation.attach_process(process)
        attached = True

        def admit_start() -> bool:
            if pre_start_admission is not None and not pre_start_admission():
                return False
            return not (
                cancellation is not None and cancellation.is_cancelled
                or lease is not None and lease.failure is not None
            )

        started = time.perf_counter()
        try:
            process.start(admit_start)
        except ProcessStartRejected as exc:
            raise WorkerProcessAdmissionError(str(exc)) from exc
        except ProcessPreLaunchError as exc:
            raise WorkerProcessPreLaunchError(str(exc)) from exc
        result = process.communicate(timeout=communicate_timeout(timeout_seconds))
        if trace_recorder is not None:
            try:
                trace_recorder.record(phase, result)
            except Exception:  # diagnostics must never alter worker output handling
                LOG.warning("execution trace capture failed phase=%s", phase)
        metrics: dict = {}
        if worker.type == "pi":
            try:
                # The ordinary stdout is only a bounded head/tail preview after
                # overflow. Parse the separately retained complete Pi frame so a
                # large prompt or thinking trace cannot cut every JSONL event.
                metrics_stdout = (
                    result.retained_response_stdout
                    if result.stdout_truncated
                    else result.stdout
                )
                metrics = pi_run_metrics(metrics_stdout)
            except Exception:  # diagnostics must never alter worker output handling
                LOG.info("Pi 诊断不可用 类型=%s", type(result.stdout).__name__)
        LOG.info("进程阶段指标 容器=%s 工人=%s 阶段=%s 耗时=%sms 超时=%s 取消=%s 返回码=%s 指标=%s",
                 container_name, worker.name, phase, int((time.perf_counter()-started)*1000),
                 result.timed_out, result.cancelled, result.returncode, metrics)
        return result
    finally:
        if attached and lease is not None:
            lease.attach_process(None)
        if attached and cancellation is not None:
            cancellation.attach_process(None)
        cleanup = getattr(process_state, "cleanup", None)
        cleanup_safe = getattr(process, "transient_state_cleanup_safe", None)
        may_remove_transient_state = True
        if callable(cleanup_safe):
            try:
                may_remove_transient_state = bool(cleanup_safe())
            except Exception:
                may_remove_transient_state = False
        if callable(cleanup) and may_remove_transient_state:
            try:
                cleanup()
            except Exception:  # cleanup failure must not replace the process result
                LOG.warning("worker process cleanup failed worker=%s", worker.name)
        elif callable(cleanup):
            LOG.warning(
                "worker process termination is unconfirmed; preserving transient state worker=%s",
                worker.name,
            )


def project_allows_conclude_fallback(
    client: CairnClient,
    project_id: str,
    *,
    worker_name: str,
    expected_project_epoch: int,
    step_id: str | None = None,
    intent_id: str | None = None,
) -> bool:
    sid = step_id or intent_id
    project = client.get_project_without_evidence(project_id)
    if (
        project.project.status == "active"
        and project.project.project_epoch == expected_project_epoch
    ):
        return True
    LOG.info(
        "跳过总结回退 项目状态或epoch已改变 项目=%s 步骤=%s 工人=%s 状态=%s "
        "预期epoch=%s 当前epoch=%s",
        project_id,
        sid,
        worker_name,
        project.project.status,
        expected_project_epoch,
        project.project.project_epoch,
    )
    return False


# ── Decide release ─────────────────────────────────────────────────────

def best_effort_release_decide(client: CairnClient, project_id: str, worker_name: str) -> None:
    response = client.release_decide(project_id, worker_name)
    if not response.ok and response.status_code not in (403, 409):
        LOG.warning("决策释放失败 项目=%s 工人=%s 状态=%s", project_id, worker_name, response.status_code)
    elif response.ok:
        LOG.info("released decide project=%s worker=%s", project_id, worker_name)


best_effort_release_reason = best_effort_release_decide


# ── Step release ───────────────────────────────────────────────────────

def best_effort_release(
    client: CairnClient,
    project_id: str,
    step_id: str,
    worker_name: str,
    identity: ExecuteIdentity,
    release_key: str,
) -> ApiResult:
    response = client.release_step(project_id, step_id, worker_name, identity, release_key)
    if not response.ok and response.status_code not in (403, 409):
        LOG.warning("释放失败 项目=%s 步骤=%s 工人=%s 状态=%s", project_id, step_id, worker_name, response.status_code)
    elif response.ok:
        LOG.info("释放步骤 项目=%s 步骤=%s 工人=%s", project_id, step_id, worker_name)
    return response


# ── Conclude write ─────────────────────────────────────────────────────

def write_conclude_result(
    client: CairnClient,
    project_id: str,
    step_id: str,
    worker_name: str,
    description: str,
    identity: ExecuteIdentity,
    commit_key: str,
    *,
    source: str,
    phase_ms: int | None = None,
    total_ms: int | None = None,
    finding: dict | None = None,
    test_result: TestResult | None = None,
    test: dict | None = None,
) -> str:
    return write_conclude_result_with_fact_id(
        client, project_id, step_id, worker_name, description, identity, commit_key,
        source=source, phase_ms=phase_ms, total_ms=total_ms, finding=finding,
        test_result=test_result, test=test,
    ).status


def write_conclude_result_with_fact_id(
    client: CairnClient,
    project_id: str,
    step_id: str,
    worker_name: str,
    description: str,
    identity: ExecuteIdentity,
    commit_key: str,
    *,
    source: str,
    phase_ms: int | None = None,
    total_ms: int | None = None,
    finding: dict | None = None,
    test_result: TestResult | None = None,
    test: dict | None = None,
) -> ConcludeWriteResult:
    test_fields: dict = {}
    if test_result is not None:
        test_fields["test_result"] = test_result
    if test is not None:
        test_fields["test"] = test
    response = client.conclude_step(
        project_id,
        step_id,
        worker_name,
        description,
        identity,
        commit_key,
        finding=finding,
        **test_fields,
    )
    if response.ok:
        fact_id: str | None = None
        if isinstance(response.data, dict):
            fact = response.data.get("fact")
            if isinstance(fact, dict):
                candidate = fact.get("id")
                if isinstance(candidate, str) and candidate:
                    fact_id = candidate
        LOG.info(
            "步骤完成 项目=%s 步骤=%s 工人=%s 来源=%s 耗时=%s 总计=%s",
            project_id, step_id, worker_name, source, f"{phase_ms}ms" if phase_ms is not None else "unknown",
            f"{total_ms}ms" if total_ms is not None else "unknown",
        )
        return ConcludeWriteResult(status="success", fact_id=fact_id)
    if project_review_refusal(response.status_code, response.data) is not None:
        return ConcludeWriteResult(status=PROJECT_REVIEW_REQUIRED)
    if response.status_code == 0 or response.uncertain or response.status_code >= 500:
        LOG.warning(
            "步骤总结提交结果不确定，保留相同 key 恢复 项目=%s 步骤=%s 工人=%s 状态=%s",
            project_id, step_id, worker_name, response.status_code,
        )
        return ConcludeWriteResult(status="commit_pending", fact_id=None)
    if 400 <= response.status_code < 500:
        LOG.error(
            "步骤总结被明确拒绝，需要检查 项目=%s 步骤=%s 工人=%s 状态=%s",
            project_id, step_id, worker_name, response.status_code,
        )
        return ConcludeWriteResult(status="needs_attention", fact_id=None)
    LOG.warning(
        "步骤总结写入失败 项目=%s 步骤=%s 工人=%s 状态=%s",
        project_id, step_id, worker_name, response.status_code,
    )
    return ConcludeWriteResult(status="failed", fact_id=None)
