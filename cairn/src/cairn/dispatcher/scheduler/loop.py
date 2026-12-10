from __future__ import annotations

import logging
import os
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

from cairn.dispatcher.config import DispatchConfig, LocalConfig
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import CairnClient, DecisionIdentity, ExecuteIdentity
from cairn.dispatcher.prompting import build_decision_context, build_execute_context
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.scheduler.worker_select import choose_worker
from cairn.dispatcher.tasks.decide import run_decide_task
from cairn.dispatcher.tasks.execute import run_execute_task


LOG = logging.getLogger(__name__)

STARVATION_NO_PROGRESS_SECS = 300
STARVATION_COOLDOWN_SECS = 300


class DispatcherLoop:
    """Small parallel Decide/Execute dispatcher with no recovery journal."""

    def __init__(self, config_path: Path):
        self.config = DispatchConfig.load(config_path)
        self.client = CairnClient(
            self.config.server,
            internal_token=os.environ.get("CAIRN_INTERNAL_TOKEN"),
        )
        self.manager = (
            LocalBackend(self.config.local or LocalConfig())
            if self.config.runtime.execution == "local"
            else ContainerManager(self.config.container)
        )
        self.executor = ThreadPoolExecutor(max_workers=self.config.runtime.max_workers)
        self.futures: dict[Future[str], RunningTask] = {}
        self.last_decided: dict[str, tuple] = {}
        self._pending_decide_signatures: dict[str, tuple] = {}
        self._decide_retry_at: dict[str, float] = {}
        self._decide_retry_count: dict[str, int] = {}
        self._last_signature: dict[str, tuple] = {}
        self._signature_since: dict[str, float] = {}
        self._last_starvation_at: dict[str, float] = {}
        self._step_retry_count: dict[str, int] = {}
        self._step_retry_at: dict[str, float] = {}

    def close(self) -> None:
        self.executor.shutdown(wait=True)
        self.manager.close()
        self.client.close()

    def run(self, once: bool = False) -> None:
        try:
            while True:
                self._reap()
                self._sweep_expired_leases()
                try:
                    self._dispatch()
                except Exception:
                    import logging
                    logging.getLogger(__name__).exception("dispatch cycle failed; retrying next interval")
                if once:
                    return
                time.sleep(self.config.runtime.interval)
        finally:
            self.close()

    def _sweep_expired_leases(self) -> None:
        """Expire stale executions whose lease has passed, freeing their steps.

        Runs every dispatch interval. Without this, a dead Pi process leaves
        its claim active indefinitely because the server only checks lease
        expiry when a NEW claim attempt arrives — and if all steps are
        claimed, no new claim attempt ever happens.
        """
        try:
            expired = self.client.expire_stale_executions()
            if expired and expired.ok:
                count = expired.data.get("expired", 0)
                if count:
                    import logging
                    logging.getLogger(__name__).info(
                        "expired %d stale execution lease(s)", count
                    )
        except Exception:
            pass  # Server may be temporarily unreachable; next interval retries

    def _reap(self) -> None:
        for future in [future for future in self.futures if future.done()]:
            task = self.futures[future]
            try:
                result = future.result()
            except Exception as exc:
                LOG.warning(
                    "task failed worker=%s error=%s",
                    task.worker_name, exc,
                )
                result = "failed"
            self.futures.pop(future)
            # Commit last_decided only when Decide actually succeeded
            if task.task_type == "decide":
                pid = task.project_id
                pending_signatures = getattr(self, "_pending_decide_signatures", {})
                sig = pending_signatures.pop(pid, None)
                if result == "success":
                    if sig is not None:
                        self.last_decided[pid] = sig
                    self._decide_retry_count.pop(pid, None)
                    self._decide_retry_at.pop(pid, None)
                else:
                    count = self._decide_retry_count.get(pid, 0) + 1
                    self._decide_retry_count[pid] = count
                    backoff = min(3 * (2 ** count), 60)
                    self._decide_retry_at[pid] = time.monotonic() + backoff
                    LOG.warning(
                        "decide failed project=%s result=%s backoff=%.0fs",
                        pid, result, backoff,
                    )
            elif task.step_id is not None:
                retry_counts = getattr(self, "_step_retry_count", None)
                retry_times = getattr(self, "_step_retry_at", None)
                if retry_counts is None or retry_times is None:
                    continue
                if result == "success":
                    retry_counts.pop(task.step_id, None)
                    retry_times.pop(task.step_id, None)
                else:
                    count = retry_counts.get(task.step_id, 0) + 1
                    retry_counts[task.step_id] = count
                    backoff = min(3 * (2 ** count), 60)
                    retry_times[task.step_id] = time.monotonic() + backoff
                    LOG.warning(
                        "execute failed step=%s result=%s backoff=%.0fs",
                        task.step_id, result, backoff,
                    )

    def _counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for task in self.futures.values():
            counts[task.worker_name] = counts.get(task.worker_name, 0) + 1
        return counts

    def _worker(self, task_type: str):
        counts = self._counts()
        candidates = [worker for worker in self.config.workers if worker.enabled
                      and task_type in worker.task_types and counts.get(worker.name, 0) < worker.max_running]
        selected = choose_worker(candidates, counts)
        return selected[0] if selected else None

    def _worker_capacity(
        self, task_type: str, *, reserved_worker_name: str | None = None,
    ) -> tuple[int, int]:
        counts = self._counts()
        reserved_slots = 0
        if reserved_worker_name is not None:
            counts[reserved_worker_name] = counts.get(reserved_worker_name, 0) + 1
            reserved_slots = 1
        workers = [
            worker for worker in self.config.workers
            if worker.enabled and task_type in worker.task_types
        ]
        total = min(
            self.config.runtime.max_workers,
            sum(worker.max_running for worker in workers),
        )
        worker_idle = sum(
            max(0, worker.max_running - counts.get(worker.name, 0))
            for worker in workers
        )
        global_idle = max(
            0,
            self.config.runtime.max_workers - len(self.futures) - reserved_slots,
        )
        return min(worker_idle, global_idle), total

    def _dispatch(self) -> None:
        projects = self.client.list_projects()
        for summary in projects:
            if summary.status != "active":
                for attr in (
                    "last_decided", "_decide_retry_at", "_decide_retry_count",
                    "_pending_decide_signatures", "_last_signature", "_signature_since",
                    "_last_starvation_at",
                ):
                    d = getattr(self, attr, None)
                    if d is not None:
                        d.pop(summary.id, None)
                project_tasks = [
                    task for task in self.futures.values() if task.project_id == summary.id
                ]
                for task in project_tasks:
                    task.cancellation.cancel(f"project {summary.status}")
                if not project_tasks:
                    needs_cleanup = (
                        self.manager.needs_completed_cleanup(summary.id)
                        if summary.status == "completed"
                        else self.manager.needs_stopped_cleanup(summary.id)
                    )
                    if needs_cleanup:
                        cleanup = (
                            self.manager.cleanup_completed
                            if summary.status == "completed"
                            else self.manager.cleanup_stopped
                        )
                        if not cleanup(summary.id):
                            LOG.warning(
                                "project cleanup incomplete project=%s status=%s",
                                summary.id,
                                summary.status,
                            )

        capacity = self.config.runtime.max_workers - len(self.futures)
        if capacity <= 0:
            return
        running_project_ids = {task.project_id for task in self.futures.values()}
        for summary in projects:
            if capacity <= 0:
                break
            project_tasks = [task for task in self.futures.values() if task.project_id == summary.id]
            if summary.id not in running_project_ids and len(running_project_ids) >= self.config.runtime.max_running_projects:
                continue
            if summary.status != "active" or len(project_tasks) >= self.config.runtime.max_project_workers:
                continue
            decide_in_flight = any(task.task_type == "decide" for task in project_tasks)
            project = self.client.get_project(summary.id)
            capabilities = self.client.list_capabilities(summary.id)
            step_retry_counts = getattr(self, "_step_retry_count", {})
            step_retry_times = getattr(self, "_step_retry_at", {})
            for step in project.steps:
                if step.to is not None or step.abandoned:
                    step_retry_counts.pop(step.id, None)
                    step_retry_times.pop(step.id, None)
            open_steps = [step for step in project.steps if step.to is None and not step.abandoned]
            claimable = [step for step in open_steps if step.worker is None]
            signature = (
                tuple((fact.id, fact.description) for fact in project.facts),
                tuple((step.id, step.to, step.abandoned) for step in project.steps),
                tuple((goal.id, goal.status) for goal in project.goals),
                tuple((hint.id, hint.content) for hint in project.hints),
            )
            now = time.monotonic()
            last_signatures = getattr(self, "_last_signature", None)
            signature_times = getattr(self, "_signature_since", None)
            starvation_times = getattr(self, "_last_starvation_at", None)
            if last_signatures is None:
                self._last_signature = last_signatures = {}
            if signature_times is None:
                self._signature_since = signature_times = {}
            if starvation_times is None:
                self._last_starvation_at = starvation_times = {}
            if last_signatures.get(summary.id) != signature:
                last_signatures[summary.id] = signature
                signature_times[summary.id] = now
            no_progress = bool(open_steps) and (
                now - signature_times.get(summary.id, now)
            ) >= STARVATION_NO_PROGRESS_SECS
            starving = no_progress and (
                now - starvation_times.get(summary.id, 0.0)
            ) >= STARVATION_COOLDOWN_SECS
            needs_decide = (
                not project.steps
                or (not claimable and self.last_decided.get(summary.id) != signature)
                or starving
            )
            if needs_decide and not decide_in_flight:
                retry_map = getattr(self, "_decide_retry_at", {})
                retry_at = retry_map.get(summary.id, 0)
                if retry_at and time.monotonic() < retry_at:
                    continue  # Backing off after a failed Decide
                worker = self._worker("decide")
                if worker is None:
                    continue
                execute_capacity = self._worker_capacity(
                    "execute", reserved_worker_name=worker.name,
                )
                graph = build_decision_context(
                    project,
                    capabilities=capabilities,
                    worker_capacity=execute_capacity,
                )
                claim = self.client.claim_decide(summary.id, worker.name, "initial" if not project.steps else "graph")
                if not claim.ok:
                    continue
                identity = DecisionIdentity.from_headers(claim.headers)
                self.client.get_decision_snapshot(summary.id, identity)  # verify the claim's frozen input exists
                cancellation = TaskCancellation()
                LOG.info(
                    "cost component=graph size=%d duration_ms=0",
                    len(graph.encode("utf-8")),
                )
                future = self.executor.submit(
                    run_decide_task, self.config, self.client, self.manager, project, graph,
                    worker, cancellation, identity=identity,
                )
                self.futures[future] = RunningTask(summary.id, "decide", worker.name, cancellation)
                running_project_ids.add(summary.id)
                if not hasattr(self, '_pending_decide_signatures'):
                    self._pending_decide_signatures = {}
                self._pending_decide_signatures[summary.id] = signature
                if starving:
                    starvation_times[summary.id] = now
                capacity -= 1
                continue
            for step in sorted(claimable, key=lambda item: (-item.priority, item.created_at)):
                if capacity <= 0 or len(project_tasks) >= self.config.runtime.max_project_workers:
                    break
                if time.monotonic() < step_retry_times.get(step.id, 0.0):
                    continue
                worker = self._worker("execute")
                if worker is None:
                    break
                execute_context = build_execute_context(project, step, capabilities=capabilities)
                claim = self.client.claim_step(summary.id, step.id, worker.name, f"claim-{summary.id}-{step.id}")
                if not claim.ok:
                    continue
                identity = ExecuteIdentity.from_headers(claim.headers)
                cancellation = TaskCancellation()
                future = self.executor.submit(
                    run_execute_task, self.config, self.client, self.manager, project,
                    execute_context, step, worker,
                    cancellation, identity=identity,
                )
                task = RunningTask(
                    summary.id, "execute", worker.name, cancellation, step_id=step.id,
                )
                self.futures[future] = task
                project_tasks.append(task)
                running_project_ids.add(summary.id)
                capacity -= 1
