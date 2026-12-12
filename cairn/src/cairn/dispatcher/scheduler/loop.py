from __future__ import annotations

import logging
import os
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timezone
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
        self._last_decided_breakthrough: dict[str, tuple] = {}
        self._pending_decide_breakthrough: dict[str, tuple] = {}
        self._decide_retry_at: dict[str, float] = {}
        self._decide_retry_count: dict[str, int] = {}
        self._decide_waiting: dict[str, dict] = {}
        self._decide_dispatched_state: dict[str, set] = {}
        self._decide_dispatched_at: dict[str, float] = {}
        self._decide_backlog: dict[str, int] = {}
        self._last_scheduler_state_signature: tuple | None = None
        self._last_scheduler_report_at = 0.0
        self._last_signature: dict[str, tuple] = {}
        self._signature_since: dict[str, float] = {}
        self._last_starvation_at: dict[str, float] = {}
        self._step_retry_count: dict[str, int] = {}
        self._step_retry_at: dict[str, float] = {}
        self._retry_cap_warned_steps: set[tuple[str, str]] = set()
        self._cleaned_inactive_projects: dict[str, str] = {}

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
                pending_breakthroughs = getattr(self, "_pending_decide_breakthrough", {})
                breakthrough_sig = pending_breakthroughs.pop(pid, None)
                getattr(self, "_decide_dispatched_at", {}).pop(pid, None)
                if result == "success":
                    if sig is not None:
                        self.last_decided[pid] = sig
                    if breakthrough_sig is not None:
                        if not hasattr(self, "_last_decided_breakthrough"):
                            self._last_decided_breakthrough = {}
                        self._last_decided_breakthrough[pid] = breakthrough_sig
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
        try:
            self._dispatch_projects()
        finally:
            self._report_scheduler_state()

    def _report_scheduler_state(self) -> None:
        """Report Decide queue visibility without affecting scheduling."""
        try:
            now = time.monotonic()
            waiting = getattr(self, "_decide_waiting", {})
            backlog = getattr(self, "_decide_backlog", {})
            dispatched_at = getattr(self, "_decide_dispatched_at", {})
            queue_signature = tuple(sorted(
                (project_id, entry["reason"])
                for project_id, entry in waiting.items()
            ))
            running_signature = tuple(sorted(
                (task.project_id, task.worker_name)
                for task in self.futures.values()
                if task.task_type == "decide"
            ))
            signature = (
                queue_signature,
                running_signature,
                self.config.runtime.max_workers,
                len(self.futures),
            )
            last_signature = getattr(self, "_last_scheduler_state_signature", None)
            last_report_at = getattr(self, "_last_scheduler_report_at", 0.0)
            if signature == last_signature and now - last_report_at < 5.0:
                return

            state = {
                "reported_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "decide_queue": [
                    {
                        "project_id": project_id,
                        "reason": entry["reason"],
                        "wait_seconds": round(max(0.0, now - entry["since"]), 1),
                        "backlog": backlog.get(project_id, 0),
                    }
                    for project_id, entry in sorted(waiting.items())
                ],
                "decide_running": [
                    {
                        "project_id": task.project_id,
                        "worker": task.worker_name,
                        "running_seconds": round(
                            max(0.0, now - dispatched_at.get(task.project_id, now)), 1
                        ),
                        "backlog": backlog.get(task.project_id, 0),
                    }
                    for task in self.futures.values()
                    if task.task_type == "decide"
                ],
                "worker_capacity": {
                    "total": self.config.runtime.max_workers,
                    "busy": len(self.futures),
                },
            }
            result = self.client.report_scheduler_state(state)
            if result is not None and not result.ok:
                LOG.debug("scheduler state report failed status=%s", result.status_code)
                return
            self._last_scheduler_state_signature = signature
            self._last_scheduler_report_at = now
        except Exception:
            LOG.debug("scheduler state report failed", exc_info=True)

    def _dispatch_projects(self) -> None:
        projects = self.client.list_projects()
        cleaned_inactive = getattr(self, "_cleaned_inactive_projects", None)
        if cleaned_inactive is None:
            self._cleaned_inactive_projects = cleaned_inactive = {}
        for summary in projects:
            if summary.status != "active":
                for attr in (
                    "last_decided", "_decide_retry_at", "_decide_retry_count",
                    "_pending_decide_signatures", "_last_decided_breakthrough",
                    "_pending_decide_breakthrough", "_decide_waiting", "_last_signature",
                    "_signature_since", "_last_starvation_at",
                    "_decide_dispatched_state", "_decide_dispatched_at", "_decide_backlog",
                ):
                    d = getattr(self, attr, None)
                    if d is not None:
                        d.pop(summary.id, None)
                project_tasks = [
                    task for task in self.futures.values() if task.project_id == summary.id
                ]
                for task in project_tasks:
                    task.cancellation.cancel(f"project {summary.status}")
                if not project_tasks and cleaned_inactive.get(summary.id) != summary.status:
                    needs_cleanup = (
                        self.manager.needs_completed_cleanup(summary.id)
                        if summary.status == "completed"
                        else self.manager.needs_stopped_cleanup(summary.id)
                    )
                    if not needs_cleanup:
                        cleaned_inactive[summary.id] = summary.status
                    else:
                        cleanup = (
                            self.manager.cleanup_completed
                            if summary.status == "completed"
                            else self.manager.cleanup_stopped
                        )
                        if cleanup(summary.id):
                            cleaned_inactive[summary.id] = summary.status
                        else:
                            LOG.warning(
                                "project cleanup incomplete project=%s status=%s",
                                summary.id,
                                summary.status,
                            )
            else:
                cleaned_inactive.pop(summary.id, None)

        capacity = self.config.runtime.max_workers - len(self.futures)
        running_project_ids = {task.project_id for task in self.futures.values()}
        for summary in projects:
            if summary.status != "active":
                continue
            project_tasks = [task for task in self.futures.values() if task.project_id == summary.id]
            scheduling_allowed = (
                len(project_tasks) < self.config.runtime.max_project_workers
                and (
                    summary.id in running_project_ids
                    or len(running_project_ids) < self.config.runtime.max_running_projects
                )
            )
            decide_in_flight = any(task.task_type == "decide" for task in project_tasks)
            project = self.client.get_project(summary.id)
            dispatched_state = getattr(self, "_decide_dispatched_state", None)
            if dispatched_state is None:
                dispatched_state = self._decide_dispatched_state = {}
            if summary.id in dispatched_state:
                concluded_now = {step.id for step in project.steps if step.to is not None}
                backlog_map = getattr(self, "_decide_backlog", None)
                if backlog_map is None:
                    backlog_map = self._decide_backlog = {}
                backlog_map[summary.id] = len(concluded_now - dispatched_state[summary.id])
            capabilities = self.client.list_capabilities(summary.id)
            step_retry_counts = getattr(self, "_step_retry_count", {})
            step_retry_times = getattr(self, "_step_retry_at", {})
            for step in project.steps:
                if step.to is not None or step.abandoned:
                    step_retry_counts.pop(step.id, None)
                    step_retry_times.pop(step.id, None)
            open_steps = [step for step in project.steps if step.to is None and not step.abandoned]
            abandoned_step_ids = {step.id for step in project.steps if step.abandoned}
            if abandoned_step_ids:
                for task in project_tasks:
                    if task.task_type == "execute" and task.step_id in abandoned_step_ids:
                        task.cancellation.cancel("step abandoned")
            claimable = [step for step in open_steps if step.worker is None]
            warned_steps = getattr(self, "_retry_cap_warned_steps", set())
            self._retry_cap_warned_steps = warned_steps
            recovery_attempts = getattr(
                getattr(getattr(self.config, "tasks", None), "execute", None),
                "recovery_attempts",
                3,
            )
            dispatchable = []
            for step in claimable:
                failure_count = getattr(step, "failure_count", None) or 0
                step_key = (summary.id, step.id)
                if failure_count >= recovery_attempts:
                    if step_key not in warned_steps:
                        LOG.warning(
                            "automatic execute retry cap reached project=%s step=%s "
                            "failure_count=%d reason=%s",
                            summary.id, step.id, failure_count,
                            getattr(step, "failure_reason", None),
                        )
                        warned_steps.add(step_key)
                    continue
                warned_steps.discard(step_key)
                dispatchable.append(step)

            signature = (
                tuple((fact.id, fact.description) for fact in project.facts),
                tuple(
                    (step.id, step.to, step.abandoned, getattr(step, "failure_count", None) or 0)
                    for step in project.steps
                    if step.to is not None
                    or step.abandoned
                    or (getattr(step, "failure_count", None) or 0) > 0
                ),
                tuple((goal.id, goal.status) for goal in project.goals),
                tuple((hint.id, hint.content) for hint in project.hints),
            )
            supported_facts = tuple(
                fact.id for fact in project.facts
                if getattr(fact, "test_result", None) == "supported"
            )
            finding_ids = tuple(
                finding.id for finding in (getattr(project, "findings", None) or ())
                if getattr(finding, "severity", None) in {"critical", "high", "medium"}
            )
            capability_ids = tuple(
                capability.id for capability in (capabilities or ())
                if getattr(capability, "type", None) != "other"
            )
            breakthrough_sig = (supported_facts, finding_ids, capability_ids)
            has_breakthrough = bool(supported_facts or finding_ids or capability_ids)
            last_breakthrough = getattr(self, "_last_decided_breakthrough", {}).get(summary.id)
            breakthrough_pending = has_breakthrough and breakthrough_sig != last_breakthrough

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
                not open_steps
                or (not dispatchable and self.last_decided.get(summary.id) != signature)
                or breakthrough_pending
                or starving
            )
            waiting = getattr(self, "_decide_waiting", None)
            if waiting is None:
                self._decide_waiting = waiting = {}
            if not needs_decide:
                waiting.pop(summary.id, None)
            else:
                retry_at = getattr(self, "_decide_retry_at", {}).get(summary.id, 0)
                if retry_at and now < retry_at:
                    entry = waiting.setdefault(summary.id, {"since": now, "reason": "backoff"})
                    entry["reason"] = "backoff"
                elif decide_in_flight:
                    entry = waiting.setdefault(summary.id, {"since": now, "reason": "in_flight"})
                    entry["reason"] = "in_flight"
                else:
                    worker = self._worker("decide")
                    if worker is None or capacity <= 0 or not scheduling_allowed:
                        entry = waiting.setdefault(summary.id, {"since": now, "reason": "no_worker"})
                        entry["reason"] = "no_worker"
                    else:
                        execute_capacity = self._worker_capacity(
                            "execute", reserved_worker_name=worker.name,
                        )
                        graph = build_decision_context(
                            project,
                            capabilities=capabilities,
                            worker_capacity=execute_capacity,
                            graph_age_seconds=now - signature_times.get(summary.id, now),
                        )
                        claim = self.client.claim_decide(
                            summary.id, worker.name, "initial" if not project.steps else "graph",
                        )
                        if not claim.ok:
                            entry = waiting.setdefault(
                                summary.id, {"since": now, "reason": "in_flight"},
                            )
                            entry["reason"] = "in_flight"
                        else:
                            identity = DecisionIdentity.from_headers(claim.headers)
                            self.client.get_decision_snapshot(
                                summary.id, identity,
                            )  # verify the claim's frozen input exists
                            cancellation = TaskCancellation()
                            LOG.info(
                                "cost component=graph size=%d duration_ms=0",
                                len(graph.encode("utf-8")),
                            )
                            future = self.executor.submit(
                                run_decide_task, self.config, self.client, self.manager, project, graph,
                                worker, cancellation, identity=identity,
                            )
                            decide_task = RunningTask(
                                summary.id, "decide", worker.name, cancellation,
                            )
                            self.futures[future] = decide_task
                            project_tasks.append(decide_task)
                            running_project_ids.add(summary.id)
                            waiting.pop(summary.id, None)
                            if not hasattr(self, "_pending_decide_signatures"):
                                self._pending_decide_signatures = {}
                            self._pending_decide_signatures[summary.id] = signature
                            if not hasattr(self, "_pending_decide_breakthrough"):
                                self._pending_decide_breakthrough = {}
                            self._pending_decide_breakthrough[summary.id] = breakthrough_sig
                            if not hasattr(self, "_decide_dispatched_state"):
                                self._decide_dispatched_state = {}
                            if not hasattr(self, "_decide_dispatched_at"):
                                self._decide_dispatched_at = {}
                            if not hasattr(self, "_decide_backlog"):
                                self._decide_backlog = {}
                            self._decide_dispatched_state[summary.id] = {
                                step.id for step in project.steps if step.to is not None
                            }
                            self._decide_dispatched_at[summary.id] = now
                            self._decide_backlog[summary.id] = 0
                            if starving:
                                starvation_times[summary.id] = now
                            capacity -= 1
            for step in sorted(dispatchable, key=lambda item: (-item.priority, item.created_at)):
                if (
                    capacity <= 0
                    or not scheduling_allowed
                    or len(project_tasks) >= self.config.runtime.max_project_workers
                ):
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
