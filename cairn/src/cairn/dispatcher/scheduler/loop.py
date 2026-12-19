from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from cairn.dispatcher.config import DispatchConfig, LocalConfig
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import CairnClient, DecisionIdentity, ExecuteIdentity
from cairn.dispatcher.prompting import (
    build_decision_context,
    build_execute_context,
    resolve_prompt_group,
)
from cairn.server.models import is_informational_finding_kind
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.session_export import (
    LiveSnapshotState,
    retry_pending_exports,
    snapshot_active_exports,
    sweep_live_snapshots,
)
from cairn.dispatcher.scheduler.worker_select import choose_worker
from cairn.dispatcher.tasks.decide import run_decide_task
from cairn.dispatcher.tasks.execute import run_execute_task


LOG = logging.getLogger(__name__)

STARVATION_NO_PROGRESS_SECS = 900
STARVATION_COOLDOWN_SECS = 600
# Ready-work buffer. Kept at 4 for the Phase 3 cap raise (8→10→12); bump to 5
# only after evidence-review telemetry shows stale queued steps are pruned.
DECIDE_READY_BUFFER = 4
DECIDE_COOLDOWN_BASE_SECS = 60.0
DECIDE_COOLDOWN_MAX_SECS = 900.0
DECIDE_COOLDOWN_MAX_STREAK = 4
EVIDENCE_REVIEW_FLOOR_SECS = 30.0
STRATEGIC_REVIEW_NEGATIVE_FACTS = 8
STRATEGIC_REVIEW_TOTAL_FACTS = 50
STRATEGIC_REVIEW_CONCLUDED_STEPS = 40
STRATEGIC_REVIEW_MAX_ATTEMPTS = 3
STRATEGIC_REVIEW_COOLDOWN_SECS = 600.0
LIVE_SNAPSHOT_POLL_SECONDS = 2.0
LIVE_SNAPSHOT_SWEEP_MAX_ENTRIES = 8
LIVE_SNAPSHOT_SWEEP_MAX_SECONDS = 1.0
LIVE_SNAPSHOT_SHUTDOWN_GRACE_SECONDS = 5.0
_LIVE_SNAPSHOT_GUARD = threading.Lock()
_LIVE_SNAPSHOT_THREAD: threading.Thread | None = None


def _strategic_review_snapshot(project) -> dict[str, int]:
    facts = {
        fact.id: fact
        for fact in (getattr(project, "facts", None) or [])
        if getattr(fact, "id", None) != "origin"
        and not getattr(fact, "interim", False)
        and getattr(fact, "kind", None) != "execution_error"
    }
    negative = sum(
        1 for fact in facts.values()
        if getattr(fact, "test_result", None) in {"not_observed", "inconclusive"}
    )
    concluded_steps = {
        getattr(step, "id", None)
        for step in (getattr(project, "steps", None) or [])
        if getattr(step, "id", None)
        and (getattr(step, "to", None) is not None or getattr(step, "to_fact_id", None) is not None)
        and not getattr(step, "abandoned", False)
    }
    return {"negative": negative, "fact": len(facts), "step": len(concluded_steps)}


def _strategic_review_failure(loop, project_id: str, snapshot: dict[str, int]) -> None:
    attempts_map = getattr(loop, "_strategic_review_attempts", None)
    if attempts_map is None:
        attempts_map = loop._strategic_review_attempts = {}
    attempts = attempts_map.get(project_id, 0) + 1
    if attempts >= STRATEGIC_REVIEW_MAX_ATTEMPTS:
        baseline_map = getattr(loop, "_strategic_review_baseline", None)
        if baseline_map is None:
            baseline_map = loop._strategic_review_baseline = {}
        baseline_map[project_id] = snapshot
        attempts_map.pop(project_id, None)
        LOG.warning(
            "strategic review attempts exhausted project=%s attempts=%d; flagged snapshot consumed",
            project_id, attempts,
        )
    else:
        attempts_map[project_id] = attempts
        LOG.warning(
            "strategic review failed project=%s attempt=%d/%d; will retry at next eligible Decide",
            project_id, attempts, STRATEGIC_REVIEW_MAX_ATTEMPTS,
        )


def _strategic_review_due(baseline: dict[str, int], snapshot: dict[str, int]) -> bool:
    return any(
        max(0, snapshot.get(key, 0) - baseline.get(key, 0)) >= threshold
        for key, threshold in (
            ("negative", STRATEGIC_REVIEW_NEGATIVE_FACTS),
            ("fact", STRATEGIC_REVIEW_TOTAL_FACTS),
            ("step", STRATEGIC_REVIEW_CONCLUDED_STEPS),
        )
    )


def _live_snapshot_worker(loop: "DispatcherLoop", stop_event: threading.Event) -> None:
    state = LiveSnapshotState()
    try:
        while not stop_event.is_set():
            manager = loop.manager
            try:
                snapshot_active_exports(manager, state=state, cancel_event=stop_event)
            except Exception:
                LOG.warning("live snapshot pass failed", exc_info=True)
            try:
                sweep_live_snapshots(
                    manager, state=state,
                    max_entries=LIVE_SNAPSHOT_SWEEP_MAX_ENTRIES,
                    max_seconds=LIVE_SNAPSHOT_SWEEP_MAX_SECONDS,
                    cancel_event=stop_event,
                )
            except Exception:
                LOG.warning("live snapshot sweep failed", exc_info=True)
            stop_event.wait(LIVE_SNAPSHOT_POLL_SECONDS)
    finally:
        global _LIVE_SNAPSHOT_THREAD
        with _LIVE_SNAPSHOT_GUARD:
            if _LIVE_SNAPSHOT_THREAD is threading.current_thread():
                _LIVE_SNAPSHOT_THREAD = None


def _decide_low_water(project_limit: int) -> int:
    """Ready-queue low-water mark: max(3, ceil(limit / 4)) (3 at caps 8, 10 and 12)."""
    return max(3, (project_limit + 3) // 4)


@dataclass(frozen=True)
class CapacitySnapshot:
    """Single source of truth for per-project execute capacity accounting.

    ``occupied`` is the set-union of locally running execute step IDs and
    server-claimed open step IDs (the intentional correction over the old
    ``max(local, claimed)`` heuristic, which undercounted partial overlaps).
    ``unmatched_claimed`` counts claimed steps with no matching local future
    (observability only — never discounted: lease sweeping is authoritative).
    ``report_total`` is the header ceiling (min of global and project limits);
    ``free`` and admission use the raw ``project_limit`` so the two constraints
    stay separate. ``project_limit`` is an EXECUTE-only project quota: decide
    does not consume it, so ``running_decide`` is observability only — execute
    admission checks ``occupied >= project_limit`` without it.
    ``proposal_headroom`` is the refill budget ``max(0, project_limit + buffer -
    occupied - queued_ready)`` — it is a planning target (includes the ready-work
    buffer) independent of current worker availability, and it must never be
    used for execution admission (that is what ``free`` is for). Recompute at
    each consumer point — never reuse across dispatches.
    """

    project_id: str
    project_limit: int
    report_total: int
    running: int
    running_decide: int
    claimed: int
    unmatched_claimed: int
    occupied: int
    queued_ready: int
    free: int
    proposal_headroom: int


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
        self._last_decided_breakthrough: dict[str, tuple] = {}
        self._pending_decide_breakthrough: dict[str, tuple] = {}
        self._pending_decide_requested: dict[str, int] = {}
        self._pending_decide_stats: dict[str, dict] = {}
        self._pending_decide_rev: dict[str, int] = {}
        self._decide_cooldown_until: dict[str, float] = {}
        self._decide_low_yield_streak: dict[str, int] = {}
        self._last_decide_end: dict[str, float] = {}
        self._seen_fact_ids: dict[str, set] = {}
        self._evidence_rev: dict[str, int] = {}
        self._evidence_reviewed_rev: dict[str, int] = {}
        self._strategic_review_baseline: dict[str, dict[str, int]] = {}
        self._strategic_review_pending: dict[str, dict[str, int]] = {}
        self._strategic_review_attempts: dict[str, int] = {}
        self._strategic_review_last_at: dict[str, float] = {}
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
        self._pending_starvation_prev: dict[str, float | None] = {}
        self._step_retry_count: dict[tuple[str, str], int] = {}
        self._step_retry_at: dict[tuple[str, str], float] = {}
        self._retry_cap_warned_steps: set[tuple[str, str]] = set()
        self._cleaned_inactive_projects: dict[str, str] = {}
        self._pending_deleted_cleanups: set[str] = set()
        self._live_snapshot_stop: threading.Event | None = None
        self._live_snapshot_thread: threading.Thread | None = None

    def _start_live_snapshot_worker(self) -> None:
        runtime = getattr(self.config, "runtime", None)
        if getattr(runtime, "execution", None) != "container":
            return
        manager = self.manager
        if not getattr(manager, "supports_session_ledger", False):
            return
        if not (
            callable(getattr(manager, "container_name", None))
            and callable(getattr(manager, "container_interlock", None))
            and callable(getattr(manager, "get_container_by_id", None))
        ):
            return
        global _LIVE_SNAPSHOT_THREAD
        with _LIVE_SNAPSHOT_GUARD:
            if _LIVE_SNAPSHOT_THREAD is not None and _LIVE_SNAPSHOT_THREAD.is_alive():
                LOG.warning("live snapshot worker already active; not starting another")
                return
            stop_event = threading.Event()
            thread = threading.Thread(
                target=_live_snapshot_worker,
                args=(self, stop_event),
                name="cairn-live-snapshot",
                daemon=True,
            )
            self._live_snapshot_stop = stop_event
            self._live_snapshot_thread = thread
            _LIVE_SNAPSHOT_THREAD = thread
            thread.start()

    def close(self) -> None:
        stop_event = getattr(self, "_live_snapshot_stop", None)
        thread = getattr(self, "_live_snapshot_thread", None)
        if stop_event is not None:
            stop_event.set()
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=LIVE_SNAPSHOT_SHUTDOWN_GRACE_SECONDS)
        for task in list(self.futures.values()):
            try:
                task.cancellation.cancel("dispatcher shutdown")
            except Exception:
                pass
        self.executor.shutdown(wait=True)
        if thread is not None and thread.is_alive():
            LOG.warning("live snapshot worker still active at shutdown; leaving manager open")
        else:
            self.manager.close()
        self.client.close()

    def run(self, once: bool = False) -> None:
        try:
            self._start_live_snapshot_worker()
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
            if task.task_type == "decide":
                pid = task.project_id
                pending_breakthroughs = getattr(self, "_pending_decide_breakthrough", {})
                breakthrough_sig = pending_breakthroughs.pop(pid, None)
                requested = getattr(self, "_pending_decide_requested", {}).pop(pid, None)
                stats = getattr(self, "_pending_decide_stats", {}).pop(pid, None)
                pending_rev = getattr(self, "_pending_decide_rev", {}).pop(pid, None)
                pending_review = getattr(self, "_strategic_review_pending", {}).pop(pid, None)
                pending_starvation = getattr(self, "_pending_starvation_prev", {})
                had_starvation = pid in pending_starvation
                prev_starvation = pending_starvation.pop(pid, None)
                getattr(self, "_decide_dispatched_at", {}).pop(pid, None)
                last_end = getattr(self, "_last_decide_end", None)
                if last_end is None:
                    last_end = self._last_decide_end = {}
                last_end[pid] = time.monotonic()
                if result == "success":
                    if pending_review is not None:
                        baseline_map = getattr(self, "_strategic_review_baseline", None)
                        if baseline_map is None:
                            baseline_map = self._strategic_review_baseline = {}
                        baseline_map[pid] = pending_review
                        getattr(self, "_strategic_review_attempts", {}).pop(pid, None)
                    if breakthrough_sig is not None:
                        if not hasattr(self, "_last_decided_breakthrough"):
                            self._last_decided_breakthrough = {}
                        self._last_decided_breakthrough[pid] = breakthrough_sig
                    if pending_rev is not None:
                        reviewed_map = getattr(self, "_evidence_reviewed_rev", None)
                        if reviewed_map is None:
                            reviewed_map = self._evidence_reviewed_rev = {}
                        reviewed_map[pid] = pending_rev
                    self._decide_retry_count.pop(pid, None)
                    self._decide_retry_at.pop(pid, None)
                    self._record_decide_completion(pid, requested, stats)
                    created_steps = stats.get("created_steps") if isinstance(stats, dict) else None
                    LOG.info(
                        "decide completed project=%s requested=%s created=%s",
                        pid, requested, created_steps,
                    )
                elif task.cancellation.is_cancelled:
                    if pending_review is not None:
                        _strategic_review_failure(self, pid, pending_review)
                    if had_starvation:
                        starvation_map = getattr(self, "_last_starvation_at", None)
                        if starvation_map is not None:
                            if prev_starvation is None:
                                starvation_map.pop(pid, None)
                            else:
                                starvation_map[pid] = prev_starvation
                else:
                    if had_starvation:
                        starvation_map = getattr(self, "_last_starvation_at", None)
                        if starvation_map is not None:
                            if prev_starvation is None:
                                starvation_map.pop(pid, None)
                            else:
                                starvation_map[pid] = prev_starvation
                    if pending_review is not None:
                        _strategic_review_failure(self, pid, pending_review)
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
                step_key = (task.project_id, task.step_id)
                if result == "success":
                    retry_counts.pop(step_key, None)
                    retry_times.pop(step_key, None)
                elif not task.cancellation.is_cancelled:
                    count = retry_counts.get(step_key, 0) + 1
                    retry_counts[step_key] = count
                    backoff = min(3 * (2 ** count), 60)
                    retry_times[step_key] = time.monotonic() + backoff
                    LOG.warning(
                        "execute failed project=%s step=%s result=%s backoff=%.0fs",
                        task.project_id, task.step_id, result, backoff,
                    )

    def _record_decide_completion(
        self, pid: str, requested: int | None, stats: dict | None,
    ) -> None:
        """Update the low-yield streak and post-completion cooldown for a successful decide.

        ``requested`` is the proposal ceiling at dispatch (min(proposal_headroom,
        max_steps)); ``created`` is the post-dedup accepted step count reported by
        the commit. Any positive creation resets the streak; only a zero-yield
        completion escalates it. A zero-request completion (maintenance/review-only
        decide) is not measured: it leaves both the streak and any existing
        cooldown untouched.
        """
        if not (isinstance(requested, int) and requested > 0):
            return
        streak_map = getattr(self, "_decide_low_yield_streak", None)
        if streak_map is None:
            streak_map = self._decide_low_yield_streak = {}
        cooldown_map = getattr(self, "_decide_cooldown_until", None)
        if cooldown_map is None:
            cooldown_map = self._decide_cooldown_until = {}
        created = stats.get("created_steps") if isinstance(stats, dict) else None
        if isinstance(created, int):
            if created > 0:
                streak_map[pid] = 0
            else:
                streak_map[pid] = min(
                    streak_map.get(pid, 0) + 1, DECIDE_COOLDOWN_MAX_STREAK
                )
        streak = streak_map.get(pid, 0)
        delay = min(DECIDE_COOLDOWN_MAX_SECS, DECIDE_COOLDOWN_BASE_SECS * (2 ** streak))
        cooldown_map[pid] = time.monotonic() + delay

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

    def _capacity_snapshot(
        self,
        project_id: str,
        *,
        open_steps,
        dispatchable,
        reserved_worker_name: str | None = None,
    ) -> CapacitySnapshot:
        counts = self._counts()
        reserved_slots = 0
        if reserved_worker_name is not None:
            counts[reserved_worker_name] = counts.get(reserved_worker_name, 0) + 1
            reserved_slots = 1
        workers = [
            worker for worker in self.config.workers
            if worker.enabled and "execute" in worker.task_types
        ]
        global_total = min(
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
        project_limit = self.config.runtime.max_project_workers
        running_ids = set()
        running_decide = 0
        for task in self.futures.values():
            if task.project_id != project_id:
                continue
            if task.task_type == "execute":
                if task.step_id is not None:
                    running_ids.add(task.step_id)
            else:
                running_decide += 1
        claimed_ids = {step.id for step in open_steps if step.worker is not None}
        occupied = len(running_ids | claimed_ids)
        free = max(0, min(worker_idle, global_idle, project_limit - occupied))
        return CapacitySnapshot(
            project_id=project_id,
            project_limit=project_limit,
            report_total=min(global_total, project_limit),
            running=len(running_ids),
            running_decide=running_decide,
            claimed=len(claimed_ids),
            unmatched_claimed=len(claimed_ids - running_ids),
            occupied=occupied,
            queued_ready=len(dispatchable),
            free=free,
            proposal_headroom=max(
                0, project_limit + DECIDE_READY_BUFFER - occupied - len(dispatchable)
            ),
        )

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
                    "busy_execute": sum(
                        1 for task in self.futures.values() if task.task_type == "execute"
                    ),
                    "busy_decide": sum(
                        1 for task in self.futures.values() if task.task_type == "decide"
                    ),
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

    def _clear_project_state(self, project_id: str) -> None:
        for attr in (
            "_decide_retry_at", "_decide_retry_count",
            "_last_decided_breakthrough", "_pending_decide_breakthrough",
            "_pending_decide_requested", "_pending_decide_stats",
            "_pending_decide_rev",
            "_decide_cooldown_until", "_decide_low_yield_streak",
            "_last_decide_end",
            "_seen_fact_ids", "_evidence_rev", "_evidence_reviewed_rev",
            "_strategic_review_baseline", "_strategic_review_pending",
            "_strategic_review_attempts", "_strategic_review_last_at",
            "_decide_waiting", "_last_signature",
            "_signature_since", "_last_starvation_at", "_pending_starvation_prev",
            "_decide_dispatched_state", "_decide_dispatched_at", "_decide_backlog",
        ):
            d = getattr(self, attr, None)
            if d is not None:
                d.pop(project_id, None)
        for attr in ("_step_retry_count", "_step_retry_at"):
            d = getattr(self, attr, None)
            if d is not None:
                for key in [k for k in d if isinstance(k, tuple) and k[0] == project_id]:
                    d.pop(key, None)
        warned = getattr(self, "_retry_cap_warned_steps", None)
        if warned is not None:
            warned.difference_update({key for key in warned if key[0] == project_id})

    def _release_decide_claim(self, project_id: str, worker_name: str, identity: DecisionIdentity) -> None:
        try:
            try:
                self.client.release_decide(project_id, worker_name, identity=identity, status="failed")
            except TypeError:
                self.client.release_decide(project_id, worker_name)
        except Exception:
            LOG.exception("post-claim decide release failed project=%s", project_id)

    def _dispatch_projects(self) -> None:
        if getattr(getattr(getattr(self, "config", None), "runtime", None), "execution", None) == "container":
            try:
                retry_pending_exports(self.manager)
            except Exception:
                LOG.exception("pending session export retry failed")
        projects = self.client.list_projects()
        known_project_ids = {summary.id for summary in projects}
        cleaned_inactive = getattr(self, "_cleaned_inactive_projects", None)
        if cleaned_inactive is None:
            self._cleaned_inactive_projects = cleaned_inactive = {}

        pending_deleted = getattr(self, "_pending_deleted_cleanups", None)
        if pending_deleted is None:
            self._pending_deleted_cleanups = pending_deleted = set()

        # Cancel in-flight tasks and prune state for projects that were deleted.
        stale_project_ids = {
            task.project_id for task in self.futures.values()
            if task.project_id not in known_project_ids
        } | {
            pid for pid in list(cleaned_inactive)
            if pid not in known_project_ids
        } | {
            pid for pid in list(pending_deleted)
            if pid not in known_project_ids
        }
        for stale_pid in stale_project_ids:
            self._clear_project_state(stale_pid)
            cleaned_inactive.pop(stale_pid, None)
            stale_tasks = [task for task in self.futures.values() if task.project_id == stale_pid]
            for task in stale_tasks:
                task.cancellation.cancel("project deleted")
            if stale_tasks:
                pending_deleted.add(stale_pid)
            elif hasattr(self.manager, "cleanup_completed"):
                try:
                    if self.manager.cleanup_completed(stale_pid):
                        pending_deleted.discard(stale_pid)
                    else:
                        pending_deleted.add(stale_pid)
                except Exception:
                    pending_deleted.add(stale_pid)
                    LOG.warning("deleted project cleanup failed project=%s", stale_pid, exc_info=True)
            else:
                pending_deleted.discard(stale_pid)

        for summary in projects:
            if summary.status != "active":
                self._clear_project_state(summary.id)
                project_tasks = [
                    task for task in self.futures.values() if task.project_id == summary.id
                ]
                for task in project_tasks:
                    task.cancellation.cancel(f"project {summary.status}")
                if not project_tasks and cleaned_inactive.get(summary.id) != summary.status:
                    try:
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
                    except Exception:
                        LOG.exception("inactive project cleanup failed project=%s", summary.id)
            else:
                cleaned_inactive.pop(summary.id, None)

        capacity = self.config.runtime.max_workers - len(self.futures)
        running_project_ids = {task.project_id for task in self.futures.values()}
        for summary in projects:
            if summary.status != "active":
                continue
            try:
                capacity = self._dispatch_single_project(summary, capacity, running_project_ids)
            except Exception:
                LOG.exception("project dispatch failed project=%s; continuing other projects", summary.id)

    def _dispatch_single_project(
        self, summary, capacity: int, running_project_ids: set[str],
    ) -> int:
        project_tasks = [task for task in self.futures.values() if task.project_id == summary.id]
        project_slot_allowed = (
            summary.id in running_project_ids
            or len(running_project_ids) < self.config.runtime.max_running_projects
        )
        decide_in_flight = any(task.task_type == "decide" for task in project_tasks)
        project = self.client.get_project(summary.id)
        strategic_baseline = getattr(self, "_strategic_review_baseline", None)
        if strategic_baseline is None:
            strategic_baseline = self._strategic_review_baseline = {}
        strategic_snapshot = _strategic_review_snapshot(project)
        if summary.id not in strategic_baseline:
            strategic_baseline[summary.id] = strategic_snapshot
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
        active_goal_ids = {goal.id for goal in project.goals if goal.status == "active"}
        fact_ids = {fact.id for fact in project.facts}
        # Evidence revision: bump once per tick when new assessment-evidence facts
        # arrive (execution_error facts are infrastructure noise, not evidence).
        seen_fact_ids = getattr(self, "_seen_fact_ids", None)
        if seen_fact_ids is None:
            seen_fact_ids = self._seen_fact_ids = {}
        evidence_rev_map = getattr(self, "_evidence_rev", None)
        if evidence_rev_map is None:
            evidence_rev_map = self._evidence_rev = {}
        seen_facts = seen_fact_ids.get(summary.id)
        if seen_facts is None:
            seen_fact_ids[summary.id] = set(fact_ids)
            # Startup conservatism: pre-existing facts are marked unreviewed (rev 1)
            # until a successful decide consumes this baseline. Any backlog that is
            # or becomes dispatchable (including after lease expiry of a dead
            # predecessor's claims) therefore gets one fresh review.
            evidence_rev_map[summary.id] = evidence_rev_map.get(summary.id, 0) + 1
        else:
            new_evidence = any(
                fact.id not in seen_facts
                and getattr(fact, "kind", None) != "execution_error"
                for fact in project.facts
            )
            seen_facts.update(fact_ids)
            if new_evidence:
                evidence_rev_map[summary.id] = evidence_rev_map.get(summary.id, 0) + 1
        # Dispatch-time revalidation: an unclaimed step whose cited facts are gone
        # can never run; abandon it (best effort) and exclude it from dispatch this tick.
        for step in project.steps:
            if (
                step.to is None
                and not step.abandoned
                and step.worker is None
                and (getattr(step, "goal_id", None) is None or step.goal_id in active_goal_ids)
                and not set(getattr(step, "from_", None) or []) <= fact_ids
            ):
                missing = sorted(set(getattr(step, "from_", None) or []) - fact_ids)
                step.abandoned = True
                revalidation = self.client.update_step(
                    summary.id, step.id, abandoned=True, if_unclaimed=True,
                )
                if getattr(revalidation, "ok", False):
                    abandoned = getattr(getattr(revalidation, "data", None), "abandoned", True)
                    if abandoned is False:
                        LOG.warning(
                            "dispatch revalidation skipped abandon project=%s step=%s missing_facts=%s (claimed before PATCH)",
                            summary.id, step.id, ",".join(missing),
                        )
                    else:
                        LOG.info(
                            "dispatch revalidation abandoned stale step project=%s step=%s missing_facts=%s",
                            summary.id, step.id, ",".join(missing),
                        )
                else:
                    LOG.warning(
                        "dispatch revalidation abandon failed project=%s step=%s missing_facts=%s status=%s",
                        summary.id, step.id, ",".join(missing),
                        getattr(revalidation, "status_code", None),
                    )
        for step in project.steps:
            if step.to is not None or step.abandoned:
                step_retry_counts.pop((summary.id, step.id), None)
                step_retry_times.pop((summary.id, step.id), None)
        open_steps = [
            step for step in project.steps
            if step.to is None
            and not step.abandoned
            and (getattr(step, "goal_id", None) is None or step.goal_id in active_goal_ids)
        ]
        abandoned_step_ids = {step.id for step in project.steps if step.abandoned}
        inactive_goal_step_ids = {
            step.id for step in project.steps
            if getattr(step, "goal_id", None) and step.goal_id not in active_goal_ids
        }
        in_flight_step_tasks: dict[str, list[RunningTask]] = {}
        for task in project_tasks:
            if task.task_type == "execute" and task.step_id is not None:
                if task.step_id in abandoned_step_ids:
                    task.cancellation.cancel("step abandoned")
                elif task.step_id in inactive_goal_step_ids:
                    task.cancellation.cancel("step goal inactive")
                in_flight_step_tasks.setdefault(task.step_id, []).append(task)
        claimable = [
            step for step in open_steps
            if step.worker is None
            and (getattr(step, "goal_id", None) is None or step.goal_id in active_goal_ids)
        ]
        warned_steps = getattr(self, "_retry_cap_warned_steps", set())
        self._retry_cap_warned_steps = warned_steps
        recovery_attempts = getattr(
            getattr(getattr(self.config, "tasks", None), "execute", None),
            "recovery_attempts",
            3,
        )
        now = time.monotonic()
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
            if step.id in in_flight_step_tasks:
                # Lease expired on server while our local future is still winding down;
                # cancel the stale execution and wait until it is reaped before re-claiming.
                for stale_task in in_flight_step_tasks[step.id]:
                    stale_task.cancellation.cancel("step lease expired")
                continue
            if now < step_retry_times.get(step_key, 0.0):
                # Do not let a backed-off failed step mask `not dispatchable` and stall Decide.
                continue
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
            and not getattr(fact, "interim", False)
        )
        finding_ids = tuple(
            finding.id for finding in (getattr(project, "findings", None) or ())
            if getattr(finding, "severity", None) in {"critical", "high", "medium"}
            and not is_informational_finding_kind(getattr(finding, "kind", None))
        )
        capability_ids = tuple(
            capability.id for capability in (capabilities or ())
            if getattr(capability, "type", None) != "other"
        )
        breakthrough_sig = (supported_facts, finding_ids, capability_ids)
        has_breakthrough = bool(supported_facts or finding_ids or capability_ids)
        last_breakthrough = getattr(self, "_last_decided_breakthrough", {}).get(summary.id)
        breakthrough_pending = has_breakthrough and breakthrough_sig != last_breakthrough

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
        active_open_steps = [
            step for step in open_steps
            if step.worker is not None
            or (getattr(step, "failure_count", None) or 0) < recovery_attempts
        ]
        no_progress = bool(open_steps) and (
            now - signature_times.get(summary.id, now)
        ) >= STARVATION_NO_PROGRESS_SECS
        starving = no_progress and (
            now - starvation_times.get(summary.id, 0.0)
        ) >= STARVATION_COOLDOWN_SECS
        snap = self._capacity_snapshot(
            summary.id, open_steps=open_steps, dispatchable=dispatchable
        )
        drain = not active_open_steps
        top_up = (
            len(dispatchable) < _decide_low_water(snap.project_limit)
            and snap.proposal_headroom > 0
        )
        current_evidence_rev = evidence_rev_map.get(summary.id, 0)
        reviewed_rev = getattr(self, "_evidence_reviewed_rev", {}).get(summary.id, 0)
        last_decide_end = getattr(self, "_last_decide_end", {}).get(summary.id)
        evidence_floor_ok = (
            last_decide_end is None
            or now - last_decide_end >= EVIDENCE_REVIEW_FLOOR_SECS
        )
        cooldown_until = getattr(self, "_decide_cooldown_until", {})
        # Empty-queue refill: no dispatchable work but live work exists (claimed or
        # retry-eligible) and there is proposal headroom -> fresh evidence may refill.
        # While the last measured decide had zero yield (streak>0) and its cooldown is
        # still active, defer to cooldown to avoid information-less churn.
        zero_yield_blocked = (
            getattr(self, "_decide_low_yield_streak", {}).get(summary.id, 0) > 0
            and now < cooldown_until.get(summary.id, 0.0)
        )
        empty_queue_refill = (
            not dispatchable
            and snap.proposal_headroom > 0
            and bool(active_open_steps)
            and not zero_yield_blocked
        )
        evidence_review = (
            current_evidence_rev > reviewed_rev
            and evidence_floor_ok
            and (bool(dispatchable) or empty_queue_refill)
        )
        bypass_cooldown = breakthrough_pending or starving or evidence_review
        cooldown_ok = bypass_cooldown or now >= cooldown_until.get(summary.id, 0.0)
        demand = drain or top_up or bypass_cooldown
        reasons: list[str] = []
        if drain:
            reasons.append("drain")
        if top_up:
            reasons.append("top_up")
        if breakthrough_pending:
            reasons.append("breakthrough")
        if starving:
            reasons.append("starving")
        if evidence_review:
            reasons.append("evidence_review")
        waiting = getattr(self, "_decide_waiting", None)
        if waiting is None:
            self._decide_waiting = waiting = {}
        if not demand:
            waiting.pop(summary.id, None)
        else:
            retry_at = getattr(self, "_decide_retry_at", {}).get(summary.id, 0)
            if retry_at and now < retry_at:
                entry = waiting.setdefault(summary.id, {"since": now, "reason": "backoff"})
                entry["reason"] = "backoff"
            elif decide_in_flight:
                entry = waiting.setdefault(summary.id, {"since": now, "reason": "in_flight"})
                entry["reason"] = "in_flight"
            elif not cooldown_ok:
                entry = waiting.setdefault(summary.id, {"since": now, "reason": "cooldown"})
                entry["reason"] = "cooldown"
            else:
                worker = self._worker("decide")
                if worker is None or capacity <= 0:
                    entry = waiting.setdefault(summary.id, {"since": now, "reason": "no_worker"})
                    entry["reason"] = "no_worker"
                elif not project_slot_allowed:
                    entry = waiting.setdefault(summary.id, {"since": now, "reason": "no_project_slot"})
                    entry["reason"] = "no_project_slot"
                else:
                    reserved_snap = self._capacity_snapshot(
                        summary.id, open_steps=open_steps, dispatchable=dispatchable,
                        reserved_worker_name=worker.name,
                    )
                    execute_capacity = (reserved_snap.free, reserved_snap.report_total)
                    snapshot_rev = current_evidence_rev
                    decide_max_steps = getattr(
                        getattr(getattr(self.config, "tasks", None), "decide", None),
                        "max_steps",
                        8,
                    )
                    requested = min(reserved_snap.proposal_headroom, decide_max_steps)
                    prompt_group = getattr(getattr(self.config, "runtime", None), "prompt_group", "default")
                    strategic_review_due = False
                    if resolve_prompt_group(prompt_group) == "v2":
                        attempts = getattr(self, "_strategic_review_attempts", {}).get(summary.id, 0)
                        last_review_at = getattr(self, "_strategic_review_last_at", {}).get(summary.id)
                        review_cooldown_ok = (
                            last_review_at is None
                            or now - last_review_at >= STRATEGIC_REVIEW_COOLDOWN_SECS
                        )
                        strategic_review_due = (
                            review_cooldown_ok
                            and attempts < STRATEGIC_REVIEW_MAX_ATTEMPTS
                            and _strategic_review_due(
                                strategic_baseline.get(summary.id, strategic_snapshot),
                                strategic_snapshot,
                            )
                        )
                        if strategic_review_due:
                            reasons.append("strategic_review")
                    compacted_fact_ids: set[str] = set()
                    graph = build_decision_context(
                        project,
                        capabilities=capabilities,
                        worker_capacity=execute_capacity,
                        proposal_headroom=reserved_snap.proposal_headroom,
                        graph_age_seconds=now - signature_times.get(summary.id, now),
                        recovery_attempts=recovery_attempts,
                        prompt_group=prompt_group,
                        compacted_fact_ids=compacted_fact_ids,
                        strategic_review=strategic_review_due,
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
                        stats: dict = {}
                        try:
                            cancellation = TaskCancellation()
                            LOG.info(
                                "cost component=graph size=%d duration_ms=0",
                                len(graph.encode("utf-8")),
                            )
                            future = self.executor.submit(
                                run_decide_task, self.config, self.client, self.manager, project, graph,
                                worker, cancellation, identity=identity, commit_stats=stats,
                                compacted_fact_ids=compacted_fact_ids,
                            )
                        except Exception:
                            getattr(self, "_strategic_review_pending", {}).pop(summary.id, None)
                            self._release_decide_claim(summary.id, worker.name, identity)
                            raise
                        if strategic_review_due:
                            pending_reviews = getattr(self, "_strategic_review_pending", None)
                            if pending_reviews is None:
                                pending_reviews = self._strategic_review_pending = {}
                            pending_reviews[summary.id] = strategic_snapshot
                            last_review_at_map = getattr(self, "_strategic_review_last_at", None)
                            if last_review_at_map is None:
                                last_review_at_map = self._strategic_review_last_at = {}
                            last_review_at_map[summary.id] = now
                        decide_task = RunningTask(
                            summary.id, "decide", worker.name, cancellation,
                        )
                        self.futures[future] = decide_task
                        project_tasks.append(decide_task)
                        running_project_ids.add(summary.id)
                        waiting.pop(summary.id, None)
                        LOG.info(
                            "decide dispatched project=%s trigger=%s requested=%d headroom=%d occupied=%d queued_dispatchable=%d max_steps=%d",
                            summary.id, ",".join(reasons) or "-", requested,
                            reserved_snap.proposal_headroom, reserved_snap.occupied,
                            len(dispatchable), decide_max_steps,
                        )
                        if not hasattr(self, "_pending_decide_breakthrough"):
                            self._pending_decide_breakthrough = {}
                        self._pending_decide_breakthrough[summary.id] = breakthrough_sig
                        if not hasattr(self, "_pending_decide_requested"):
                            self._pending_decide_requested = {}
                        self._pending_decide_requested[summary.id] = requested
                        if not hasattr(self, "_pending_decide_stats"):
                            self._pending_decide_stats = {}
                        self._pending_decide_stats[summary.id] = stats
                        if not hasattr(self, "_pending_decide_rev"):
                            self._pending_decide_rev = {}
                        self._pending_decide_rev[summary.id] = snapshot_rev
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
                            if not hasattr(self, "_pending_starvation_prev"):
                                self._pending_starvation_prev = {}
                            self._pending_starvation_prev[summary.id] = starvation_times.get(summary.id)
                            starvation_times[summary.id] = now
                        capacity -= 1
        for step in sorted(dispatchable, key=lambda item: (-item.priority, item.created_at)):
            if time.monotonic() < step_retry_times.get((summary.id, step.id), 0.0):
                continue
            loop_snap = self._capacity_snapshot(
                summary.id, open_steps=open_steps, dispatchable=dispatchable
            )
            if (
                capacity <= 0
                or not project_slot_allowed
                or loop_snap.occupied >= loop_snap.project_limit
            ):
                break
            worker = self._worker("execute")
            if worker is None:
                break
            execute_context = build_execute_context(project, step, capabilities=capabilities)
            claim = self.client.claim_step(
                summary.id, step.id, worker.name, f"claim-{summary.id}-{step.id}-{uuid.uuid4().hex[:12]}",
            )
            if not claim.ok:
                continue
            identity = ExecuteIdentity.from_headers(claim.headers)
            cancellation = TaskCancellation()
            try:
                future = self.executor.submit(
                    run_execute_task, self.config, self.client, self.manager, project,
                    execute_context, step, worker,
                    cancellation, identity=identity,
                )
            except Exception:
                try:
                    self.client.release_step(
                        summary.id, step.id, worker.name, identity,
                        "release-" + uuid.uuid4().hex, "dispatch_error",
                    )
                except Exception:
                    LOG.exception("post-claim step release failed project=%s step=%s", summary.id, step.id)
                raise
            task = RunningTask(
                summary.id, "execute", worker.name, cancellation, step_id=step.id,
            )
            self.futures[future] = task
            project_tasks.append(task)
            running_project_ids.add(summary.id)
            capacity -= 1
        return capacity
