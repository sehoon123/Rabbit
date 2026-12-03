"""Negative-only dispatcher state; fresh authority remains on the server."""
from __future__ import annotations

from dataclasses import dataclass
import threading
from time import monotonic

from cairn.server.models import ProjectMeta, ProjectSummary


PROJECT_REVIEW_REQUIRED = "PROJECT_REVIEW_REQUIRED"
ProjectInstance = tuple[str, str]


def project_instance(project: ProjectMeta) -> ProjectInstance:
    return project.id, project.created_at


@dataclass(frozen=True, slots=True)
class ProjectReviewRefusal:
    hold_persisted: bool | None


def project_review_refusal(status_code: int | None, data: object) -> ProjectReviewRefusal | None:
    if status_code != 409 or type(data) is not dict:
        return None
    detail = data.get("detail")
    if (
        type(detail) is not dict
        or detail.get("code") != PROJECT_REVIEW_REQUIRED
        or detail.get("retryable") is not False
    ):
        return None
    persisted = detail.get("hold_persisted")
    return ProjectReviewRefusal(hold_persisted=persisted if type(persisted) is bool else None)


def project_review_retry_delay(attempts: int) -> int:
    return min(60, 2 ** min(attempts, 6))


@dataclass(slots=True)
class _ReviewBlock:
    hold_persisted: bool
    cleanup_unconfirmed: bool = True
    stop_attempted_epoch: int | None = None
    refusal_attempts: int = 0
    retry_at: float = 0
    scheduling_capacity: bool = False


class ProjectReviewInterlock:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._instances: dict[str, ProjectInstance] = {}
        self._blocks: dict[ProjectInstance, _ReviewBlock] = {}

    def instance_for_project(self, project_id: str) -> ProjectInstance | None:
        with self._lock:
            return self._instances.get(project_id)

    def observe_summaries(self, summaries: list[ProjectSummary]) -> None:
        instances = {summary.id: project_instance(summary) for summary in summaries}
        with self._lock:
            self._instances = instances
            self._blocks = {
                instance: block for instance, block in self._blocks.items()
                if instances.get(instance[0]) == instance
            }
            for summary in summaries:
                instance = instances[summary.id]
                if summary.project_review_held:
                    self._blocks.setdefault(instance, _ReviewBlock(True)).hold_persisted = True
                block = self._blocks.get(instance)
                if block is not None and (summary.project_review_held or summary.status != "active"):
                    # Only these summaries include the server's cleanup-proof check.
                    block.cleanup_unconfirmed = summary.execution_cleanup_pending

    def record_refusal(
        self, instance: ProjectInstance, refusal: ProjectReviewRefusal, *, scheduling_capacity: bool = False,
    ) -> None:
        with self._lock:
            # A delayed result from a deleted/replaced project cannot stop its replacement.
            if self._instances.get(instance[0]) != instance:
                return
            block = self._blocks.setdefault(instance, _ReviewBlock(False))
            if refusal.hold_persisted is True:
                block.hold_persisted = True
            if not block.hold_persisted:
                now = monotonic()
                if now >= block.retry_at:
                    block.refusal_attempts += 1
                    block.retry_at = now + project_review_retry_delay(block.refusal_attempts)
                    block.scheduling_capacity = scheduling_capacity
                elif not scheduling_capacity:
                    # A healthy scheduling read cannot resolve another command's fault.
                    block.scheduling_capacity = False

    def blocks(self, instance: ProjectInstance) -> bool:
        with self._lock:
            block = self._blocks.get(instance)
            return block is not None and (block.hold_persisted or monotonic() < block.retry_at)

    def has_hold(self, instance: ProjectInstance) -> bool:
        with self._lock:
            block = self._blocks.get(instance)
            return block is not None and block.hold_persisted

    def recheck_deadline(self, instance: ProjectInstance, *, scheduling_capacity: bool = False) -> float | None:
        with self._lock:
            block = self._blocks.get(instance)
            if (
                block is not None and not block.hold_persisted and block.retry_at <= monotonic()
                and (not scheduling_capacity or block.scheduling_capacity)
            ):
                return block.retry_at
            return None

    def confirm_recheck(self, instance: ProjectInstance, deadline: float) -> None:
        with self._lock:
            block = self._blocks.get(instance)
            # A newer refusal or a durable hold wins over an older successful recheck.
            if block is not None and not block.hold_persisted and block.retry_at == deadline:
                del self._blocks[instance]

    def note_cleanup_unconfirmed(self, project_id: str) -> None:
        with self._lock:
            instance = self._instances.get(project_id)
            if instance is not None and (block := self._blocks.get(instance)) is not None:
                block.cleanup_unconfirmed = True

    def reserve_stop(self, summary: ProjectSummary) -> bool:
        with self._lock:
            block = self._blocks.get(project_instance(summary))
            if (
                block is None or not block.hold_persisted or summary.status != "active"
                or (block.stop_attempted_epoch is not None and summary.project_epoch <= block.stop_attempted_epoch)
            ):
                return False
            block.stop_attempted_epoch = summary.project_epoch
            return True

    def status(self) -> list[dict[str, object]]:
        with self._lock:
            return [
                {
                    "project_id": instance[0],
                    "reason": PROJECT_REVIEW_REQUIRED,
                    "hold_persisted": block.hold_persisted,
                    "cleanup_unconfirmed": block.cleanup_unconfirmed,
                    "stop_attempted_epoch": block.stop_attempted_epoch,
                    **({
                        "refusal_attempts": block.refusal_attempts,
                        "retry_after_seconds": max(0.0, block.retry_at - monotonic()),
                    } if not block.hold_persisted else {}),
                }
                for instance, block in sorted(self._blocks.items())
            ]
