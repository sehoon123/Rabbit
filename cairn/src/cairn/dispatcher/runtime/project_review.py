"""Negative-only dispatcher state; fresh authority remains on the server."""
from __future__ import annotations

from dataclasses import dataclass
import threading

from cairn.server.models import ProjectMeta, ProjectSummary


PROJECT_REVIEW_REQUIRED = "PROJECT_REVIEW_REQUIRED"
ProjectInstance = tuple[str, str]


def project_instance(project: ProjectMeta) -> ProjectInstance:
    return project.id, project.created_at


@dataclass(frozen=True, slots=True)
class ProjectReviewRefusal:
    hold_persisted: bool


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
    return ProjectReviewRefusal(hold_persisted=detail.get("hold_persisted") is True)


@dataclass(slots=True)
class _ReviewBlock:
    hold_persisted: bool
    cleanup_unconfirmed: bool = True
    stop_attempted_epoch: int | None = None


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

    def record_refusal(self, instance: ProjectInstance, refusal: ProjectReviewRefusal) -> None:
        with self._lock:
            # A delayed result from a deleted/replaced project cannot stop its replacement.
            if self._instances.get(instance[0]) != instance:
                return
            block = self._blocks.setdefault(instance, _ReviewBlock(refusal.hold_persisted))
            block.hold_persisted |= refusal.hold_persisted

    def blocks(self, instance: ProjectInstance) -> bool:
        with self._lock:
            return instance in self._blocks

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
                }
                for instance, block in sorted(self._blocks.items())
            ]
