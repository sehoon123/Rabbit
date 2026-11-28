"""Durable, project-instance-scoped recovery for automated Decisions."""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
import time
import uuid

from pydantic import ValidationError

from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.server.models import PlanDeltaRequest, ProjectDetail, ProjectMeta


_STATUSES = {
    "claim_pending",
    "snapshot_pending",
    "running",
    "commit_pending",
    "release_pending",
    "authority_pending",
    "needs_attention",
    "done",
}
_KEYS = ("claim_key", "commit_key", "release_key")
_ATTEMPTS = ("claim_attempts", "commit_attempts", "release_attempts")
_RELEASE_OUTCOMES = {
    "stale_plan", "invalid_plan", "cancelled", "unhealthy", "rejected",
    "heartbeat_failed", "provider_failed", "parse_failed", "runtime_exception",
    "snapshot_rejected", "executor_submit_failed",
}
_AUTHORITY_CONTEXTS = {"snapshot_pending", "running", "release_pending"}
_MAX_REASON = 512
_ALLOWED_FIELDS = {
    "version", "project_id", "project_instance", "status", "worker",
    "worker_identity", "trigger", "claim_key", "commit_key", "release_key",
    "claim_attempts", "commit_attempts", "release_attempts", "retry_after",
    "created_at", "reason", "execution_id", "project_epoch", "generation",
    "lease_expires_at", "knowledge_revision", "planning_revision", "event_seq",
    "snapshot_sha256", "snapshot_json", "plan_delta", "model_duration_ms",
    "authority_attempts", "authority_mode", "authority_context",
    "release_outcome", "failure_accounted",
}


class DecisionRecoveryStore:
    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        root.chmod(0o700)

    def _path(self, project_id: str) -> Path:
        digest = hashlib.sha256(project_id.encode()).hexdigest()
        return self.root / f"{digest}.json"

    def load(self, project_id: str) -> dict | None:
        path = self._path(project_id)
        if not path.exists():
            return None
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
            self._validate(value, project_id)
            return value
        except (
            OSError, ValueError, ValidationError, UnicodeError,
            KeyError, TypeError, OverflowError,
        ):
            # Preserve corrupt evidence in place. The caller may not create a new
            # Decision until an operator resolves or archives it.
            return {
                "version": 1,
                "project_id": project_id,
                "status": "needs_attention",
                "reason": "checkpoint_unreadable",
            }

    def for_project(self, project: ProjectMeta | ProjectDetail) -> dict | None:
        meta = project.project if isinstance(project, ProjectDetail) else project
        record = self.load(meta.id)
        instance = [meta.created_at]
        if record and record.get("project_instance") is not None:
            if record["project_instance"] != instance:
                os.replace(
                    self._path(meta.id),
                    self.root / f"archived-{uuid.uuid4().hex}.json",
                )
                self._fsync_directory()
                return None
        return record

    def save(self, value: dict) -> None:
        persisted = {**value, "version": 1}
        reason = persisted.get("reason")
        if isinstance(reason, str):
            persisted["reason"] = reason[:_MAX_REASON]
        self._validate(persisted, persisted.get("project_id"))
        path = self._path(persisted["project_id"])
        fd, temporary = tempfile.mkstemp(prefix=".decision-", dir=self.root)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(persisted, handle, ensure_ascii=False, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
            self._fsync_directory()
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)

    def new_record(self, project: ProjectMeta, worker, trigger: str, worker_identity: str) -> dict:
        return {
            "version": 1,
            "project_id": project.id,
            "project_instance": [project.created_at],
            "status": "claim_pending",
            "worker": worker.name,
            "worker_identity": worker_identity,
            "trigger": trigger,
            "claim_key": uuid.uuid4().hex,
            "commit_key": uuid.uuid4().hex,
            "release_key": uuid.uuid4().hex,
            "claim_attempts": 0,
            "commit_attempts": 0,
            "release_attempts": 0,
            "failure_accounted": False,
            "retry_after": 0,
            "created_at": time.time(),
            "reason": "",
        }

    @staticmethod
    def eligible(record: dict | None) -> bool:
        return (
            record is None
            or record.get("status") in {
                "claim_pending", "snapshot_pending", "running",
                "commit_pending", "release_pending", "authority_pending",
            }
            and record.get("retry_after", 0) <= time.time()
        )

    @staticmethod
    def identity(record: dict) -> DecisionIdentity:
        return DecisionIdentity(
            execution_id=record["execution_id"],
            project_epoch=record["project_epoch"],
            generation=record["generation"],
            lease_expires_at=record["lease_expires_at"],
            knowledge_revision=record["knowledge_revision"],
            planning_revision=record["planning_revision"],
            event_seq=record["event_seq"],
            snapshot_sha256=record["snapshot_sha256"],
        )

    def _validate(self, value: object, project_id: object) -> None:
        if not isinstance(value, dict) or set(value) - _ALLOWED_FIELDS:
            raise ValueError("invalid Decision checkpoint")
        status = value.get("status")
        if (
            type(value.get("version")) is not int
            or value["version"] != 1
            or not isinstance(project_id, str)
            or not project_id
            or value.get("project_id") != project_id
            or not isinstance(status, str)
            or status not in _STATUSES
        ):
            raise ValueError("invalid Decision checkpoint")
        if not isinstance(value.get("project_instance"), list) or len(value["project_instance"]) != 1:
            raise ValueError("invalid project instance")
        if not isinstance(value["project_instance"][0], str) or not value["project_instance"][0]:
            raise ValueError("invalid project instance")
        for field in ("worker", "worker_identity", "trigger", *_KEYS):
            if not isinstance(value.get(field), str) or not value[field] or len(value[field]) > 512:
                raise ValueError(f"invalid {field}")
        for field in _ATTEMPTS:
            if type(value.get(field)) is not int or value[field] < 0:
                raise ValueError(f"invalid {field}")
        if type(value.get("authority_attempts", 0)) is not int or value.get("authority_attempts", 0) < 0:
            raise ValueError("invalid authority_attempts")
        if type(value.get("failure_accounted")) is not bool:
            raise ValueError("invalid failure_accounted")
        release_outcome = value.get("release_outcome")
        if release_outcome is not None and release_outcome not in _RELEASE_OUTCOMES:
            raise ValueError("invalid release_outcome")
        authority_context = value.get("authority_context")
        if status == "authority_pending":
            if (
                value.get("authority_mode") != "state_recheck"
                or authority_context not in _AUTHORITY_CONTEXTS
            ):
                raise ValueError("invalid authority quarantine")
        elif "authority_mode" in value or authority_context is not None:
            raise ValueError("authority quarantine fields require authority_pending")
        if (
            status == "release_pending"
            or status == "authority_pending" and authority_context == "release_pending"
        ) and release_outcome is None:
            raise ValueError("missing release_outcome")
        for field in ("retry_after", "created_at"):
            if not isinstance(value.get(field), (int, float)) or not math.isfinite(value[field]):
                raise ValueError(f"invalid {field}")
        reason = value.get("reason", "")
        if not isinstance(reason, str) or len(reason) > _MAX_REASON:
            raise ValueError("invalid reason")

        model_duration_ms = value.get("model_duration_ms")
        if model_duration_ms is not None and (
            type(model_duration_ms) is not int or model_duration_ms < 0
        ):
            raise ValueError("invalid model duration")

        pre_identity = status == "claim_pending" or (
            status == "needs_attention" and value.get("execution_id") is None
        )
        if not pre_identity:
            for field in ("execution_id", "lease_expires_at", "snapshot_sha256"):
                if not isinstance(value.get(field), str):
                    raise ValueError(f"invalid {field}")
            for field in (
                "project_epoch", "generation", "knowledge_revision",
                "planning_revision", "event_seq",
            ):
                if type(value.get(field)) is not int:
                    raise ValueError(f"invalid {field}")
            identity = self.identity(value)
            DecisionIdentity.from_headers({
                **identity.request_headers(),
                "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
                "X-Rabbit-Knowledge-Revision": str(identity.knowledge_revision),
                "X-Rabbit-Planning-Revision": str(identity.planning_revision),
                "X-Rabbit-Event-Seq": str(identity.event_seq),
                "X-Rabbit-Snapshot-SHA256": identity.snapshot_sha256,
            })
        if status in {"running", "commit_pending"} or (
            status == "authority_pending" and authority_context == "running"
        ) or (
            status == "needs_attention" and "plan_delta" in value
        ):
            snapshot_json = value.get("snapshot_json")
            if not isinstance(snapshot_json, str):
                raise ValueError("missing Decision snapshot")
            content = snapshot_json.encode("utf-8")
            if hashlib.sha256(content).hexdigest() != value["snapshot_sha256"]:
                raise ValueError("Decision snapshot digest mismatch")
            ProjectDetail.model_validate_json(content, strict=True)
        if status == "commit_pending" or (
            status == "needs_attention" and "plan_delta" in value
        ):
            delta = PlanDeltaRequest.model_validate(value.get("plan_delta"), strict=True)
            if delta.basis.model_dump(mode="json") != self.identity(value).basis():
                raise ValueError("PlanDelta basis does not match Decision identity")
        elif "plan_delta" in value:
            raise ValueError("PlanDelta is permitted only at commit_pending or needs_attention")

    def _fsync_directory(self) -> None:
        directory = os.open(self.root, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
