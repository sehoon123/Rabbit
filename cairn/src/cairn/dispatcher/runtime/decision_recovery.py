"""Durable, project-instance-scoped recovery for automated Decisions."""
from __future__ import annotations

from collections.abc import Callable
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import tempfile
import threading
import time
import uuid

from pydantic import ValidationError

from cairn.context_capacity import DecisionCapacityReport
from cairn.decision_review import ReviewResourcePin, has_shadow_decision_review, load_shadow_decision_snapshot
from cairn.dispatcher.decision_context import DECISION_CONTEXT_POLICIES, DecisionContextPin, derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import DecisionContextBudgetError, decision_context_budget_inputs_sha256
from cairn.dispatcher.protocol.client import ApiResult, DecisionIdentity
from cairn.dispatcher.runtime.cleanup_recovery import cleanup_event_matches
from cairn.dispatcher.runtime.fs import (
    fsync_directory_if_supported,
    load_unique_json,
    read_bounded_regular_file,
    RecoveryNamespaceLock,
    restrict_private_directory,
)
from cairn.dispatcher.runtime.heartbeat import is_definitive_heartbeat_rejection
from cairn.dispatcher.runtime.project_review import PROJECT_REVIEW_REQUIRED, project_review_refusal
from cairn.dispatcher.runtime.runtime_terminal import validate_cleanup_observation
from cairn.server.models import (
    PlanDeltaRequest,
    ProjectDetail,
    ProjectMeta,
)


LOG = logging.getLogger(__name__)
_DECISION_ADMISSION_ATTEMPT_LIMIT = 3
DECISION_CAPACITY_REPORT_UNCONFIRMED = "context_capacity_report_unconfirmed"
DECISION_TERMINAL_STATES = {
    "succeeded", "failed", "rejected", "cancelled", "expired", "uncertain",
}

_STATUSES = {
    "claim_pending",
    "snapshot_pending",
    "running",
    "commit_pending",
    "release_pending",
    "authority_pending",
    "needs_attention",
    "cleanup_event_pending",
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
_NON_RUNNABLE_TRACE_STATUSES = {
    "commit_pending", "release_pending", "authority_pending", "needs_attention",
    "cleanup_event_pending", "done",
}
_MAX_REASON = 512
_MAX_CHECKPOINT_BYTES = 32 * 1024 * 1024
_ALLOWED_FIELDS = {
    "version", "project_id", "project_instance", "status", "worker",
    "worker_identity", "trigger", "claim_key", "commit_key", "release_key",
    "claim_attempts", "commit_attempts", "release_attempts", "retry_after",
    "created_at", "reason", "execution_id", "project_epoch", "generation",
    "lease_expires_at", "knowledge_revision", "planning_revision", "event_seq",
    "snapshot_sha256", "snapshot_json", "plan_delta", "model_duration_ms",
    "authority_attempts", "authority_mode", "authority_context",
    "release_outcome", "failure_accounted", "context_policy",
    "context_sha256", "cleanup_observation", "cleanup_payload",
    "cleanup_event_key", "cleanup_confirmed", "cleanup_event",
    "cleanup_post_event_status", "cleanup_retry_after",
    "cleanup_delivery_blocked", "last_cleanup_event_status", "context_budget_failure",
    "context_budget_inputs_sha256", "context_capacity_report", "shadow_review_pin",
}


def decision_capacity_report_needs_terminal_proof(record: dict) -> bool:
    return (
        record.get("status") == "needs_attention" and "context_capacity_report" in record
        and record.get("reason", "").startswith(DECISION_CAPACITY_REPORT_UNCONFIRMED + ":")
    )


def mark_decision_review_required(store: DecisionRecoveryStore, record: dict) -> str:
    record.update(status="needs_attention", reason=PROJECT_REVIEW_REQUIRED, retry_after=0)
    store.save(record)
    return PROJECT_REVIEW_REQUIRED


def persist_decision_admission_failure(
    store: DecisionRecoveryStore,
    record: dict,
    *,
    reason: str,
    heartbeat: ApiResult | None = None,
) -> None:
    if heartbeat is not None and project_review_refusal(heartbeat.status_code, heartbeat.data) is not None:
        mark_decision_review_required(store, record)
        return
    attempts = record.get("authority_attempts", 0) + 1
    authority_lost = heartbeat is not None and is_definitive_heartbeat_rejection(heartbeat)
    exhausted = attempts >= _DECISION_ADMISSION_ATTEMPT_LIMIT
    quarantine = authority_lost or exhausted
    if authority_lost:
        reason = "decision_recovery_authority_lost"
    elif exhausted:
        reason = "decision_recovery_attempts_exhausted"
    record.update(
        status="needs_attention" if quarantine else record["status"],
        authority_attempts=attempts,
        reason=reason,
        retry_after=0 if quarantine else time.time() + min(60, 2 ** min(attempts, 6)),
    )
    try:
        store.save(record)
    except Exception:
        LOG.exception("保存 Decision admission recovery 状态失败 项目=%s", record["project_id"])


class DecisionRecoveryStore:
    def __init__(self, root: Path, *, shadow_only: bool = False):
        self.root = root
        self._shadow_only = shadow_only
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        restrict_private_directory(root)
        self._lock = threading.RLock()
        self._namespace_lock = RecoveryNamespaceLock(root)
        self._confirmed_save_lock = threading.Lock()
        self._confirmed_saves: dict[str, tuple[object, ...]] = {}

    def _path(self, project_id: str) -> Path:
        digest = hashlib.sha256(project_id.encode()).hexdigest()
        return self.root / f"{digest}.json"

    def load_with_digest(self, project_id: str) -> tuple[dict | None, str | None]:
        """Load one validated checkpoint and the digest of those exact bytes."""
        path = self._path(project_id)
        try:
            encoded = read_bounded_regular_file(
                path, minimum=2, maximum=_MAX_CHECKPOINT_BYTES,
            )
        except FileNotFoundError:
            return None, None
        except (OSError, ValueError):
            return {
                "version": 1,
                "project_id": project_id,
                "status": "needs_attention",
                "reason": "checkpoint_unreadable",
            }, None
        try:
            # Preserve the historical strict UTF-8 contract. Passing bytes
            # directly to json.loads would accept BOM and UTF-16/32 journals.
            value = load_unique_json(encoded.decode("utf-8"))
            version = self._raw_checkpoint_version(value)
            self._validate(value, project_id, version=version)
            return value, hashlib.sha256(encoded).hexdigest()
        except (
            OSError, ValueError, ValidationError, UnicodeError,
            KeyError, TypeError, OverflowError, RecursionError,
        ):
            # Preserve corrupt evidence in place. The caller may not create a new
            # Decision until an operator resolves or archives it.
            return {
                "version": 1,
                "project_id": project_id,
                "status": "needs_attention",
                "reason": "checkpoint_unreadable",
            }, None

    def load(self, project_id: str) -> dict | None:
        record, _digest = self.load_with_digest(project_id)
        return record

    def recover_shadow_context(
        self, project_id: str, *, read_resource: Callable[[str, str], bytes], contract: bytes,
    ) -> tuple[DecisionContextPin, bytes]:
        """Rebuild a snapshot_pending opt-in using the frozen bytes, never a live snapshot or worker."""
        record, digest = self.load_with_digest(project_id)
        if not self._shadow_only or digest is None or record["status"] != "snapshot_pending" or "snapshot_json" not in record:
            raise ValueError("no frozen shadow review snapshot pending")
        snapshot = record["snapshot_json"].encode("utf-8")
        resource_pin = ReviewResourcePin.model_validate(record["shadow_review_pin"])
        try:
            prompt = resource_pin.read_prompt(read_resource, contract=contract)
            pin = derive_decision_context_pin(
                snapshot, self.identity(record), project_id=project_id, project_created_at=record["project_instance"][0],
                policy=resource_pin.policy,
            )
        except DecisionContextBudgetError as exc:
            frozen = load_shadow_decision_snapshot(snapshot)
            record.update(
                status="needs_attention", reason="shadow_review_context_capacity", context_budget_failure=str(exc),
                context_budget_inputs_sha256=decision_context_budget_inputs_sha256(frozen, review=frozen.decision_review),
            )
            self.save_if_digest(record, digest)
            raise
        except (OSError, ValueError):
            record.update(status="needs_attention", reason="shadow_review_pin_mismatch")
            self.save_if_digest(record, digest)
            raise
        return pin, prompt

    def for_project(self, project: ProjectMeta | ProjectDetail) -> dict | None:
        meta = project.project if isinstance(project, ProjectDetail) else project
        record, digest = self.load_with_digest(meta.id)
        instance = [meta.created_at]
        if (
            record
            and digest is not None
            and record.get("reason") != "checkpoint_identity_isolated"
            and record.get("project_instance") is not None
            and record["project_instance"] != instance
        ):
            with self._lock, self._namespace_lock:
                current, current_digest = self.load_with_digest(meta.id)
                if current_digest != digest:
                    # A CAS miss is another live checkpoint, never evidence of
                    # absence. Return it so ordinary admission remains fenced.
                    return current
                if (
                    current is None
                    or current.get("reason") == "checkpoint_identity_isolated"
                    or current.get("project_instance") == instance
                ):
                    return current
                os.replace(
                    self._path(meta.id),
                    self.root / f"archived-{uuid.uuid4().hex}.json",
                )
                self._fsync_directory()
            return None
        return record

    def archive(self, project_id: str, *, expected_record: dict | None = None) -> bool:
        """Preserve a resolved Decision checkpoint before its next generation."""
        with self._lock, self._namespace_lock:
            path = self._path(project_id)
            if not path.exists():
                return False
            if expected_record is not None and self.load(project_id) != expected_record:
                return False
            os.replace(path, self.root / f"archived-{uuid.uuid4().hex}.json")
            self._fsync_directory()
            with self._confirmed_save_lock:
                self._confirmed_saves.pop(project_id, None)
            return True

    def save(self, value: dict) -> None:
        with self._lock, self._namespace_lock:
            self._save_locked(value)

    def save_if_digest(self, value: dict, expected_sha256: str) -> bool:
        """Durably save only while the exact checkpoint bytes remain current."""
        path = self._path(value.get("project_id"))
        with self._lock, self._namespace_lock:
            try:
                encoded = read_bounded_regular_file(
                    path, minimum=2, maximum=_MAX_CHECKPOINT_BYTES,
                )
            except (OSError, ValueError):
                return False
            if hashlib.sha256(encoded).hexdigest() != expected_sha256:
                return False
            self._save_locked(value)
            return True

    def _save_locked(self, value: dict) -> None:
        raw_version = self._raw_checkpoint_version(value)
        self._validate_v2_plain_json_tree(value, raw_version)
        persisted = dict(dict.items(value))
        version = self._raw_checkpoint_version(persisted)
        if version != raw_version:
            raise ValueError("invalid Decision checkpoint")
        reason = persisted.get("reason")
        if isinstance(reason, str):
            persisted["reason"] = reason[:_MAX_REASON]
        self._validate(persisted, persisted.get("project_id"), version=version)
        path = self._path(persisted["project_id"])
        fd, temporary = tempfile.mkstemp(prefix=".decision-", dir=self.root)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(persisted, handle, ensure_ascii=False, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
            self._fsync_directory()
            confirmation = (
                persisted.get("execution_id"),
                persisted.get("project_epoch"),
                persisted.get("generation"),
                persisted.get("status"),
            )
            with self._confirmed_save_lock:
                self._confirmed_saves[persisted["project_id"]] = confirmation
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)

    def confirmed_non_runnable(
        self,
        project_id: str,
        identity: DecisionIdentity,
    ) -> bool:
        with self._confirmed_save_lock:
            confirmation = self._confirmed_saves.get(project_id)
        if confirmation is None:
            return False
        return (
            confirmation[:3] == (
                identity.execution_id,
                identity.project_epoch,
                identity.generation,
            )
            and confirmation[3] in _NON_RUNNABLE_TRACE_STATUSES
        )

    def new_record(self, project: ProjectMeta, worker, trigger: str, worker_identity: str) -> dict:
        return {
            "version": 2,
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
            "cleanup_event_key": uuid.uuid4().hex,
            "cleanup_confirmed": False,
            "cleanup_retry_after": 0,
            "cleanup_delivery_blocked": False,
            "retry_after": 0,
            "created_at": time.time(),
            "reason": "",
        }

    @staticmethod
    def eligible(record: dict | None) -> bool:
        return (
            record is None
            or "shadow_review_pin" not in record and record.get("status") in {
                "claim_pending", "snapshot_pending", "running",
                "commit_pending", "release_pending", "authority_pending",
                "cleanup_event_pending",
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

    def _validate(
        self,
        value: object,
        project_id: object,
        *,
        version: int,
    ) -> None:
        self._validate_v2_plain_json_tree(value, version)
        if not issubclass(type(value), dict) or set(value) - _ALLOWED_FIELDS:
            raise ValueError("invalid Decision checkpoint")
        status = value.get("status")
        if (
            not isinstance(project_id, str)
            or not project_id
            or value.get("project_id") != project_id
            or not isinstance(status, str)
            or status not in _STATUSES
        ):
            raise ValueError("invalid Decision checkpoint")
        shadow = "shadow_review_pin" in value
        if shadow != self._shadow_only or shadow and (
            version != 2 or status not in {"snapshot_pending", "needs_attention"}
            or any(key in value for key in ("context_policy", "context_capacity_report", "release_outcome"))
        ):
            raise ValueError("shadow policy is not allowed in this Decision checkpoint lane")
        if shadow:
            ReviewResourcePin.model_validate(value["shadow_review_pin"])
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
        if type(value.get("cleanup_confirmed", False)) is not bool:
            raise ValueError("invalid cleanup confirmation")
        if type(value.get("cleanup_delivery_blocked", False)) is not bool:
            raise ValueError("invalid cleanup delivery block")
        if value.get("cleanup_observation") is not None:
            validate_cleanup_observation(value["cleanup_observation"])
        cleanup_event_key = value.get("cleanup_event_key")
        if cleanup_event_key is not None and (
            not isinstance(cleanup_event_key, str)
            or not cleanup_event_key
            or len(cleanup_event_key) > 128
        ):
            raise ValueError("invalid cleanup event key")
        cleanup_retry_after = value.get("cleanup_retry_after", 0)
        if not isinstance(cleanup_retry_after, (int, float)) or not math.isfinite(
            cleanup_retry_after
        ):
            raise ValueError("invalid cleanup retry timestamp")
        if status == "cleanup_event_pending" or (
            status == "needs_attention" and value.get("cleanup_delivery_blocked") is True
            and "cleanup_event" in value
        ):
            if (
                value.get("cleanup_confirmed") is True
                or not cleanup_event_key
                or not cleanup_event_matches(value, "decide", value.get("cleanup_event"))
                or value.get("cleanup_post_event_status") not in {
                    "done", "needs_attention",
                }
            ):
                raise ValueError("invalid pending cleanup event")
        elif "cleanup_event" in value or "cleanup_post_event_status" in value:
            raise ValueError("cleanup event fields require cleanup_event_pending")
        release_outcome = value.get("release_outcome")
        if release_outcome is not None and release_outcome not in _RELEASE_OUTCOMES:
            raise ValueError("invalid release_outcome")
        if "context_budget_failure" in value and (
            (not shadow and release_outcome != "snapshot_rejected")
            or status not in {"release_pending", "authority_pending", "needs_attention", "done"}
            or type(value["context_budget_failure"]) is not str
            or not 1 <= len(value["context_budget_failure"]) <= _MAX_REASON
        ):
            raise ValueError("invalid context budget failure")
        if "context_budget_inputs_sha256" in value:
            budget_inputs = value["context_budget_inputs_sha256"]
            if (
                "context_budget_failure" not in value or type(budget_inputs) is not str
                or len(budget_inputs) != 64 or any(ch not in "0123456789abcdef" for ch in budget_inputs)
            ):
                raise ValueError("invalid context budget inputs SHA-256")
        if "context_capacity_report" in value:
            report = DecisionCapacityReport.model_validate(value["context_capacity_report"])
            terminal_proof = status == "done" and value.get("reason") in {
                f"authority_terminal:{state}" for state in DECISION_TERMINAL_STATES
            }
            if (
                version != 2 or "context_budget_failure" not in value or "snapshot_json" not in value
                or "context_policy" in value
                or (status not in {"release_pending", "needs_attention"} and not terminal_proof)
                or report.snapshot_sha256 != value.get("snapshot_sha256")
            ):
                raise ValueError("invalid Decision capacity report checkpoint")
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

        if version == 2:
            for field in ("snapshot_json", "context_policy", "context_sha256"):
                if field in value and type(value[field]) is not str:
                    raise ValueError(f"invalid {field}")

        has_context_policy = "context_policy" in value
        has_context_sha256 = "context_sha256" in value
        if version == 1:
            if has_context_policy or has_context_sha256:
                raise ValueError("Decision context fields require checkpoint version 2")
        elif has_context_policy != has_context_sha256:
            raise ValueError("Decision context fields must be an atomic pair")
        elif has_context_policy:
            context_sha256 = value["context_sha256"]
            if value["context_policy"] not in DECISION_CONTEXT_POLICIES:
                raise ValueError("invalid Decision context policy")
            if (
                not isinstance(context_sha256, str)
                or len(context_sha256) != 64
                or any(character not in "0123456789abcdef" for character in context_sha256)
            ):
                raise ValueError("invalid Decision context SHA-256")

        has_snapshot = "snapshot_json" in value
        pre_identity = (
            status == "claim_pending"
            or status == "needs_attention" and value.get("execution_id") is None
        ) and not (version == 2 and has_snapshot)
        if not pre_identity:
            for field in ("execution_id", "lease_expires_at", "snapshot_sha256"):
                if version == 2:
                    valid_string = type(value.get(field)) is str
                else:
                    valid_string = isinstance(value.get(field), str)
                if not valid_string:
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
        has_plan_delta = "plan_delta" in value
        needs_attention_with_plan_delta = status == "needs_attention" and has_plan_delta
        cleanup_pending_with_plan_delta = (
            status == "cleanup_event_pending"
            and value.get("cleanup_post_event_status") == "needs_attention"
            and has_plan_delta
        )
        snapshot_required = status in {"running", "commit_pending"} or (
            status == "authority_pending" and authority_context == "running"
        ) or needs_attention_with_plan_delta or cleanup_pending_with_plan_delta
        if version == 1:
            legacy_snapshot_pending = status == "snapshot_pending" or (
                status == "authority_pending"
                and authority_context == "snapshot_pending"
            )
            if snapshot_required:
                self._validate_snapshot(value, match_identity=False)
            elif legacy_snapshot_pending and has_snapshot:
                self._validate_snapshot(value, match_identity=True)
        else:
            snapshot_pending = status == "snapshot_pending" or (
                status == "authority_pending" and authority_context == "snapshot_pending"
            )
            if status == "claim_pending":
                if has_snapshot or has_context_policy:
                    raise ValueError("claim_pending cannot retain Decision context")
            elif snapshot_pending:
                if has_context_policy:
                    raise ValueError("snapshot_pending cannot retain Decision context pair")
            else:
                if snapshot_required and not has_context_policy:
                    raise ValueError("missing Decision context pair")
                if has_context_policy and not has_snapshot:
                    raise ValueError("Decision context pair requires snapshot")
            if has_snapshot:
                self._validate_snapshot(value, match_identity=True)
        plan_delta_required = (
            status == "commit_pending"
            or needs_attention_with_plan_delta
            or cleanup_pending_with_plan_delta
        )
        if plan_delta_required:
            delta = PlanDeltaRequest.model_validate(value.get("plan_delta"), strict=True)
            if version == 1 and delta.conflict_candidates:
                raise ValueError("candidate PlanDelta requires checkpoint version 2")
            if delta.basis.model_dump(mode="json") != self.identity(value).basis():
                raise ValueError("PlanDelta basis does not match Decision identity")
        elif has_plan_delta:
            raise ValueError(
                "PlanDelta is permitted only at commit_pending, needs_attention, "
                "or cleanup_event_pending for needs_attention"
            )

    @staticmethod
    def _raw_checkpoint_version(value: object) -> int:
        if not issubclass(type(value), dict):
            raise ValueError("invalid Decision checkpoint")
        version: object = None
        for key, item in dict.items(value):
            if type(key) is str:
                if key == "version":
                    version = item
            elif issubclass(type(key), str) and str.__eq__(key, "version"):
                raise ValueError("invalid Decision checkpoint")
        if type(version) is not int or version not in {1, 2}:
            raise ValueError("invalid Decision checkpoint")
        return version

    @staticmethod
    def _validate_v2_plain_json_tree(value: object, version: int) -> None:
        if version != 2:
            return

        def validate(node: object) -> None:
            node_type = type(node)
            if node_type is dict:
                for key, item in node.items():
                    if type(key) is not str:
                        raise ValueError("invalid Decision checkpoint JSON tree")
                    validate(item)
                return
            if node_type is list:
                for item in node:
                    validate(item)
                return
            if node_type is float:
                if not math.isfinite(node):
                    raise ValueError("invalid Decision checkpoint JSON tree")
                return
            if (
                node is None
                or node_type is str
                or node_type is int
                or node_type is bool
            ):
                return
            raise ValueError("invalid Decision checkpoint JSON tree")

        validate(value)

    def validate_legacy_snapshot_pending(self, value: dict) -> None:
        """Validate an in-memory v1 snapshot checkpoint before any lease renewal."""
        if (
            value.get("version") != 1
            or value.get("status") != "snapshot_pending"
            or "snapshot_json" not in value
        ):
            return
        self._validate_snapshot(value, match_identity=True)

    def _validate_snapshot(self, value: dict, *, match_identity: bool) -> None:
        snapshot_json = value.get("snapshot_json")
        if not isinstance(snapshot_json, str):
            raise ValueError("missing Decision snapshot")
        content = snapshot_json.encode("utf-8")
        if hashlib.sha256(content).hexdigest() != value.get("snapshot_sha256"):
            raise ValueError("Decision snapshot digest mismatch")
        if self._shadow_only:
            snapshot = load_shadow_decision_snapshot(content)
            if snapshot.decision_review.resources != ReviewResourcePin.model_validate(value["shadow_review_pin"]):
                raise ValueError("frozen review snapshot does not match its claim-time resource pin")
        else:
            if has_shadow_decision_review(content):
                raise ValueError("shadow review snapshot cannot enter live Decision recovery")
            snapshot = ProjectDetail.model_validate_json(content, strict=True)
        if match_identity and (
            snapshot.project.id != value["project_id"]
            or snapshot.project.created_at != value["project_instance"][0]
            or snapshot.project.project_epoch != value.get("project_epoch")
        ):
            raise ValueError("Decision snapshot identity mismatch")

    def _fsync_directory(self) -> None:
        fsync_directory_if_supported(self.root)
