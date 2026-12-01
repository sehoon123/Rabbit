from __future__ import annotations

import hashlib
import logging
import time

from cairn.dispatcher.protocol.client import CairnClient, ExecuteIdentity
from cairn.dispatcher.runtime.cleanup_recovery import is_linux_cleanup_payload
from cairn.dispatcher.runtime.runtime_terminal import (
    report_cleanup_confirmed,
    report_runtime_terminal,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.server.models import ProjectDetail, Step

LOG = logging.getLogger(__name__)


class _CheckpointReplaced(RuntimeError):
    """The queued recovery authority no longer names the canonical bytes."""


def _exception_status_code(exc: Exception) -> int | None:
    status_code = getattr(getattr(exc, "response", None), "status_code", None)
    return status_code if type(status_code) is int else None


def sdk_finish_marker_project_reason(
    project: ProjectDetail, step: Step, record: dict,
) -> str | None:
    """Validate the Server domain commit named by an SDK finish marker."""
    if record.get("instance") != [project.project.created_at, step.created_at]:
        return "sdk_finish_marker_instance_changed"
    fact_id = record["sdk_outcome_fact_id"]
    if step.to != fact_id:
        return "sdk_finish_marker_step_fact_mismatch"
    facts = [fact for fact in project.facts if fact.id == fact_id]
    if len(facts) != 1:
        return "sdk_finish_marker_fact_missing"
    if facts[0].producer_execution_id != record["execution_id"]:
        return "sdk_finish_marker_execution_mismatch"
    return None


def run_runtime_cleanup_task(
    client: CairnClient,
    project_id: str,
    step_id: str,
    recovery_store: StepRecoveryStore,
    *,
    linux_store,
    cleanup_grant,
) -> str:
    """Deliver only scanner-authorized sequence 2; never replay sequence 1."""
    if cleanup_grant is None or not cleanup_grant.reserve():
        return "pending"
    record = recovery_store.load(project_id, step_id)
    event = record.get("cleanup_event") if type(record) is dict else None
    if (
        type(record) is not dict
        or cleanup_grant.kind != "execute"
        or cleanup_grant.project_id != project_id
        or cleanup_grant.step_id != step_id
        or record.get("status") != "cleanup_event_pending"
        or record.get("cleanup_confirmed") is True
        or type(event) is not dict
        or not is_linux_cleanup_payload(event.get("payload"))
    ):
        return "pending"

    def checkpoint(**updates) -> None:
        updated = {**record, **updates}
        recovery_store.save(updated)
        record.update(updates)

    try:
        try:
            identity = ExecuteIdentity.from_headers({
                "X-Rabbit-Execution-Id": record["execution_id"],
                "X-Rabbit-Project-Epoch": str(record["project_epoch"]),
                "X-Rabbit-Generation": str(record["generation"]),
                "X-Rabbit-Lease-Expires-At": record["lease_expires_at"],
            })
        except (KeyError, TypeError, ValueError):
            return "pending"
        result = report_cleanup_confirmed(
            client, project_id, identity, record, record.get("cleanup_payload"),
            record.get("cleanup_post_event_status", "needs_attention"), checkpoint,
            linux_store=linux_store, cleanup_grant=cleanup_grant,
            cleanup_grant_reserved=True,
        )
        if result.ok:
            return "delivered"
        return "pending" if record.get("status") == "cleanup_event_pending" else "needs_attention"
    finally:
        cleanup_grant.release_send_boundary()


def run_runtime_event_task(
    client: CairnClient,
    project_id: str,
    step_id: str,
    recovery_store: StepRecoveryStore,
    validated_project: ProjectDetail | None = None,
    *,
    linux_store=None,
    cleanup_grant=None,
    expected_digest: str | None = None,
    admitted_due_at: float | int | None = None,
) -> str:
    """Deliver one exact, still-due terminal checkpoint without worker replay."""
    if cleanup_grant is not None:
        return run_runtime_cleanup_task(
            client, cleanup_grant.project_id, cleanup_grant.step_id,
            recovery_store, linux_store=linux_store, cleanup_grant=cleanup_grant,
        )

    record, current_digest = recovery_store.load_with_digest(project_id, step_id)
    if expected_digest is not None and current_digest != expected_digest:
        return "pending"
    if record is None:
        return "ineligible"
    if current_digest is None:
        return "needs_attention"
    retry_after = record.get("retry_after", 0)
    if admitted_due_at is not None:
        if retry_after != admitted_due_at:
            return "pending"
        if not isinstance(retry_after, (int, float)) or retry_after > time.time():
            return "pending"

    marker = recovery_store.sdk_finish_marker(record)
    if (
        record.get("status") not in {"runtime_event_pending", "cleanup_event_pending"}
        and not marker
    ):
        return "needs_attention"

    checkpoint_digest = current_digest

    def checkpoint(**updates) -> None:
        nonlocal checkpoint_digest
        updated = {**record, **updates}
        encoded = recovery_store.encoded_checkpoint(updated)
        if not recovery_store.save_if_digest(updated, checkpoint_digest):
            raise _CheckpointReplaced("runtime checkpoint replaced")
        checkpoint_digest = hashlib.sha256(encoded).hexdigest()
        record.update(updates)

    try:
        try:
            identity = ExecuteIdentity.from_headers(
                {
                    "X-Rabbit-Execution-Id": record["execution_id"],
                    "X-Rabbit-Project-Epoch": str(record["project_epoch"]),
                    "X-Rabbit-Generation": str(record["generation"]),
                    "X-Rabbit-Lease-Expires-At": record["lease_expires_at"],
                }
            )
        except (KeyError, TypeError, ValueError):
            checkpoint(status="needs_attention", reason="runtime_event_identity_unreadable")
            return "needs_attention"

        if marker:
            try:
                project = validated_project or client.get_project(project_id)
            except Exception as exc:
                if _exception_status_code(exc) == 404:
                    checkpoint(
                        status="needs_attention",
                        reason="sdk_finish_marker_project_missing",
                        retry_after=0,
                    )
                    return "needs_attention"
                LOG.exception(
                    "SDK finish marker validation failed project=%s step=%s",
                    project_id, step_id,
                )
                checkpoint(status="running", retry_after=time.time() + 5)
                return "pending"
            step = next((candidate for candidate in project.steps if candidate.id == step_id), None)
            reason = (
                "sdk_finish_marker_step_missing"
                if step is None
                else sdk_finish_marker_project_reason(project, step, record)
            )
            if reason is not None:
                checkpoint(status="needs_attention", reason=reason, retry_after=0)
                return "needs_attention"
            checkpoint(
                status="runtime_event_pending",
                runtime_event={
                    "runtime_seq": record["runtime_seq"] + 1,
                    "type": "runtime_terminal",
                    "payload": {
                        "outcome": "lost",
                        "exit_code": None,
                        "reason": "runtime_observation_lost_after_confirmed_sdk_finish",
                    },
                },
                post_event_status="done",
                runtime_event_outcome="success",
                last_outcome="success",
                retry_after=0,
            )

        if record.get("status") == "runtime_event_pending":
            try:
                result = report_runtime_terminal(
                    client,
                    project_id,
                    identity,
                    record,
                    record["runtime_event"]["payload"],
                    record["post_event_status"],
                    record["runtime_event_outcome"],
                    checkpoint,
                )
            except _CheckpointReplaced:
                return "pending"
            except Exception:
                LOG.exception(
                    "runtime_terminal recovery failed project=%s step=%s", project_id, step_id,
                )
                if record.get("status") != "runtime_event_pending":
                    raise
                checkpoint(status="runtime_event_pending", retry_after=time.time() + 5)
                return "pending"
            if not result.ok:
                return (
                    "pending"
                    if record.get("status") == "runtime_event_pending"
                    else "needs_attention"
                )
            # A terminal receipt changes cleanup authority. Never fall through
            # to sequence 2 without a later complete scheduler scan.
            return "delivered"

        if record.get("status") == "commit_pending":
            return "delivered"
        cleanup_payload = record.get("cleanup_payload")
        if cleanup_payload is None or record.get("cleanup_confirmed") is True:
            return "delivered"
        try:
            result = report_cleanup_confirmed(
                client,
                project_id,
                identity,
                record,
                cleanup_payload,
                record.get("cleanup_post_event_status", record["status"]),
                checkpoint,
                linux_store=linux_store,
                cleanup_grant=cleanup_grant,
            )
        except _CheckpointReplaced:
            return "pending"
        except Exception:
            LOG.exception(
                "cleanup_confirmed recovery failed project=%s step=%s", project_id, step_id,
            )
            if record.get("status") != "cleanup_event_pending":
                raise
            checkpoint(status="cleanup_event_pending", retry_after=time.time() + 5)
            return "pending"
        if result.ok:
            return "delivered"
        return (
            "pending"
            if record.get("status") == "cleanup_event_pending"
            else "needs_attention"
        )
    except _CheckpointReplaced:
        return "pending"
