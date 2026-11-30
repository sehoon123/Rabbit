from __future__ import annotations

import logging
import time

from cairn.dispatcher.protocol.client import CairnClient, ExecuteIdentity
from cairn.dispatcher.runtime.runtime_terminal import (
    report_cleanup_confirmed,
    report_runtime_terminal,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.server.models import ProjectDetail, Step

LOG = logging.getLogger(__name__)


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


def run_runtime_event_task(
    client: CairnClient,
    project_id: str,
    step_id: str,
    recovery_store: StepRecoveryStore,
    validated_project: ProjectDetail | None = None,
) -> str:
    """Deliver one durable terminal event without recovering worker execution."""
    record = recovery_store.load(project_id, step_id)
    marker = recovery_store.sdk_finish_marker(record)
    if record is None or (
        record.get("status") not in {"runtime_event_pending", "cleanup_event_pending"}
        and not marker
    ):
        return "needs_attention" if record else "ineligible"

    def checkpoint(**updates) -> None:
        updated = {**record, **updates}
        recovery_store.save(updated)
        record.update(updates)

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

    if record.get("status") == "commit_pending":
        # Domain receipt recovery must settle the execution before the Server
        # can accept cleanup for this identity.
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
        )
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
