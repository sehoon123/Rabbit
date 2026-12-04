from __future__ import annotations

from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timezone
import json
import logging
import re
import sys
import time
import uuid

import requests

from cairn.context_capacity import DecisionCapacityReport
from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.decision_context import FrozenDecisionSnapshot, derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import DecisionContextBudgetError, DecisionContextPackage
from cairn.dispatcher.contracts import (
    ParsedDecide,
    parse_json_output,
    validate_decide_payload,
    validate_frozen_candidate_authority,
)
from cairn.dispatcher.prompting import load_prompt, operator_context, render_prompt
from cairn.dispatcher.protocol.client import CairnClient, DecisionIdentity, ProtocolError
from cairn.dispatcher.runtime.cleanup_recovery import is_linux_cleanup_payload, verified_cleanup_payload
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.decision_recovery import (
    DECISION_CAPACITY_REPORT_UNCONFIRMED,
    DECISION_TERMINAL_STATES,
    DecisionRecoveryStore,
    decision_capacity_report_needs_terminal_proof,
    mark_decision_review_required,
    persist_decision_admission_failure,
)
from cairn.dispatcher.runtime.heartbeat import HeartbeatLease
from cairn.dispatcher.runtime.project_review import PROJECT_REVIEW_REQUIRED, project_review_refusal
from cairn.dispatcher.runtime.runtime_terminal import (
    begin_cleanup_observation,
    cleanup_owner_digest,
    cleanup_payload,
    record_cleanup_observation,
    rollback_rejected_cleanup_attempt,
)
from cairn.dispatcher.runtime.execution_trace import (
    TraceRecorder,
    flush_trace_best_effort,
    prepare_trace_spool_best_effort,
    trace_spool_restored_sealed,
)
from cairn.dispatcher.runtime.step_recovery import worker_identity
from cairn.dispatcher.tasks.common import (
    cancel_reason,
    did_timeout,
    project_review_blocks_work,
    run_worker_process,
    stage_worker_prompt,
    task_healthcheck_enabled,
    WorkerProcessAdmissionError,
    write_decision_context_reference,
)
from cairn.dispatcher.workers.base import WorkerDriver
from cairn.dispatcher.workers.registry import get_driver
from cairn.server.models import (
    CandidateModelSource,
    DecisionState,
    ModelConflictCandidate,
    PlanCommit,
    PlanDeltaRequest,
    ProjectDetail,
)

LOG = logging.getLogger(__name__)


def derive_candidate_model_source(
    worker: WorkerConfig,
    driver: WorkerDriver,
) -> CandidateModelSource:
    """Derive bounded provenance from the adapter path selected for this run."""
    configured_model_id = driver.candidate_model_id(worker)
    try:
        return CandidateModelSource.model_validate(
            {
                "driver": driver.type_name,
                "configured_model_id": configured_model_id or None,
            },
            strict=True,
        )
    except ValueError:
        return CandidateModelSource.model_validate(
            {"driver": driver.type_name, "configured_model_id": None},
            strict=True,
        )


def _normalize_step_test_key(step: dict) -> dict:
    normalized = dict(step)
    test_key = normalized.get("test_key")
    if isinstance(test_key, str):
        normalized["test_key"] = re.sub(
            r"-+", "-", test_key.lower().replace("/", "-").replace(":", "-").replace("_", "-"),
        )
    return normalized


def normalize_plan_delta(
    kind: str | ParsedDecide,
    data: dict | None = None,
    identity: DecisionIdentity | None = None,
    *,
    conflict_candidates: tuple[ModelConflictCandidate, ...] = (),
    candidate_model: CandidateModelSource | None = None,
) -> PlanDeltaRequest:
    """Normalize a complete parsed review, or the historical kind/data call shape."""
    if identity is None:
        raise ValueError("a frozen Decision identity is required")
    parsed = kind if isinstance(kind, ParsedDecide) else None
    if parsed is not None:
        if data is not None or conflict_candidates:
            raise ValueError("do not replace members of a parsed Decision")
        kind, data = parsed
        conflict_candidates = parsed.conflict_candidates
    value: dict[str, object] = {"basis": identity.basis()}
    if kind == "complete":
        value["completion"] = data
    elif kind == "terminal_limitation":
        value["no_op"] = {"kind": "terminal_limitation", **(data or {})}
    elif kind == "noop":
        value["no_op"] = {"kind": "work_remains"}
    else:
        mutations = data or {}
        value["steps"] = [
            {"client_key": f"step-{index:03d}", **_normalize_step_test_key(step)}
            for index, step in enumerate(mutations.get("steps", []))
        ]
        value["step_updates"] = mutations.get("step_updates", [])
        value["sub_goals"] = [
            ({"client_key": f"goal-{index:03d}", **change}
             if change.get("action") == "create" else change)
            for index, change in enumerate(mutations.get("sub_goals", []))
        ]
    if conflict_candidates:
        value["conflict_candidates"] = list(conflict_candidates)
        value["candidate_model"] = candidate_model
    if parsed is not None and parsed.review is not None:
        from cairn.dispatcher.shadow_plan import EvidenceReview, ShadowPlanDeltaRequest

        if not isinstance(parsed.review, EvidenceReview):
            raise ValueError("shadow normalization requires a validated review")
        value["review"] = parsed.review
        for step, test in zip(value.get("steps", []), parsed.step_test_identities, strict=True):
            step.update({f"test_{key}": member for key, member in test.model_dump().items()})
        return ShadowPlanDeltaRequest.model_validate(value, strict=True)
    return PlanDeltaRequest.model_validate(value, strict=True)


def _same_identity(record: dict, identity: DecisionIdentity) -> bool:
    return all(
        record.get(field) == getattr(identity, field)
        for field in (
            "execution_id", "project_epoch", "generation", "lease_expires_at",
            "knowledge_revision", "planning_revision", "event_seq", "snapshot_sha256",
        )
    )


def _error_code(response) -> str | None:
    data = response.data
    if not isinstance(data, dict):
        return None
    detail = data.get("detail", data)
    return detail.get("code") if isinstance(detail, dict) and isinstance(detail.get("code"), str) else None


_FAILURE_RELEASE_OUTCOMES = {
    "invalid_plan", "heartbeat_failed", "provider_failed", "parse_failed",
    "runtime_exception", "snapshot_rejected", "executor_submit_failed",
}
_BLOCKED_APPLY_CODES = {
    "APPLY_RECEIPT_TOO_LARGE",
    "DECISION_SNAPSHOT_TOO_LARGE",
    "EVIDENCE_PROJECTION_TOO_LARGE",
    "EVIDENCE_RELATION_LIMIT",
    "EVENT_SEQUENCE_LIMIT",
    "GRAPH_WRITE_BLOCKED",
    "INVALID_EVIDENCE_HISTORY",
    "INVALID_PROJECT_HISTORY",
    "INVALID_PROSPECTIVE_PROJECTION",
    "PLAN_DELTA_TOO_LARGE",
    "PROJECT_EPOCH_LIMIT",
    "PROJECT_REVISION_LIMIT",
}


def _release_result(record: dict, *, terminal: bool, account_failure: bool = False) -> str:
    outcome = record["release_outcome"]
    if account_failure:
        return "failed"
    if outcome == "stale_plan":
        return "continue" if terminal else "release_pending"
    if outcome == "cancelled":
        return "cancelled"
    if outcome == "unhealthy":
        return "unhealthy"
    if outcome == "rejected":
        return "rejected"
    return "continue" if terminal else "release_pending"


def _definitive_authority_rejection(result) -> str | None:
    if result.uncertain:
        return None
    code = _error_code(result)
    if result.status_code == 403:
        return code or "forbidden"
    if result.status_code == 409 and code in {
        "UNRESOLVED_DECISION_AUTHORITY",
        "STALE_DECISION_FENCE",
        "STALE_DECISION_IDENTITY",
    }:
        return code
    if 300 <= result.status_code < 400:
        return code or "redirect"
    return None


def _authority_pending(
    client: CairnClient,
    store: DecisionRecoveryStore,
    record: dict,
    identity: DecisionIdentity,
) -> str:
    """Recheck exact authority without renewing or releasing it."""
    state_result = client.get_decision_state(record["project_id"], identity)
    attempts = record.get("authority_attempts", 0) + 1
    state = state_result.data if state_result.ok else None
    terminal = bool(
        state is not None
        and state.status in DECISION_TERMINAL_STATES
        and not state.current
    )
    authority_code = _definitive_authority_rejection(state_result)
    definitive_rejection = authority_code is not None
    if terminal:
        record.update(
            status="done",
            authority_attempts=attempts,
            reason=f"authority_terminal:{state.status}",
            retry_after=0,
        )
        record.pop("authority_mode", None)
        record.pop("authority_context", None)
    elif definitive_rejection:
        record.update(
            status="needs_attention",
            authority_attempts=attempts,
            reason=f"authority_rejected:{authority_code}",
            retry_after=0,
            cleanup_delivery_blocked=True,
        )
        record.pop("authority_mode", None)
        record.pop("authority_context", None)
    else:
        record.update(
            status="authority_pending",
            authority_mode="state_recheck",
            authority_attempts=attempts,
            reason=(
                f"authority_nonterminal:{state.status}:{str(state.current).lower()}"
                if state is not None
                else f"authority_state_unresolved:{state_result.status_code}"
            ),
            retry_after=time.time() + min(60, 2 ** min(attempts, 6)),
        )
    store.save(record)
    if definitive_rejection:
        return "needs_attention"
    return _release_result(record, terminal=True) if terminal and record.get("release_outcome") else (
        "continue" if terminal else "authority_pending"
    )


def _release_pending(
    client: CairnClient,
    store: DecisionRecoveryStore,
    record: dict,
    identity: DecisionIdentity,
    outcome: str,
) -> str:
    # A definitive apply conflict will never replay its body; release recovery
    # retains only the exact Decision identity and stable release key.
    existing_outcome = record.get("release_outcome")
    if existing_outcome is not None and existing_outcome != outcome:
        record.update(status="needs_attention", reason="release_outcome_changed", retry_after=0)
        store.save(record)
        return "needs_attention"
    if "context_capacity_report" in record:
        report = DecisionCapacityReport.model_validate(record["context_capacity_report"])
        response = client.report_decision_capacity(record["project_id"], identity, report)
        refusal = project_review_refusal(response.status_code, response.data)
        confirmed_capacity = (
            refusal is not None and refusal.hold_persisted
            and response.data["detail"].get("reason") == "context_capacity_exhausted"
        )
        if not response.uncertain and (response.status_code == 204 or confirmed_capacity):
            LOG.info(
                "Decision capacity report verified project=%s execution=%s hold_persisted=%s",
                record["project_id"], identity.execution_id, confirmed_capacity,
            )
            del record["context_capacity_report"]
        else:
            LOG.warning(
                "Decision capacity report unconfirmed project=%s execution=%s status=%d; release withheld",
                record["project_id"], identity.execution_id, response.status_code,
            )
            uncertain = response.uncertain or response.status_code == 0 or response.status_code >= 500
            record.update(
                status="release_pending" if uncertain else "needs_attention",
                reason=f"{DECISION_CAPACITY_REPORT_UNCONFIRMED}:{response.status_code}",
                retry_after=time.time() + 5 if uncertain else 0,
            )
            store.save(record)
            return "release_pending" if uncertain else "needs_attention"
    account_failure = outcome in _FAILURE_RELEASE_OUTCOMES and not record.get(
        "failure_accounted", False,
    )
    record.pop("plan_delta", None)
    record.update(
        status="release_pending",
        release_outcome=outcome,
        failure_accounted=record.get("failure_accounted", False) or account_failure,
        reason="release_requested",
        release_attempts=record.get("release_attempts", 0) + 1,
        retry_after=0,
    )
    store.save(record)
    response = client.release_decision(
        record["project_id"], record["worker"], identity, record["release_key"],
    )
    if response.ok:
        record.update(status="done", reason="release_confirmed", retry_after=0)
    elif response.status_code == 409 and not response.uncertain:
        state_result = client.get_decision_state(record["project_id"], identity)
        state = state_result.data if state_result.ok else None
        if (
            state is not None
            and state.status in DECISION_TERMINAL_STATES
            and not state.current
        ):
            record.update(
                status="done",
                reason=f"authority_terminal:{state.status}",
                retry_after=0,
            )
        else:
            attempts = record.get("authority_attempts", 0) + 1
            quarantine = attempts >= 3
            record.update(
                status="authority_pending" if quarantine else "release_pending",
                authority_attempts=attempts,
                reason=(
                    f"authority_nonterminal:{state.status}:{str(state.current).lower()}"
                    if state is not None
                    else f"authority_state_unresolved:{state_result.status_code}"
                ),
                retry_after=time.time() + min(60, 2 ** min(attempts, 6)),
            )
            if quarantine:
                record.update(
                    authority_mode="state_recheck",
                    authority_context="release_pending",
                )
    elif response.status_code == 0 or response.uncertain or response.status_code >= 500:
        record.update(
            status="release_pending",
            reason=f"release_uncertain:{response.status_code}",
            retry_after=time.time() + min(60, 2 ** min(record["release_attempts"], 5)),
        )
    else:
        record.update(
            status="needs_attention",
            reason=f"release_rejected:{response.status_code}",
            retry_after=0,
        )
    store.save(record)
    return _release_result(
        record, terminal=record["status"] == "done", account_failure=account_failure,
    )


def _validate_candidate_commit_against_frozen_relations(
    record: dict,
    delta: PlanDeltaRequest,
    commit: PlanCommit,
) -> None:
    """Bind each candidate result to the exact relation in the frozen snapshot."""
    if not delta.conflict_candidates:
        return
    snapshot = ProjectDetail.model_validate_json(record["snapshot_json"], strict=True)
    relations = (
        snapshot.evidence.relations
        if snapshot.evidence is not None
        and snapshot.evidence.policy == "rabbit:evidence-current-use:v2"
        else []
    )
    candidates: dict[tuple[str, str], int] = {}
    confirmations: dict[tuple[str, str], int] = {}
    for relation in relations:
        if relation.command == "conflict_candidate":
            candidates[tuple(relation.fact_ids)] = relation.audit.event_seq
        elif relation.command == "confirm_conflict":
            confirmations[tuple(relation.fact_ids)] = relation.audit.event_seq

    results = commit.conflict_candidate_results
    if results is None or len(results) != len(delta.conflict_candidates):
        raise ValueError("candidate result coverage differs from frozen request")
    for proposal, result in zip(delta.conflict_candidates, results, strict=True):
        pair = tuple(proposal.fact_ids)
        if pair in confirmations:
            expected = ("already_confirmed", confirmations[pair])
        elif pair in candidates:
            expected = ("already_recorded", candidates[pair])
        else:
            expected = ("recorded", result.event_seq)
        if (result.status, result.event_seq) != expected:
            raise ValueError("candidate result differs from frozen relation authority")


def _apply_pending(
    client: CairnClient,
    store: DecisionRecoveryStore,
    record: dict,
    identity: DecisionIdentity,
) -> str:
    delta = PlanDeltaRequest.model_validate(record["plan_delta"], strict=True)
    record.update(
        commit_attempts=record.get("commit_attempts", 0) + 1,
        retry_after=0,
    )
    store.save(record)
    response = client.apply_plan(
        record["project_id"], identity, delta, record["commit_key"],
    )
    if response.ok and not response.uncertain:
        try:
            # CairnClient turns every non-uncertain wire success into PlanCommit.
            # Lightweight in-process test clients may return no modeled body.
            if delta.conflict_candidates and isinstance(response.data, PlanCommit):
                _validate_candidate_commit_against_frozen_relations(
                    record, delta, response.data,
                )
        except (KeyError, TypeError, ValueError):
            record.update(
                status="needs_attention",
                reason="apply_unresolved:candidate_relation_mismatch",
                retry_after=0,
            )
            store.save(record)
            return "needs_attention"
        completed = {**record, "status": "done", "reason": "plan_committed", "retry_after": 0}
        completed.pop("plan_delta", None)
        store.save(completed)
        record.clear()
        record.update(completed)
        return "success"
    if project_review_refusal(response.status_code, response.data) is not None:
        # Keep the exact body and key as evidence, but do not release into another Decide.
        return mark_decision_review_required(store, record)
    if response.status_code == 0 or response.status_code >= 500:
        record.update(
            status="commit_pending",
            reason="apply_outcome_uncertain",
            retry_after=time.time() + min(60, 2 ** min(record["commit_attempts"], 5)),
        )
        store.save(record)
        return "commit_pending"
    code = _error_code(response)
    if response.uncertain or code in {
        "IDEMPOTENCY_CONFLICT", "INVALID_APPLY_RECEIPT", "UNRESOLVED_DECISION_AUTHORITY",
    }:
        record.update(
            status="needs_attention",
            reason=f"apply_unresolved:{code or 'malformed_success'}",
            retry_after=0,
        )
        store.save(record)
        return "needs_attention"
    if code in _BLOCKED_APPLY_CODES:
        # These failures describe Server history/capacity, not a model plan that
        # can safely be replaced.  Preserve the exact body/key for intervention.
        record.update(
            status="needs_attention",
            reason=f"apply_blocked:{code}",
            retry_after=0,
        )
        store.save(record)
        return "needs_attention"
    if code in {"STALE_DECISION_FENCE", "STALE_DECISION_IDENTITY"}:
        return _release_pending(client, store, record, identity, "stale_plan")
    if code == "INVALID_PLAN_DELTA" or response.status_code == 422:
        return _release_pending(client, store, record, identity, "invalid_plan")
    record.update(
        status="needs_attention",
        reason=f"apply_rejected:{response.status_code}:{code or 'unknown'}",
        retry_after=0,
    )
    store.save(record)
    return "needs_attention"


def run_decision_cleanup_recovery(
    client: CairnClient,
    store: DecisionRecoveryStore,
    project_id: str,
    *,
    linux_store,
    cleanup_grant,
) -> str:
    """Deliver only scanner-authorized cleanup; never replay Decision domain work."""
    record = store.load(project_id)
    if (
        type(record) is not dict
        or record.get("status") != "cleanup_event_pending"
        or record.get("cleanup_confirmed") is True
    ):
        # Still enter the sender so the attempted grant is irreversibly spent.
        if cleanup_grant is not None:
            cleanup_grant.reserve()
        return "cleanup_waiting"
    try:
        identity = store.identity(record)
    except (AttributeError, KeyError, TypeError, ValueError):
        cleanup_grant.reserve()
        return "cleanup_waiting"
    return _deliver_decision_cleanup(
        client, store, record, identity,
        linux_store=linux_store, cleanup_grant=cleanup_grant,
    )


def _recover_rejected_capacity_report(
    client: CairnClient, store: DecisionRecoveryStore, record: dict,
) -> str:
    project_id = record["project_id"]
    current, digest = store.load_with_digest(project_id)
    if digest is None or current != record or record["retry_after"] > time.time():
        return "needs_attention"
    identity = store.identity(record)
    try:
        result = client.get_decision_state(project_id, identity)
    except (ProtocolError, requests.RequestException):
        result = None
    state = result.data if result is not None and result.status_code == 200 and result.ok else None
    if (
        isinstance(state, DecisionState) and not state.current and state.status in DECISION_TERMINAL_STATES
        and (state.project_id, state.execution_id, state.owner_actor, state.project_epoch, state.generation)
        == (project_id, identity.execution_id, "service:dispatcher", identity.project_epoch, identity.generation)
    ):
        # Retire only the report delivery block. Keep its evidence and the input
        # budget guard; terminal authority is neither cleanup nor hold clearance.
        resolved = {**record, "status": "done", "reason": f"authority_terminal:{state.status}", "retry_after": 0}
        return "continue" if store.save_if_digest(resolved, digest) else "needs_attention"
    attempts = record.get("authority_attempts", 0) + 1
    store.save_if_digest({
        **record, "authority_attempts": attempts, "retry_after": time.time() + min(60, 2 ** min(attempts, 6)),
    }, digest)
    return "needs_attention"


def run_decision_receipt_recovery(
    client: CairnClient,
    store: DecisionRecoveryStore,
    record: dict,
    worker: WorkerConfig | None = None,
    *,
    linux_store=None,
    cleanup_grant=None,
) -> str:
    """Deliver a journaled command or recheck its terminal state; never starts worker runtime."""
    if cleanup_grant is not None:
        cleanup_outcome = run_decision_cleanup_recovery(
            client, store, cleanup_grant.project_id,
            linux_store=linux_store, cleanup_grant=cleanup_grant,
        )
        return "continue" if cleanup_outcome == "delivered" else cleanup_outcome
    if decision_capacity_report_needs_terminal_proof(record):
        return _recover_rejected_capacity_report(client, store, record)
    identity = store.identity(record)
    try:
        if record["status"] == "commit_pending":
            outcome = _apply_pending(client, store, record, identity)
        elif record["status"] == "release_pending":
            outcome = _release_pending(
                client, store, record, identity, record["release_outcome"],
            )
        elif record["status"] == "authority_pending":
            outcome = _authority_pending(client, store, record, identity)
            if outcome == "authority_pending":
                # Cleanup evidence is publishable only after the exact Decision
                # tuple is terminal. The persisted deadline gates the next sweep.
                return outcome
        elif record["status"] == "cleanup_event_pending" or (
            record.get("cleanup_payload") is not None
            and record.get("cleanup_confirmed") is not True
        ):
            outcome = "continue"
        else:
            return "needs_attention"
        if (
            record.get("cleanup_payload") is not None
            and record.get("cleanup_confirmed") is not True
        ):
            cleanup_outcome = _deliver_decision_cleanup(
                client,
                store,
                record,
                identity,
                linux_store=linux_store,
                cleanup_grant=cleanup_grant,
            )
            if cleanup_outcome in {"cleanup_pending", "cleanup_waiting"}:
                return cleanup_outcome
            if cleanup_outcome == "needs_attention":
                return "needs_attention"
        return outcome
    finally:
        if worker is not None:
            recorder = TraceRecorder(worker)
            spool = prepare_trace_spool_best_effort(
                recorder,
                root=store.root / "execution-traces",
                execution_id=identity.execution_id,
                execution_kind="decide",
            )
            flush_trace_best_effort(
                client,
                project_id=record["project_id"],
                execution_id=identity.execution_id,
                execution_kind="decide",
                recorder=recorder,
                spool=spool,
                upload=trace_spool_restored_sealed(
                    spool,
                    execution_id=identity.execution_id,
                    execution_kind="decide",
                ),
            )


def _quarantine_context_failure(
    store: DecisionRecoveryStore,
    record: dict,
    *,
    reason: str,
) -> str:
    """Persist a context quarantine when possible, but never convert it to release."""
    record.update(status="needs_attention", reason=reason, retry_after=0)
    try:
        store.save(record)
    except Exception:
        # save() may fail before replacement or after replacement while syncing the
        # directory.  Either state must remain retryable/quarantined, never released.
        LOG.exception(
            "保存 DecisionContext quarantine 失败 项目=%s 原因=%s",
            record.get("project_id"), reason,
        )
    return "needs_attention"


def _canonical_lease_expiry_utc(value: str) -> datetime:
    parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=timezone.utc,
    )
    if parsed.strftime("%Y-%m-%dT%H:%M:%SZ") != value:
        raise ValueError("noncanonical lease expiry")
    return parsed


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _admit_running_decision(
    client: CairnClient,
    store: DecisionRecoveryStore,
    record: dict,
    identity: DecisionIdentity,
    *,
    require_fresh: bool = False,
) -> DecisionIdentity | None:
    """Durably bind a renewed lease; process admission also requires a fresh receipt."""
    try:
        heartbeat = client.heartbeat_decision(
            record["project_id"], record["worker"], identity,
        )
    except Exception as exc:
        LOG.exception("Decision admission heartbeat 异常 项目=%s", record["project_id"])
        heartbeat = None
        failure_reason = f"admission_heartbeat_exception:{type(exc).__name__}"
    else:
        failure_reason = f"admission_heartbeat_unresolved:{heartbeat.status_code}"

    if heartbeat is None or not heartbeat.ok:
        persist_decision_admission_failure(store, record, reason=failure_reason, heartbeat=heartbeat)
        return None
    if require_fresh and (
        heartbeat.status_code != 200 or heartbeat.headers.get("X-Rabbit-Receipt-Replayed") != "false"
    ):
        # A replay proves a past renewal, not authority to release a process now.
        persist_decision_admission_failure(store, record, reason="admission_heartbeat_not_fresh")
        return None

    try:
        refreshed = DecisionIdentity.from_headers(heartbeat.headers)
    except ValueError:
        reason = "admission_heartbeat_malformed"
    else:
        if refreshed.same_fence(identity):
            lease_expiry = _canonical_lease_expiry_utc(refreshed.lease_expires_at)
            if lease_expiry <= _utc_now():
                persist_decision_admission_failure(
                    store, record, reason="admission_heartbeat_expired",
                )
                return None
            record.update(
                lease_expires_at=refreshed.lease_expires_at,
                reason="",
                retry_after=0,
            )
            try:
                store.save(record)
            except Exception:
                LOG.exception(
                    "保存 Decision admission lease 失败 项目=%s",
                    record["project_id"],
                )
                return None
            if lease_expiry <= _utc_now():
                persist_decision_admission_failure(
                    store, record, reason="admission_lease_expired_after_save",
                )
                return None
            return refreshed
        reason = "admission_heartbeat_fence_changed"

    record.update(status="needs_attention", reason=reason, retry_after=0)
    try:
        store.save(record)
    except Exception:
        LOG.exception(
            "保存 Decision admission quarantine 失败 项目=%s",
            record["project_id"],
        )
    return None


def _mock_decide_prompt(
    template: str,
    package: DecisionContextPackage,
    frozen: FrozenDecisionSnapshot,
    max_steps: int,
) -> str:
    context = json.loads(package.context)
    values = {
        "max_steps": max_steps,
        "fact_count": len(frozen.detail.facts),
        "fact_ids": sorted((row["id"] for row in context["facts"]), key=lambda value: (value != "origin", value)),
        "active_goal_ids": sorted(goal.id for goal in frozen.detail.goals if goal.status == "active"),
        "open_steps": context["open_steps"],
    }
    return render_prompt(template, {
        key: json.dumps(value, ensure_ascii=False, separators=(",", ":")) for key, value in values.items()
    })


def _decision_trace_can_seal(
    recovery_store: DecisionRecoveryStore,
    project_id: str,
    identity: DecisionIdentity,
) -> bool:
    checker = getattr(recovery_store, "confirmed_non_runnable", None)
    if not callable(checker):
        return False
    try:
        return bool(checker(project_id, identity))
    except Exception:
        LOG.exception("Decision trace durable seal 확인 실패 项目=%s", project_id)
        return False


def _restore_decision_cleanup_observation(
    record: dict,
    runtime_observation: dict[str, dict[str, object | None]],
) -> None:
    stored_observation = record.get("cleanup_observation")
    if isinstance(stored_observation, dict):
        runtime_observation["cleanup_observation"] = deepcopy(stored_observation)


def legacy_linux_decision_cleanup_ledger(record: dict, linux_store) -> bool:
    observation = record.get("cleanup_observation")
    return linux_store is not None and isinstance(observation, dict) and observation.get("version") != 2


def _deliver_decision_cleanup(
    client: CairnClient,
    store: DecisionRecoveryStore,
    record: dict,
    identity: DecisionIdentity,
    *,
    linux_store=None,
    cleanup_grant=None,
) -> str:
    if cleanup_grant is not None and not cleanup_grant.reserve():
        return "cleanup_waiting"
    payload = record.get("cleanup_payload")
    if payload is None or record.get("cleanup_confirmed") is True:
        return "delivered"
    if record.get("cleanup_delivery_blocked") is True or legacy_linux_decision_cleanup_ledger(record, linux_store):
        return "needs_attention"
    if record.get("status") in {
        "commit_pending", "release_pending", "authority_pending",
    }:
        return "domain_pending"
    guarded_linux_send = is_linux_cleanup_payload(payload)
    if cleanup_grant is not None and not guarded_linux_send:
        return "cleanup_waiting"
    if guarded_linux_send and cleanup_grant is None:
        return "cleanup_waiting"

    def persist(updates: dict, *, remove: tuple[str, ...] = ()) -> bool:
        updated = {**record, **updates}
        for field in remove:
            updated.pop(field, None)
        if guarded_linux_send:
            if not cleanup_grant.save_if_current(updated):
                return False
        else:
            store.save(updated)
        record.clear()
        record.update(updated)
        return True

    reloaded_identity = identity
    if guarded_linux_send:
        try:
            reloaded_identity = store.identity(record)
        except (AttributeError, KeyError, TypeError, ValueError):
            reloaded_identity = None
    if (verified_cleanup_payload(record, "decide", linux_store, payload) is None
            or reloaded_identity is None
            or not identity.same_fence(reloaded_identity)):
        if not guarded_linux_send:
            persist({"cleanup_retry_after": time.time() + 5})
        return "cleanup_waiting"
    # Lease renewal changes only the mutable expiry. Guarded historical
    # verification and publication use the exact identity reloaded from disk.
    identity = reloaded_identity
    if not record.get("cleanup_event_key"):
        if guarded_linux_send:
            return "cleanup_waiting"
        persist({"cleanup_event_key": str(uuid.uuid4())})

    if record.get("status") != "cleanup_event_pending" or guarded_linux_send:
        if guarded_linux_send:
            if not cleanup_grant.revalidate(record):
                return "cleanup_waiting"
            # The historical read must not hold recovery namespace locks, but it
            # also must not run on authority already invalidated after the scan.
            cleanup_grant.release_send_boundary()
        try:
            state_result = client.get_decision_state(record["project_id"], identity)
        except Exception:
            persist({"cleanup_retry_after": time.time() + 5})
            return "cleanup_waiting"
        rejection = _definitive_authority_rejection(state_result)
        if rejection is not None:
            persist({
                "status": "needs_attention",
                "reason": f"cleanup_authority_rejected:{rejection}",
                "cleanup_retry_after": 0,
                "retry_after": 0,
                "last_cleanup_event_status": state_result.status_code,
                "cleanup_delivery_blocked": True,
            })
            return "needs_attention"
        state = state_result.data if state_result.ok and not state_result.uncertain else None
        if (
            state is None
            or state.current
            or state.status not in DECISION_TERMINAL_STATES
        ):
            persist({"cleanup_retry_after": time.time() + 5})
            return "cleanup_waiting"
    if record.get("status") != "cleanup_event_pending":
        if guarded_linux_send:
            return "cleanup_waiting"
        post_status = (
            record["status"]
            if record.get("status") in {"done", "needs_attention"}
            else "needs_attention"
        )
        persist({
            "status": "cleanup_event_pending",
            "cleanup_event": {
                "runtime_seq": 1,
                "type": "cleanup_confirmed",
                "payload": payload,
            },
            "cleanup_post_event_status": post_status,
            "cleanup_retry_after": 0,
            "retry_after": 0,
        })

    event = record["cleanup_event"]
    if verified_cleanup_payload(record, "decide", linux_store, event["payload"]) is None:
        if not guarded_linux_send:
            persist({"cleanup_retry_after": time.time() + 5})
        return "cleanup_waiting"
    try:
        if guarded_linux_send and not cleanup_grant.revalidate(record):
            return "cleanup_waiting"
        try:
            result = client.record_runtime_event(
                record["project_id"],
                identity,
                event["runtime_seq"],
                event["type"],
                event["payload"],
                record["cleanup_event_key"],
                **({"single_attempt": True} if guarded_linux_send else {}),
            )
        except Exception:
            persist({
                "status": "cleanup_event_pending",
                "cleanup_retry_after": time.time() + 5,
                "retry_after": time.time() + 5,
            })
            return "cleanup_pending"
        if result.ok:
            persist({
                "status": record["cleanup_post_event_status"],
                "cleanup_confirmed": True,
                "cleanup_retry_after": 0,
                "retry_after": 0,
                "last_cleanup_event_status": result.status_code,
                "cleanup_delivery_blocked": False,
            }, remove=("cleanup_event", "cleanup_post_event_status"))
            return "delivered"
        if (
            result.status_code == 0 or result.uncertain or result.status_code >= 500
            or result.status_code == 409
            and type(result.data) is dict
            and result.data.get("detail") in {
                "CLEANUP_EXECUTION_ACTIVE", "Runtime lifecycle event conflict",
            }
        ):
            persist({
                "status": "cleanup_event_pending",
                "cleanup_retry_after": time.time() + 5,
                "retry_after": time.time() + 5,
                "last_cleanup_event_status": result.status_code,
            })
            return "cleanup_pending"
        persist({
            "status": "needs_attention",
            "reason": "cleanup_event_rejected",
            "cleanup_retry_after": 0,
            "retry_after": 0,
            "last_cleanup_event_status": result.status_code,
            "cleanup_delivery_blocked": True,
        })
        return "needs_attention"
    finally:
        if guarded_linux_send:
            cleanup_grant.release_send_boundary()


def decision_cleanup_verification_available(linux_store) -> bool:
    return linux_store is not None or sys.platform == "win32"


def prior_decision_cleanup_unconfirmed(record: dict, linux_store) -> bool:
    observation = record.get("cleanup_observation")
    return (
        bool(observation and observation.get("process_count"))
        and decision_cleanup_verification_available(linux_store)
        and verified_cleanup_payload(
            record, "decide", linux_store, cleanup_payload(observation),
        ) is None
    )


def run_decide_task(
    config: DispatchConfig,
    client: CairnClient,
    container_manager: ContainerManager,
    project_id: str,
    worker: WorkerConfig,
    identity: DecisionIdentity,
    release_key: str,
    commit_key: str,
    cancellation: TaskCancellation,
    recovery_store: DecisionRecoveryStore,
    resolved_local_command: tuple[str, ...] | None = None,
) -> str:
    if cancellation is not None and cancellation.shutdown_requested:
        return "cancelled"
    trace_recorder = TraceRecorder(worker)
    trace_spool = prepare_trace_spool_best_effort(
        trace_recorder,
        root=recovery_store.root / "execution-traces",
        execution_id=identity.execution_id,
        execution_kind="decide",
    )
    initial_phase_count = trace_recorder.phase_count
    restored_sealed = trace_spool_restored_sealed(
        trace_spool,
        execution_id=identity.execution_id,
        execution_kind="decide",
    )
    runtime_observation: dict[str, dict[str, object | None]] = {}
    try:
        outcome = _run_decide_task(
            config,
            client,
            container_manager,
            project_id,
            worker,
            identity,
            release_key,
            commit_key,
            cancellation,
            recovery_store,
            resolved_local_command=resolved_local_command,
            runtime_observation=runtime_observation,
            trace_recorder=trace_recorder,
        )
        record = recovery_store.load(project_id)
        if record is not None:
            try:
                _deliver_decision_cleanup(
                    client, recovery_store, record, identity,
                    linux_store=getattr(container_manager, "linux_supervisor_store", None),
                )
            except Exception:
                # Durable proof and event identity remain in the journal; the
                # receipt sweep retries publication without rerunning Decision.
                LOG.exception(
                    "Decision cleanup confirmation failed project=%s execution=%s",
                    project_id,
                    identity.execution_id,
                )
        return outcome
    finally:
        flush_trace_best_effort(
            client,
            project_id=project_id,
            execution_id=identity.execution_id,
            execution_kind="decide",
            recorder=trace_recorder,
            spool=trace_spool,
            upload=(
                trace_recorder.has_phases
                and _decision_trace_can_seal(
                    recovery_store, project_id, identity,
                )
                and (
                    trace_recorder.phase_count > initial_phase_count
                    or restored_sealed
                )
            ),
        )


def _run_decide_task(
    config: DispatchConfig,
    client: CairnClient,
    container_manager: ContainerManager,
    project_id: str,
    worker: WorkerConfig,
    identity: DecisionIdentity,
    release_key: str,
    commit_key: str,
    cancellation: TaskCancellation,
    recovery_store: DecisionRecoveryStore,
    *,
    resolved_local_command: tuple[str, ...] | None,
    runtime_observation: dict[str, dict[str, object | None]],
    trace_recorder: TraceRecorder,
) -> str:
    record = recovery_store.load(project_id)
    if record is None or not _same_identity(record, identity):
        return "needs_attention"
    _restore_decision_cleanup_observation(record, runtime_observation)
    observation = record.get("cleanup_observation")
    linux_store = getattr(container_manager, "linux_supervisor_store", None)
    if legacy_linux_decision_cleanup_ledger(record, linux_store):
        record["cleanup_delivery_blocked"] = True
        if not (record["status"] == "running" and cancellation.is_cancelled):
            record.update(status="needs_attention", reason="legacy_cleanup_observation_unresolved", retry_after=0)
            recovery_store.save(record)
            return "needs_attention"
        # An exact cancellation may still release authority. _release_pending
        # saves the delivery block before making the release request.
    if record.get("release_key") != release_key or record.get("commit_key") != commit_key:
        record.update(status="needs_attention", reason="recovery_key_changed")
        recovery_store.save(record)
        return "needs_attention"
    try:
        task_worker_identity = worker_identity(worker)
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        task_worker_identity = None
    if record.get("worker_identity") != task_worker_identity:
        record.update(
            status="needs_attention",
            reason="worker_identity_changed",
            retry_after=0,
        )
        recovery_store.save(record)
        return "needs_attention"
    if record["status"] == "done":
        if record.get("release_outcome") is not None:
            return _release_result(record, terminal=True)
        return "success" if record.get("reason") == "plan_committed" else "continue"
    if record["status"] == "release_pending":
        return _release_pending(
            client, recovery_store, record, identity, record["release_outcome"],
        )

    lease: HeartbeatLease | None = None
    lease_started = False
    try:
        # Receipt recovery is authoritative and must not rebuild context or start a
        # heartbeat worker.  It remains ahead of fresh running-task admission.
        if record["status"] == "commit_pending":
            return _apply_pending(client, recovery_store, record, identity)
        if record["status"] != "running":
            record.update(status="needs_attention", reason="invalid_task_recovery_state")
            recovery_store.save(record)
            return "needs_attention"
        if project_review_blocks_work(cancellation):
            return mark_decision_review_required(recovery_store, record)
        if record.get("version") != 2:
            record.update(status="needs_attention", reason="legacy_context_unpinned")
            recovery_store.save(record)
            return "needs_attention"
        snapshot_bytes = record["snapshot_json"].encode("utf-8")
        try:
            context_pin = derive_decision_context_pin(
                snapshot_bytes,
                identity,
                project_id=project_id,
                project_created_at=record["project_instance"][0],
                policy=record["context_policy"],
            )
        except Exception as exc:
            detail = str(exc) if isinstance(exc, DecisionContextBudgetError) else type(exc).__name__
            return _quarantine_context_failure(
                recovery_store,
                record,
                reason=f"context_rebuild_failed:{detail}",
            )
        if not context_pin.matches(
            record.get("context_policy"), record.get("context_sha256")
        ):
            return _quarantine_context_failure(
                recovery_store,
                record,
                reason="decision_context_pin_mismatch",
            )

        if project_review_blocks_work(cancellation):
            return mark_decision_review_required(recovery_store, record)
        if cancellation.is_cancelled:
            return _release_pending(client, recovery_store, record, identity, "cancelled")
        if config.runtime.execution == "local":
            if prior_decision_cleanup_unconfirmed(record, linux_store):
                record.update(
                    status="needs_attention", reason="prior_decision_cleanup_unconfirmed", retry_after=0,
                )
                recovery_store.save(record)
                return "needs_attention"
            if (
                observation and observation.get("process_count")
                and not decision_cleanup_verification_available(linux_store)
            ):
                LOG.warning(
                    "Decision cleanup cannot be verified on this platform; continuing project=%s execution=%s",
                    project_id, identity.execution_id,
                )
        refreshed_identity = _admit_running_decision(
            client, recovery_store, record, identity,
        )
        if refreshed_identity is None:
            if record.get("reason") == PROJECT_REVIEW_REQUIRED:
                return PROJECT_REVIEW_REQUIRED
            return "needs_attention" if record.get("status") == "needs_attention" else "heartbeat_pending"
        identity = refreshed_identity
        lease = HeartbeatLease.for_decision(
            client, project_id, worker.name, identity, config.runtime.interval,
            project_review_required=lambda: project_review_blocks_work(cancellation),
        )
        lease.start()
        lease_started = True

        def stop_setup_if_unavailable() -> str | None:
            if project_review_blocks_work(cancellation, lease):
                return mark_decision_review_required(recovery_store, record)
            if cancellation.is_cancelled:
                return _release_pending(
                    client, recovery_store, record, identity, "cancelled",
                )
            if lease.failure is not None:
                return _release_pending(
                    client, recovery_store, record, identity, "heartbeat_failed",
                )
            if _canonical_lease_expiry_utc(identity.lease_expires_at) <= _utc_now():
                persist_decision_admission_failure(
                    recovery_store,
                    record,
                    reason="admission_lease_expired_during_setup",
                )
                return (
                    "needs_attention"
                    if record.get("status") == "needs_attention"
                    else "heartbeat_pending"
                )
            return None

        stopped = stop_setup_if_unavailable()
        if stopped is not None:
            return stopped

        driver = get_driver(worker.type, config.runtime.execution)
        if (
            config.runtime.execution == "local"
            and worker.type == "pi"
            and worker.pi_execute_backend == "cli"
        ):
            if resolved_local_command is None:
                return _release_pending(
                    client, recovery_store, record, identity, "unhealthy",
                )
            driver = driver.with_frozen_local_command(resolved_local_command)
        task_started = time.perf_counter()
        container_name = container_manager.ensure_running(project_id)
        stopped = stop_setup_if_unavailable()
        if stopped is not None:
            return stopped
        health = (
            driver.check_health(worker, timeout=config.runtime.healthcheck_timeout)
            if task_healthcheck_enabled(config)
            else None
        )
        stopped = stop_setup_if_unavailable()
        if stopped is not None:
            return stopped
        if health is not None and not health.ok:
            return _release_pending(
                client, recovery_store, record, identity, "unhealthy",
            )

        frozen = context_pin.frozen
        max_steps = config.tasks.decide.max_steps if config.tasks.decide else 3
        template = load_prompt(config.runtime.prompt_group, "decide.md")
        stopped = stop_setup_if_unavailable()
        if stopped is not None:
            return stopped
        try:
            package = context_pin.model_package()
        except DecisionContextBudgetError as exc:
            return _quarantine_context_failure(
                recovery_store, record, reason=f"context_rebuild_failed:{exc}",
            )
        stopped = stop_setup_if_unavailable()
        if stopped is not None:
            return stopped

        mock_prompt = config.runtime.prompt_group == "mock"
        context_reference_scope = nullcontext("") if mock_prompt else write_decision_context_reference(
            container_manager, container_name, package, recovery_root=recovery_store.root,
        )
        with context_reference_scope as context_reference:
            stopped = stop_setup_if_unavailable()
            if stopped is not None:
                return stopped
            if mock_prompt:
                prompt = _mock_decide_prompt(template, package, frozen, max_steps)
            else:
                prompt = operator_context(frozen.detail) + render_prompt(
                    template,
                    {"decision_context_ref": context_reference, "max_steps": str(max_steps)},
                )

            stopped = stop_setup_if_unavailable()
            if stopped is not None:
                return stopped
            session = driver.prepare_session()
            stopped = stop_setup_if_unavailable()
            if stopped is not None:
                return stopped
            pre_start_outcome: str | None = None

            def admit_process_start() -> bool:
                nonlocal identity, pre_start_outcome
                if project_review_blocks_work(cancellation, lease):
                    pre_start_outcome = mark_decision_review_required(recovery_store, record)
                    return False
                if cancellation.is_cancelled:
                    pre_start_outcome = _release_pending(
                        client, recovery_store, record, identity, "cancelled",
                    )
                    return False
                if lease.failure is not None:
                    pre_start_outcome = _release_pending(
                        client, recovery_store, record, identity, "heartbeat_failed",
                    )
                    return False
                final_identity = _admit_running_decision(
                    client, recovery_store, record, identity, require_fresh=True,
                )
                if final_identity is None:
                    pre_start_outcome = (
                        PROJECT_REVIEW_REQUIRED if record.get("reason") == PROJECT_REVIEW_REQUIRED
                        else "needs_attention" if record.get("status") == "needs_attention"
                        else "heartbeat_pending"
                    )
                    return False
                identity = final_identity
                if project_review_blocks_work(cancellation, lease):
                    pre_start_outcome = mark_decision_review_required(recovery_store, record)
                    return False
                if cancellation.is_cancelled:
                    pre_start_outcome = _release_pending(
                        client, recovery_store, record, identity, "cancelled",
                    )
                    return False
                if lease.failure is not None:
                    pre_start_outcome = _release_pending(
                        client, recovery_store, record, identity, "heartbeat_failed",
                    )
                    return False
                return True

            with stage_worker_prompt(container_manager, worker, prompt) as process_prompt:
                command = driver.build_decide(worker, process_prompt, session)
                stopped = stop_setup_if_unavailable()
                if stopped is not None:
                    return stopped
                def cleanup_checkpoint(**updates) -> None:
                    record.update(updates)
                    recovery_store.save(record)

                cleanup_attempt = begin_cleanup_observation(
                    runtime_observation,
                    cleanup_checkpoint,
                    owner_digest=cleanup_owner_digest(
                        "decide", project_id, record.get("project_instance"),
                        identity.execution_id, identity.project_epoch,
                        identity.generation, identity.snapshot_sha256, "decide",
                    ),
                    allow_legacy_aggregate=linux_store is None,
                )
                try:
                    result = run_worker_process(
                        container_manager,
                        container_name,
                        worker,
                        command.argv,
                        phase="decide",
                        timeout_seconds=(
                            config.tasks.decide.timeout if config.tasks.decide else 300
                        ),
                        lease=lease,
                        cancellation=cancellation,
                        pre_start_admission=admit_process_start,
                        driver=driver,
                        trace_recorder=trace_recorder,
                        cleanup_attempt=cleanup_attempt,
                    )
                except WorkerProcessAdmissionError:
                    # Admission was rejected before spawn.  Remove only this
                    # phantom attempt; preserve every earlier observation.
                    rollback_rejected_cleanup_attempt(
                        runtime_observation,
                        cleanup_attempt,
                        cleanup_checkpoint,
                    )
                    # No provider phase began, so do not create or spool a
                    # diagnostic artifact for retryable admission recovery.
                    return pre_start_outcome or "heartbeat_pending"
                record_cleanup_observation(
                    runtime_observation,
                    result,
                    attempt=cleanup_attempt,
                    attempt_recorded=True,
                )
                completed_observation = deepcopy(
                    runtime_observation["cleanup_observation"],
                )
                confirmed_cleanup = cleanup_payload(completed_observation)
                cleanup_updates: dict[str, object] = {
                    "cleanup_observation": completed_observation,
                    "cleanup_payload": confirmed_cleanup,
                }
                if confirmed_cleanup is not None and not record.get(
                    "cleanup_event_key"
                ):
                    cleanup_updates["cleanup_event_key"] = str(uuid.uuid4())
                record.update(cleanup_updates)
                recovery_store.save(record)

        if project_review_blocks_work(cancellation, lease):
            return mark_decision_review_required(recovery_store, record)
        cancelled = cancel_reason(result, cancellation)
        if cancelled is not None:
            return _release_pending(
                client, recovery_store, record, identity, "cancelled",
            )
        if lease.failure is not None:
            return _release_pending(
                client, recovery_store, record, identity, "heartbeat_failed",
            )
        if did_timeout(result) or result.returncode != 0:
            return _release_pending(
                client, recovery_store, record, identity, "provider_failed",
            )

        parse_failed = False
        try:
            payload = parse_json_output(
                driver.extract_response_text(result.stdout_for_response(), result.stderr)
            )
            parsed = validate_decide_payload(
                payload, open_steps_empty=not frozen.has_useful_work, max_steps=max_steps,
            )
            kind, data = parsed
            if kind == "rejected":
                return _release_pending(
                    client, recovery_store, record, identity, "rejected",
                )
            validate_frozen_candidate_authority(
                frozen.detail, parsed.conflict_candidates,
            )
            candidate_model = (
                derive_candidate_model_source(worker, driver)
                if parsed.conflict_candidates
                else None
            )
            delta = normalize_plan_delta(
                kind,
                data,
                identity,
                conflict_candidates=parsed.conflict_candidates,
                candidate_model=candidate_model,
            )
        except Exception as exc:
            parse_failed = True
            LOG.warning(
                "决策解析失败 项目=%s 错误类型=%s",
                project_id,
                type(exc).__name__,
            )
        if parse_failed:
            # Leave the parse exception handler before release.  A later durable
            # checkpoint failure must not chain candidate/provider payload data.
            return _release_pending(
                client, recovery_store, record, identity, "parse_failed",
            )

        if project_review_blocks_work(cancellation, lease):
            return mark_decision_review_required(recovery_store, record)
        # This exact body/key pair is now the only permitted write recovery.
        record.update(
            status="commit_pending",
            plan_delta=delta.model_dump(mode="json", by_alias=True),
            reason="",
            retry_after=0,
            model_duration_ms=int((time.perf_counter() - task_started) * 1000),
        )
        # The first durable commit checkpoint retains the admission-attempt count.
        # Cleanup is safe only after that complete checkpoint is confirmed.
        recovery_store.save(record)
        prior_authority_attempts = record.pop("authority_attempts", None)
        if prior_authority_attempts is not None:
            try:
                recovery_store.save(record)
            except Exception:
                record["authority_attempts"] = prior_authority_attempts
                LOG.exception(
                    "清理 Decision admission attempts 失败 项目=%s",
                    record["project_id"],
                )
        return _apply_pending(client, recovery_store, record, identity)
    except Exception as exc:
        LOG.exception(
            "决策任务阶段失败 项目=%s 状态=%s", project_id, record.get("status")
        )
        if record.get("status") == "commit_pending" or "plan_delta" in record:
            record.update(
                status="needs_attention",
                reason=f"post_commit_exception:{type(exc).__name__}",
                retry_after=0,
            )
            recovery_store.save(record)
            return "needs_attention"
        if record.get("status") == "release_pending":
            record.update(
                reason=f"release_exception:{type(exc).__name__}",
                retry_after=time.time() + 2,
            )
            recovery_store.save(record)
            return "release_pending"
        record["reason"] = f"runtime_exception:{type(exc).__name__}"
        return _release_pending(
            client, recovery_store, record, identity, "runtime_exception",
        )
    finally:
        if lease_started and lease is not None:
            lease.stop()
