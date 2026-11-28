from __future__ import annotations

import hashlib
import logging
import time

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.contracts import parse_json_output, validate_decide_payload
from cairn.dispatcher.prompting import (
    format_fact_ids,
    format_open_steps,
    format_project_detail_yaml,
    load_prompt,
    render_prompt,
)
from cairn.dispatcher.protocol.client import CairnClient, DecisionIdentity
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.heartbeat import HeartbeatLease
from cairn.dispatcher.tasks.common import (
    cancel_reason,
    did_timeout,
    run_worker_process,
    task_healthcheck_enabled,
    write_graph_snapshot_reference,
)
from cairn.dispatcher.workers.registry import get_driver
from cairn.server.models import PlanDeltaRequest, ProjectDetail

LOG = logging.getLogger(__name__)


def normalize_plan_delta(
    kind: str,
    data: dict | None,
    identity: DecisionIdentity,
) -> PlanDeltaRequest:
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
            {"client_key": f"step-{index:03d}", **step}
            for index, step in enumerate(mutations.get("steps", []))
        ]
        value["step_updates"] = mutations.get("step_updates", [])
        value["sub_goals"] = [
            ({"client_key": f"goal-{index:03d}", **change}
             if change.get("action") == "create" else change)
            for index, change in enumerate(mutations.get("sub_goals", []))
        ]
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


_TERMINAL_DECISION_STATES = {
    "succeeded", "failed", "rejected", "cancelled", "expired", "uncertain",
}
_FAILURE_RELEASE_OUTCOMES = {
    "invalid_plan", "heartbeat_failed", "provider_failed", "parse_failed",
    "runtime_exception", "snapshot_rejected", "executor_submit_failed",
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


def _authority_pending(
    client: CairnClient,
    store: DecisionRecoveryStore,
    record: dict,
    identity: DecisionIdentity,
) -> str:
    """Recheck exact state only; never replay a command or worker process."""
    state_result = client.get_decision_state(record["project_id"], identity)
    attempts = record.get("authority_attempts", 0) + 1
    state = state_result.data if state_result.ok else None
    terminal = bool(
        state is not None
        and state.status in _TERMINAL_DECISION_STATES
        and not state.current
    )
    if terminal:
        record.update(
            status="done",
            authority_attempts=attempts,
            reason=f"authority_terminal:{state.status}",
            retry_after=0,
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
            and state.status in _TERMINAL_DECISION_STATES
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
    if response.ok:
        completed = {**record, "status": "done", "reason": "plan_committed", "retry_after": 0}
        completed.pop("plan_delta", None)
        store.save(completed)
        record.clear()
        record.update(completed)
        return "success"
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


def run_decision_receipt_recovery(
    client: CairnClient,
    store: DecisionRecoveryStore,
    record: dict,
) -> str:
    """Replay only a journaled apply/release; never starts worker runtime."""
    identity = store.identity(record)
    if record["status"] == "commit_pending":
        return _apply_pending(client, store, record, identity)
    if record["status"] == "release_pending":
        return _release_pending(
            client, store, record, identity, record["release_outcome"],
        )
    if record["status"] == "authority_pending":
        return _authority_pending(client, store, record, identity)
    return "needs_attention"


def run_decide_task(
    config: DispatchConfig,
    client: CairnClient,
    container_manager: ContainerManager,
    snapshot: ProjectDetail,
    snapshot_bytes: bytes,
    worker: WorkerConfig,
    identity: DecisionIdentity,
    release_key: str,
    commit_key: str,
    cancellation: TaskCancellation,
    recovery_store: DecisionRecoveryStore,
) -> str:
    project_id = snapshot.project.id
    record = recovery_store.load(project_id)
    if record is None or not _same_identity(record, identity):
        return "needs_attention"
    if record.get("release_key") != release_key or record.get("commit_key") != commit_key:
        record.update(status="needs_attention", reason="recovery_key_changed")
        recovery_store.save(record)
        return "needs_attention"
    if record["status"] == "release_pending":
        return _release_pending(
            client, recovery_store, record, identity, record["release_outcome"],
        )

    lease = HeartbeatLease.for_decision(
        client, project_id, worker.name, identity, config.runtime.interval,
    )
    lease_started = False
    try:
        lease.start()
        lease_started = True
        if record["status"] == "commit_pending":
            return _apply_pending(client, recovery_store, record, identity)
        if record["status"] != "running":
            record.update(status="needs_attention", reason="invalid_task_recovery_state")
            recovery_store.save(record)
            return "needs_attention"
        if hashlib.sha256(snapshot_bytes).hexdigest() != identity.snapshot_sha256:
            record.update(status="needs_attention", reason="snapshot_digest_changed")
            recovery_store.save(record)
            return "needs_attention"

        driver = get_driver(worker.type, config.runtime.execution)
        task_started = time.perf_counter()
        container_name = container_manager.ensure_running(project_id)
        if task_healthcheck_enabled(config):
            health = driver.check_health(worker, timeout=config.runtime.healthcheck_timeout)
            if cancellation.is_cancelled:
                return _release_pending(client, recovery_store, record, identity, "cancelled")
            if lease.failure is not None:
                return _release_pending(client, recovery_store, record, identity, "heartbeat_failed")
            if not health.ok:
                return _release_pending(client, recovery_store, record, identity, "unhealthy")

        open_steps = [
            {
                "id": step.id,
                "from": step.from_,
                "description": step.description,
                "goal_id": step.goal_id,
                "priority": step.priority,
                "worker": step.worker,
            }
            for step in snapshot.steps
            if step.to is None and not step.abandoned
        ]
        max_steps = config.tasks.decide.max_steps if config.tasks.decide else 3
        graph_yaml = format_project_detail_yaml(snapshot).strip()
        prompt = render_prompt(
            load_prompt(config.runtime.prompt_group, "decide.md"),
            {
                "graph_yaml": write_graph_snapshot_reference(
                    container_manager, container_name, graph_yaml, phase="decide",
                ),
                "fact_ids": format_fact_ids([fact.id for fact in snapshot.facts]),
                "open_steps": format_open_steps(open_steps),
                "max_steps": str(max_steps),
            },
        )
        session = driver.prepare_session()
        command = driver.build_decide(worker, prompt, session)
        result = run_worker_process(
            container_manager,
            container_name,
            worker,
            command.argv,
            phase="decide",
            timeout_seconds=config.tasks.decide.timeout if config.tasks.decide else 300,
            lease=lease,
            cancellation=cancellation,
        )
        cancelled = cancel_reason(result, cancellation)
        if cancelled is not None:
            return _release_pending(client, recovery_store, record, identity, "cancelled")
        if lease.failure is not None:
            return _release_pending(client, recovery_store, record, identity, "heartbeat_failed")
        if did_timeout(result) or result.returncode != 0:
            return _release_pending(client, recovery_store, record, identity, "provider_failed")

        try:
            payload = parse_json_output(
                driver.extract_response_text(result.stdout, result.stderr)
            )
            kind, data = validate_decide_payload(
                payload, open_steps_empty=not open_steps, max_steps=max_steps,
            )
            if kind == "rejected":
                return _release_pending(client, recovery_store, record, identity, "rejected")
            delta = normalize_plan_delta(kind, data, identity)
        except Exception as exc:
            LOG.warning("决策解析失败 项目=%s 错误=%s", project_id, exc)
            return _release_pending(client, recovery_store, record, identity, "parse_failed")

        # This exact body/key pair is now the only permitted write recovery.
        record.update(
            status="commit_pending",
            plan_delta=delta.model_dump(mode="json", by_alias=True),
            reason="",
            retry_after=0,
            model_duration_ms=int((time.perf_counter() - task_started) * 1000),
        )
        recovery_store.save(record)
        return _apply_pending(client, recovery_store, record, identity)
    except Exception as exc:
        LOG.exception("决策任务阶段失败 项目=%s 状态=%s", project_id, record.get("status"))
        if record.get("status") == "commit_pending" or "plan_delta" in record:
            record.update(
                status="needs_attention",
                reason=f"post_commit_exception:{type(exc).__name__}",
                retry_after=0,
            )
            recovery_store.save(record)
            return "needs_attention"
        if record.get("status") == "release_pending":
            record.update(reason=f"release_exception:{type(exc).__name__}", retry_after=time.time() + 2)
            recovery_store.save(record)
            return "release_pending"
        record["reason"] = f"runtime_exception:{type(exc).__name__}"
        return _release_pending(
            client, recovery_store, record, identity, "runtime_exception",
        )
    finally:
        if lease_started:
            lease.stop()
