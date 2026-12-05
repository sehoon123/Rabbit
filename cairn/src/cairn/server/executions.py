from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import sqlite3
from typing import Any, Generic, TypeVar
import uuid

from fastapi import HTTPException
from pydantic import ValidationError
import rfc8785

from cairn.server.commands import (
    IdempotencyConflict,
    StoredReceipt,
    canonical_request_hash,
    load_receipt,
    record_receipt,
    strict_json_loads,
)
from cairn.server.automation import expire_decision_executions
from cairn.server.cleanup_recovery import exact_cleanup_attestation
from cairn.server.db import get_conn
from cairn.server.diagnostic_media import EXECUTION_TRACE_MEDIA_TYPE
from cairn.server.finding_projection import sync_finding
from cairn.server.models import (
    ConcludeTestIdentity,
    CreateFindingRequest,
    Fact,
    FACT_TEST_FIELDS,
    FinishStepRequest,
    PublishFactRequest,
    ReconcileStepRequest,
    ReconcileStepResponse,
    Step,
    TestResult,
    fact_kind_for_test_result,
)
from cairn.server.project_review_admission import ProjectReviewAdmission, review_write_transaction
from cairn.server.services import (
    check_project_mutable,
    fact_to_model,
    get_step_or_404,
    get_step_timeout,
    next_fact_id,
    next_finding_id,
    record_planning_change,
    step_to_model,
    validate_facts_exist,
)
from cairn.server.step_admission import EXECUTE_CANDIDATE_SQL, EXECUTE_STEP_GOAL_BLOCKER_SQL

_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_MAX_GENERATION = 2**53 - 1


@dataclass(frozen=True, slots=True)
class ExecuteIdentity:
    execution_id: str
    project_epoch: int
    generation: int
    lease_expires_at: str


_ResultModel = TypeVar("_ResultModel", Fact, Step)


@dataclass(frozen=True, slots=True)
class ExecuteCommandResult(Generic[_ResultModel]):
    value: _ResultModel
    metadata: dict[str, int | str]
    replayed: bool


@dataclass(frozen=True, slots=True)
class ReconcileCommandResult:
    value: ReconcileStepResponse
    metadata: dict[str, int | str]
    replayed: bool


def _now_and_expiry(timeout_seconds: int) -> tuple[str, str]:
    now = datetime.now(timezone.utc)
    return (
        now.strftime(_TIMESTAMP_FORMAT),
        (now + timedelta(seconds=timeout_seconds)).strftime(_TIMESTAMP_FORMAT),
    )


def _consecutive_execution_failure_reason(
    conn: sqlite3.Connection, *, project_id: str, step_id: str, execution_id: str,
) -> str | None:
    attempts = conn.execute(
        "SELECT execution_id, status, cleanup_confirmed FROM executions "
        "WHERE project_id = ? AND step_id = ? AND kind = 'execute' "
        "ORDER BY generation DESC, rowid DESC LIMIT 3",
        (project_id, step_id),
    ).fetchall()
    if len(attempts) != 3 or attempts[0]["execution_id"] != execution_id:
        return None

    reasons: list[str] = []
    for attempt in attempts:
        if attempt["status"] not in {"cancelled", "expired"} or attempt["cleanup_confirmed"] != 1:
            return None
        events = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'runtime_terminal' ORDER BY event_seq",
            (project_id, attempt["execution_id"]),
        ).fetchall()
        if len(events) != 1:
            return None
        try:
            envelope = json.loads(events[0]["payload_json"])
            payload = envelope["payload"]
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            return None
        if type(payload) is not dict or payload.get("outcome") != "failed":
            return None
        reason = payload.get("reason")
        if type(reason) is not str or not reason.strip() or reason != reason.strip():
            return None
        reasons.append(reason)
    return reasons[0] if len(set(reasons)) == 1 else None


def _fail_step_after_repeated_execution_error(
    conn: sqlite3.Connection, *, project_id: str, step_id: str, execution_id: str,
    step_generation: int,
) -> bool:
    reason = _consecutive_execution_failure_reason(
        conn, project_id=project_id, step_id=step_id, execution_id=execution_id,
    )
    if reason is None:
        return False
    concluded_at = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    updated = conn.execute(
        "UPDATE steps SET reconciliation_required = 0, concluded_at = ?, outcome = 'failed', "
        "failure_reason = ?, failure_count = 3 WHERE project_id = ? AND id = ? AND generation = ? "
        "AND reconciliation_required = 1 AND to_fact_id IS NULL AND concluded_at IS NULL "
        "AND abandoned = 0 AND worker IS NULL AND active_execution_id IS NULL",
        (concluded_at, reason, project_id, step_id, step_generation),
    )
    if updated.rowcount != 1:
        return False
    record_planning_change(
        conn,
        project_id,
        "step.failed",
        "system:consecutive-failure-circuit-breaker",
        {
            "step_id": step_id,
            "execution_id": execution_id,
            "consecutive_failure_count": 3,
            "failure_reason": reason,
        },
        increment_knowledge=True,
        created_at=concluded_at,
    )
    return True


def enable_step_retry_after_cleanup(
    conn: sqlite3.Connection, *, project_id: str, execution_id: str,
) -> bool:
    """Advance the exact failed Execute fence once cleanup makes retry safe."""
    execution = conn.execute(
        "SELECT execution_id, project_id, kind, step_id, generation, status, cleanup_confirmed "
        "FROM executions WHERE execution_id = ? AND project_id = ?",
        (execution_id, project_id),
    ).fetchone()
    if (
        execution is None
        or execution["kind"] != "execute"
        or execution["status"] not in {"cancelled", "expired"}
        or execution["cleanup_confirmed"] != 1
        or type(execution["step_id"]) is not str
        or type(execution["generation"]) is not int
        or not 0 <= execution["generation"] < _MAX_GENERATION
    ):
        return False

    step_id = execution["step_id"]
    step = conn.execute(
        "SELECT generation, reconciliation_required, to_fact_id, concluded_at, "
        "abandoned, worker, active_execution_id FROM steps "
        "WHERE project_id = ? AND id = ?",
        (project_id, step_id),
    ).fetchone()
    if (
        step is None
        or type(step["generation"]) is not int
        or step["generation"] != execution["generation"] + 1
        or step["generation"] >= _MAX_GENERATION
        or step["reconciliation_required"] != 1
        or step["to_fact_id"] is not None
        or step["concluded_at"] is not None
        or step["abandoned"] != 0
        or step["worker"] is not None
        or step["active_execution_id"] is not None
        or conn.execute(
            "SELECT 1 FROM executions WHERE project_id = ? AND step_id = ? "
            "AND kind = 'execute' AND generation > ? LIMIT 1",
            (project_id, step_id, execution["generation"]),
        ).fetchone() is not None
    ):
        return False

    if _fail_step_after_repeated_execution_error(
        conn,
        project_id=project_id,
        step_id=step_id,
        execution_id=execution_id,
        step_generation=step["generation"],
    ):
        return False

    updated = conn.execute(
        "UPDATE steps SET reconciliation_required = 0, generation = generation + 1 "
        "WHERE project_id = ? AND id = ? AND generation = ? "
        "AND reconciliation_required = 1 AND to_fact_id IS NULL "
        "AND concluded_at IS NULL AND abandoned = 0 "
        "AND worker IS NULL AND active_execution_id IS NULL",
        (project_id, step_id, execution["generation"] + 1),
    )
    return updated.rowcount == 1


def check_execute_claim_target(
    conn: sqlite3.Connection, project_id: str, step_id: str, *,
    expected_project_epoch: int | None = None,
) -> tuple[sqlite3.Row, sqlite3.Row]:
    project = check_project_mutable(conn, project_id)
    if expected_project_epoch is not None and (
        type(project["project_epoch"]) is not int or project["project_epoch"] != expected_project_epoch
    ):
        raise HTTPException(409, {
            "code": "PROJECT_EPOCH_CONFLICT",
            "message": "Project status changed; refresh and retry",
        })
    if project["status"] != "active":
        raise HTTPException(403, f"Project is {project['status']}")
    step = get_step_or_404(conn, project_id, step_id)
    if step["to_fact_id"] is not None or step["concluded_at"] is not None:
        raise HTTPException(409, "Step already concluded")
    if step["abandoned"]:
        raise HTTPException(409, "Step is abandoned")
    if step["reconciliation_required"]:
        raise HTTPException(409, "Step requires reconciliation before a new execution")
    return project, step


def claim_execute(
    conn: sqlite3.Connection,
    *,
    review: ProjectReviewAdmission,
    project_id: str,
    step_id: str,
    worker: str,
    owner_actor: str,
    expected_project_epoch: int | None = None,
) -> tuple[sqlite3.Row, ExecuteIdentity, dict[str, int], str]:
    project, step = check_execute_claim_target(
        conn, project_id, step_id, expected_project_epoch=expected_project_epoch,
    )
    expire_decision_executions(conn, project_id)
    review.prepare_fresh_work(claim_kind="execute", goal_id=step["goal_id"])
    active_decision = conn.execute(
        "SELECT 1 FROM executions WHERE project_id = ? AND kind = 'decide' "
        "AND status IN ('claimed', 'running') LIMIT 1",
        (project_id,),
    ).fetchone()
    if active_decision is not None:
        raise HTTPException(
            409,
            {
                "code": "ACTIVE_DECISION",
                "message": "A fresh Execute claim cannot overlap an active automated Decision",
            },
        )
    if step["active_execution_id"] is not None or step["worker"] is not None:
        raise HTTPException(409, "Step already has an active execution")

    # The route also uses check_execute_claim_target for receipt replay. Only
    # this fresh path can deny a claim based on the current Goal binding.
    if step["goal_id"] is not None:
        blocker = conn.execute(
            f"SELECT {EXECUTE_STEP_GOAL_BLOCKER_SQL} FROM steps s WHERE s.project_id = ? AND s.id = ?",
            (project_id, step_id),
        ).fetchone()[0]
        if blocker == "retired_by_goal":
            raise HTTPException(409, {
                "code": "STEP_GOAL_COMPLETED",
                "message": "A Step owned by a completed Goal cannot receive a fresh Execute claim",
                "retryable": False,
            })
        if blocker is not None:
            raise HTTPException(409, {
                "code": "INVALID_STEP_GOAL_REFERENCE",
                "message": "The Step's Goal binding does not resolve to a valid Goal in this project",
                "retryable": False,
            })

    execution_id = str(uuid.uuid4())
    generation = int(step["generation"]) + 1
    now, lease_expires_at = _now_and_expiry(get_step_timeout(conn))
    updated = conn.execute(
        "UPDATE steps AS s SET generation = ?, active_execution_id = ?, worker = ?, "
        "last_heartbeat_at = ? WHERE s.id = ? AND s.project_id = ? AND s.generation = ? "
        f"AND {EXECUTE_CANDIDATE_SQL}",
        (
            generation,
            execution_id,
            worker,
            now,
            step_id,
            project_id,
            step["generation"],
        ),
    )
    if updated.rowcount != 1:
        raise HTTPException(409, "Step claim changed concurrently")
    issued = conn.execute(
        "INSERT INTO executions "
        "(execution_id, project_id, kind, step_id, worker, owner_actor, project_epoch, "
        "generation, status, lease_expires_at, started_at, cleanup_confirmed) "
        "VALUES (?, ?, 'execute', ?, ?, ?, ?, ?, 'claimed', ?, NULL, 0)",
        (
            execution_id,
            project_id,
            step_id,
            worker,
            owner_actor,
            project["project_epoch"],
            generation,
            lease_expires_at,
        ),
    )
    if issued.rowcount != 1:
        raise HTTPException(409, "Execute claim was not written")
    conn.execute(
        "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
        (project_id,),
    )
    revisions = conn.execute(
        "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, 'execution.claimed', ?, ?, ?, ?)",
        (
            project_id,
            revisions["event_seq"],
            execution_id,
            owner_actor,
            now,
            json.dumps(
                {"step_id": step_id, "worker": worker},
                ensure_ascii=False,
                separators=(",", ":"),
            ),
        ),
    )
    current = conn.execute(
        "SELECT * FROM steps WHERE id = ? AND project_id = ?",
        (step_id, project_id),
    ).fetchone()
    metadata = {
        "knowledge_revision": int(revisions["knowledge_revision"]),
        "planning_revision": int(revisions["planning_revision"]),
        "event_seq": int(revisions["event_seq"]),
    }
    return (
        current,
        ExecuteIdentity(
            execution_id=execution_id,
            project_epoch=int(project["project_epoch"]),
            generation=generation,
            lease_expires_at=lease_expires_at,
        ),
        metadata,
        now,
    )


def require_active_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
    now: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT e.*, p.knowledge_revision, p.planning_revision, p.event_seq "
        "FROM executions e "
        "JOIN projects p ON p.id = e.project_id "
        "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
        "WHERE e.execution_id = ? AND e.project_id = ? AND e.step_id = ? "
        "AND e.kind = 'execute' AND e.owner_actor = ? "
        "AND e.project_epoch = ? AND p.project_epoch = ? "
        "AND e.generation = ? AND s.generation = ? "
        "AND s.active_execution_id = e.execution_id AND s.worker = e.worker "
        "AND e.status IN ('claimed', 'running') AND e.revoked_at IS NULL "
        "AND e.lease_expires_at > ? "
        "AND p.protocol_mode = 'strict_v1' AND p.status = 'active' "
        "AND s.to_fact_id IS NULL AND s.concluded_at IS NULL AND s.abandoned = 0 "
        "AND s.reconciliation_required = 0",
        (
            execution_id,
            project_id,
            step_id,
            owner_actor,
            project_epoch,
            project_epoch,
            generation,
            generation,
            now,
        ),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Execute identity is not current")
    return row


def heartbeat_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
) -> tuple[sqlite3.Row, dict[str, int | str], str]:
    now, lease_expires_at = _now_and_expiry(get_step_timeout(conn))
    current = require_active_execute(
        conn,
        project_id=project_id,
        step_id=step_id,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
        owner_actor=owner_actor,
        now=now,
    )
    execution = conn.execute(
        "UPDATE executions SET status = 'running', started_at = COALESCE(started_at, ?), "
        "lease_expires_at = ? WHERE execution_id = ? AND project_id = ? AND step_id = ? "
        "AND kind = 'execute' AND owner_actor = ? AND project_epoch = ? AND generation = ? "
        "AND status IN ('claimed', 'running') AND revoked_at IS NULL AND lease_expires_at > ?",
        (
            now,
            lease_expires_at,
            execution_id,
            project_id,
            step_id,
            owner_actor,
            project_epoch,
            generation,
            now,
        ),
    )
    step = conn.execute(
        "UPDATE steps SET last_heartbeat_at = ? WHERE id = ? AND project_id = ? "
        "AND generation = ? AND active_execution_id = ? AND to_fact_id IS NULL "
        "AND concluded_at IS NULL AND abandoned = 0",
        (now, step_id, project_id, generation, execution_id),
    )
    if execution.rowcount != 1 or step.rowcount != 1:
        raise HTTPException(409, "Execute identity is not current")
    updated = conn.execute(
        "SELECT * FROM steps WHERE id = ? AND project_id = ?",
        (step_id, project_id),
    ).fetchone()
    metadata: dict[str, int | str] = {
        "execution_id": execution_id,
        "project_epoch": project_epoch,
        "generation": generation,
        "previous_lease_expires_at": current["lease_expires_at"],
        "lease_expires_at": lease_expires_at,
        "knowledge_revision": current["knowledge_revision"],
        "planning_revision": current["planning_revision"],
        "event_seq": current["event_seq"],
    }
    return updated, metadata, now


def _require_terminal_chronology(
    terminal_at: str,
    expected_last_heartbeat_at: str,
) -> None:
    try:
        terminal_time = datetime.strptime(terminal_at, _TIMESTAMP_FORMAT).replace(
            tzinfo=timezone.utc,
        )
        heartbeat_time = datetime.strptime(
            expected_last_heartbeat_at, _TIMESTAMP_FORMAT,
        ).replace(tzinfo=timezone.utc)
    except (TypeError, ValueError) as exc:
        raise HTTPException(409, "Execute identity is not current") from exc
    if terminal_time < heartbeat_time:
        raise HTTPException(409, "Execute identity is not current")


def release_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
    expected_last_heartbeat_at: str,
    reason: str = "dispatcher_release",
) -> tuple[sqlite3.Row, dict[str, int | str], str]:
    now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    current = require_active_execute(
        conn,
        project_id=project_id,
        step_id=step_id,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
        owner_actor=owner_actor,
        now=now,
    )
    _require_terminal_chronology(now, expected_last_heartbeat_at)
    execution = conn.execute(
        "UPDATE executions SET status = 'cancelled', finished_at = ?, revoked_at = ?, "
        "reason = ? WHERE execution_id = ? AND project_id = ? AND step_id = ? "
        "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
        "AND status IN ('claimed', 'running') AND revoked_at IS NULL",
        (
            now,
            now,
            reason,
            execution_id,
            project_id,
            step_id,
            owner_actor,
            project_epoch,
            generation,
        ),
    )
    step = conn.execute(
        "UPDATE steps SET generation = generation + 1, active_execution_id = NULL, "
        "worker = NULL, last_heartbeat_at = NULL, reconciliation_required = 1 "
        "WHERE id = ? AND project_id = ? AND generation = ? AND active_execution_id = ?",
        (step_id, project_id, generation, execution_id),
    )
    if execution.rowcount != 1 or step.rowcount != 1:
        raise HTTPException(409, "Execute identity is not current")
    conn.execute(
        "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
        (project_id,),
    )
    revisions = conn.execute(
        "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, 'execution.cancelled', ?, ?, ?, ?)",
        (
            project_id,
            revisions["event_seq"],
            execution_id,
            owner_actor,
            now,
            json.dumps({"step_id": step_id, "reason": reason}, separators=(",", ":")),
        ),
    )
    updated = conn.execute(
        "SELECT * FROM steps WHERE id = ? AND project_id = ?",
        (step_id, project_id),
    ).fetchone()
    metadata: dict[str, int | str] = {
        "execution_id": execution_id,
        "project_epoch": project_epoch,
        "generation": generation,
        "lease_expires_at": current["lease_expires_at"],
        "knowledge_revision": int(revisions["knowledge_revision"]),
        "planning_revision": int(revisions["planning_revision"]),
        "event_seq": int(revisions["event_seq"]),
    }
    return updated, metadata, now


def conclude_execute(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
    worker: str,
    description: str,
    finding: CreateFindingRequest | None,
    expected_last_heartbeat_at: str,
    test_result: TestResult | None = None,
    test: ConcludeTestIdentity | None = None,
) -> tuple[sqlite3.Row, sqlite3.Row, sqlite3.Row | None, dict[str, int | str], str]:
    now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    current = require_active_execute(
        conn,
        project_id=project_id,
        step_id=step_id,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
        owner_actor=owner_actor,
        now=now,
    )
    if current["worker"] != worker:
        raise HTTPException(409, "Execute identity is not current")
    _require_terminal_chronology(now, expected_last_heartbeat_at)

    condition_fact_ids_json = None
    if test is not None:
        validate_facts_exist(conn, project_id, test.condition_fact_ids)
        condition_fact_ids_json = json.dumps(test.condition_fact_ids, ensure_ascii=False, separators=(",", ":"))
    fact_id = next_fact_id(conn, project_id)
    conn.execute(
        "INSERT INTO facts "
        "(id, project_id, description, producer_step_id, producer_execution_id, kind, created_at, "
        "test_result, test_key, test_question, test_method, test_condition_fact_ids) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            fact_id, project_id, description, step_id, execution_id, fact_kind_for_test_result(test_result), now,
            test_result, test.key if test else None, test.question if test else None,
            test.method if test else None, condition_fact_ids_json,
        ),
    )
    conn.execute(
        "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) "
        "SELECT project_id, ?, fact_id FROM step_sources "
        "WHERE project_id = ? AND step_id = ? ORDER BY fact_id",
        (fact_id, project_id, step_id),
    )
    step_update = conn.execute(
        "UPDATE steps SET to_fact_id = ?, active_execution_id = NULL, worker = ?, "
        "last_heartbeat_at = ?, concluded_at = ? "
        "WHERE id = ? AND project_id = ? AND generation = ? "
        "AND active_execution_id = ? AND worker = ? AND last_heartbeat_at = ? "
        "AND to_fact_id IS NULL AND concluded_at IS NULL "
        "AND abandoned = 0 AND reconciliation_required = 0",
        (
            fact_id, worker, now, now, step_id, project_id, generation,
            execution_id, worker, expected_last_heartbeat_at,
        ),
    )
    execution_update = conn.execute(
        "UPDATE executions SET status = 'succeeded', finished_at = ?, cleanup_confirmed = 0 "
        "WHERE execution_id = ? AND project_id = ? AND step_id = ? AND kind = 'execute' "
        "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
        "AND status IN ('claimed', 'running') AND revoked_at IS NULL AND lease_expires_at > ?",
        (
            now,
            execution_id,
            project_id,
            step_id,
            owner_actor,
            project_epoch,
            generation,
            now,
        ),
    )
    if step_update.rowcount != 1 or execution_update.rowcount != 1:
        raise HTTPException(409, "Execute identity is not current")

    finding_id: str | None = None
    if finding is not None:
        finding_id = next_finding_id(conn, project_id)
        conn.execute(
            "INSERT INTO findings "
            "(id, project_id, title, description, severity, kind, data_json, fact_id, "
            "created_at, verification_status) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'candidate')",
            (
                finding_id,
                project_id,
                finding.title,
                finding.description,
                finding.severity,
                finding.kind,
                json.dumps(finding.data, ensure_ascii=False),
                fact_id,
                now,
            ),
        )
        sync_finding(conn, project_id, finding_id)

    project_update = conn.execute(
        "UPDATE projects SET knowledge_revision = knowledge_revision + 1, "
        "planning_revision = planning_revision + 1, event_seq = event_seq + 1 "
        "WHERE id = ? AND protocol_mode = 'strict_v1' AND status = 'active' "
        "AND project_epoch = ?",
        (project_id, project_epoch),
    )
    if project_update.rowcount != 1:
        raise HTTPException(409, "Execute identity is not current")
    revisions = conn.execute(
        "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
        (project_id,),
    ).fetchone()
    payload = {"step_id": step_id, "fact_id": fact_id}
    if finding_id is not None:
        payload["finding_id"] = finding_id
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, 'step.finished', ?, ?, ?, ?)",
        (
            project_id,
            revisions["event_seq"],
            execution_id,
            owner_actor,
            now,
            json.dumps(payload, separators=(",", ":")),
        ),
    )
    fact_row = conn.execute(
        "SELECT * FROM facts WHERE project_id = ? AND id = ?", (project_id, fact_id)
    ).fetchone()
    step_row = conn.execute(
        "SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id)
    ).fetchone()
    finding_row = (
        conn.execute(
            "SELECT * FROM findings WHERE project_id = ? AND id = ?",
            (project_id, finding_id),
        ).fetchone()
        if finding_id is not None
        else None
    )
    metadata: dict[str, int | str] = {
        "execution_id": execution_id,
        "project_epoch": project_epoch,
        "generation": generation,
        "lease_expires_at": current["lease_expires_at"],
        "knowledge_revision": int(revisions["knowledge_revision"]),
        "planning_revision": int(revisions["planning_revision"]),
        "event_seq": int(revisions["event_seq"]),
    }
    return fact_row, step_row, finding_row, metadata, now


def _strict_equal(actual: Any, expected: Any) -> bool:
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return set(actual) == set(expected) and all(
            _strict_equal(actual[key], value) for key, value in expected.items()
        )
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(
            _strict_equal(left, right) for left, right in zip(actual, expected, strict=True)
        )
    return actual == expected


def _relation_metadata(ids: list[str]) -> dict[str, int | list[str] | str]:
    ordered = sorted(ids)
    return {
        "total_count": len(ordered),
        "sample_sha256": [
            hashlib.sha256(identifier.encode("utf-8")).hexdigest()
            for identifier in ordered[:8]
        ],
        "sha256": hashlib.sha256(rfc8785.dumps(ordered)).hexdigest(),
    }


def _parse_canonical_timestamp(value: Any) -> datetime:
    if type(value) is not str:
        raise ValueError("timestamp is not a string")
    parsed = datetime.strptime(value, _TIMESTAMP_FORMAT)
    if parsed.strftime(_TIMESTAMP_FORMAT) != value:
        raise ValueError("timestamp is not canonical")
    return parsed


def _command_scope(execution_id: str) -> str:
    return f"execution:{execution_id}"


def _execute_binding(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT e.* FROM executions e "
        "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
        "WHERE e.execution_id = ? AND e.project_id = ? AND e.step_id = ? "
        "AND e.kind = 'execute' AND e.owner_actor = ? "
        "AND e.project_epoch = ? AND e.generation = ?",
        (execution_id, project_id, step_id, owner_actor, project_epoch, generation),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Execute identity is not current")
    return row


def _request_hash(
    *, path: str, body: PublishFactRequest | FinishStepRequest, identity: dict[str, Any]
) -> str:
    try:
        return canonical_request_hash(
            method="POST",
            path=path,
            body=body.model_dump(mode="json"),
            identity=identity,
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc


def _load_command_receipt(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    command: str,
) -> StoredReceipt | None:
    try:
        return load_receipt(
            conn,
            scope_key=_command_scope(execution_id),
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
        )
    except IdempotencyConflict as exc:
        raise HTTPException(
            409, {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}
        ) from exc
    except (json.JSONDecodeError, TypeError) as exc:
        raise HTTPException(409, f"Execute {command} receipt is invalid") from exc


def _base_metadata(
    execution: sqlite3.Row, revisions: sqlite3.Row
) -> dict[str, int | str]:
    return {
        "execution_id": execution["execution_id"],
        "project_epoch": int(execution["project_epoch"]),
        "generation": int(execution["generation"]),
        "lease_expires_at": execution["lease_expires_at"],
        "knowledge_revision": int(revisions["knowledge_revision"]),
        "planning_revision": int(revisions["planning_revision"]),
        "event_seq": int(revisions["event_seq"]),
    }


def _validate_receipt_envelope(
    receipt: StoredReceipt,
    *,
    project_id: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
    execution_id: str,
    command: str,
) -> None:
    if (
        receipt.scope_key != _command_scope(execution_id)
        or receipt.project_id != project_id
        or receipt.actor_id != actor_id
        or receipt.submission_key != submission_key
        or receipt.request_hash != request_hash
        or receipt.method != "POST"
        or receipt.path != path
        or receipt.execution_id != execution_id
        or type(receipt.status_code) is not int
        or receipt.status_code != 200
        or type(receipt.response_meta) is not dict
    ):
        raise HTTPException(409, f"Execute {command} receipt is invalid")


def _validate_publish_replay(
    conn: sqlite3.Connection,
    *,
    receipt: StoredReceipt,
    execution: sqlite3.Row,
    submitted: PublishFactRequest,
    project_id: str,
    step_id: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
) -> ExecuteCommandResult[Fact]:
    invalid = HTTPException(409, "Execute publish receipt is invalid")
    _validate_receipt_envelope(
        receipt,
        project_id=project_id,
        actor_id=actor_id,
        submission_key=submission_key,
        request_hash=request_hash,
        path=path,
        execution_id=execution["execution_id"],
        command="publish",
    )
    try:
        fact = Fact.model_validate(receipt.response_body, strict=True)
        response_body = fact.model_dump(mode="json")
        created_at = _parse_canonical_timestamp(receipt.created_at)
    except (ValidationError, ValueError) as exc:
        raise invalid from exc
    if fact.model_fields_set & FACT_TEST_FIELDS or not _strict_equal(receipt.response_body, response_body):
        raise invalid
    row = conn.execute(
        "SELECT * FROM facts WHERE project_id = ? AND id = ?",
        (project_id, fact.id),
    ).fetchone()
    if row is None:
        raise invalid
    persisted = fact_to_model(conn, row)
    if (
        not _strict_equal(response_body, persisted.model_dump(mode="json"))
        or persisted.producer_step_id != step_id
        or persisted.producer_execution_id != execution["execution_id"]
        or persisted.description != submitted.description
        or persisted.kind != submitted.kind
        or persisted.source_fact_ids != sorted(submitted.source_fact_ids)
        or persisted.artifact_ids != sorted(submitted.artifact_ids)
        or persisted.created_at != receipt.created_at
    ):
        raise invalid
    metadata = receipt.response_meta
    if (
        set(metadata) != {
            "execution_id", "project_epoch", "generation", "lease_expires_at",
            "knowledge_revision", "planning_revision", "event_seq", "fact_id",
        }
        or any(type(metadata.get(key)) is not int for key in (
            "project_epoch", "generation", "knowledge_revision", "planning_revision", "event_seq",
        ))
        or not 1 <= metadata["event_seq"] <= 2**63 - 1
    ):
        raise invalid
    event = conn.execute(
        "SELECT * FROM events WHERE project_id = ? AND event_seq = ?",
        (project_id, metadata["event_seq"]),
    ).fetchone()
    if event is None:
        raise invalid
    try:
        lease_expires_at = _parse_canonical_timestamp(metadata.get("lease_expires_at"))
        payload = json.loads(event["payload_json"])
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise invalid from exc
    expected_metadata = {
        "execution_id": execution["execution_id"],
        "project_epoch": int(execution["project_epoch"]),
        "generation": int(execution["generation"]),
        "lease_expires_at": metadata["lease_expires_at"],
        "knowledge_revision": metadata["knowledge_revision"],
        "planning_revision": metadata["planning_revision"],
        "event_seq": event["event_seq"],
        "fact_id": fact.id,
    }
    expected_payload = {
        "artifact_ids": _relation_metadata(persisted.artifact_ids),
        "event_seq": event["event_seq"],
        "execution_id": execution["execution_id"],
        "fact_id": fact.id,
        "kind": fact.kind,
        "knowledge_revision": metadata["knowledge_revision"],
        "lease_expires_at": metadata["lease_expires_at"],
        "planning_revision": metadata["planning_revision"],
        "request_hash": request_hash,
        "source_fact_ids": _relation_metadata(persisted.source_fact_ids),
        "step_id": step_id,
        "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
    }
    if (
        event["type"] != "fact.published"
        or event["execution_id"] != execution["execution_id"]
        or event["actor_id"] != actor_id
        or event["created_at"] != receipt.created_at
        or lease_expires_at <= created_at
        or not _strict_equal(payload, expected_payload)
        or not _strict_equal(metadata, expected_metadata)
    ):
        raise invalid
    return ExecuteCommandResult(fact, expected_metadata, True)


def publish_fact_command(
    *,
    project_id: str,
    step_id: str,
    body: PublishFactRequest,
    actor_id: str,
    submission_key: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
) -> ExecuteCommandResult[Fact]:
    path = f"/projects/{project_id}/steps/{step_id}/facts"
    identity = {
        "execution_id": execution_id,
        "project_epoch": project_epoch,
        "generation": generation,
    }
    request_hash = _request_hash(path=path, body=body, identity=identity)
    with review_write_transaction(project_id) as (conn, review):
        execution = _execute_binding(
            conn,
            project_id=project_id,
            step_id=step_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        receipt = _load_command_receipt(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            command="publish",
        )
        if receipt is not None:
            return _validate_publish_replay(
                conn,
                receipt=receipt,
                execution=execution,
                submitted=body,
                project_id=project_id,
                step_id=step_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
            )

        now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
        current = require_active_execute(
            conn,
            project_id=project_id,
            step_id=step_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            now=now,
        )
        for fact_id in body.source_fact_ids:
            source = conn.execute(
                "SELECT 1 FROM facts WHERE id = ? AND project_id = ?", (fact_id, project_id)
            ).fetchone()
            if source is None:
                raise HTTPException(404, f"Fact {fact_id} not found")
        for artifact_id in body.artifact_ids:
            artifact = conn.execute(
                "SELECT project_id, execution_id, media_type FROM artifacts WHERE artifact_id = ?",
                (artifact_id,),
            ).fetchone()
            if artifact is None or artifact["project_id"] != project_id:
                raise HTTPException(404, f"Artifact {artifact_id} not found")
            if artifact["execution_id"] not in (None, execution_id):
                raise HTTPException(409, f"Artifact {artifact_id} belongs to another execution")
            if artifact["media_type"] == EXECUTION_TRACE_MEDIA_TYPE:
                raise HTTPException(409, "Diagnostic execution traces cannot authorize Facts")

        review.prepare_fresh_work()
        fact_id = next_fact_id(conn, project_id)
        conn.execute(
            "INSERT INTO facts "
            "(id, project_id, description, producer_step_id, producer_execution_id, kind, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (fact_id, project_id, body.description, step_id, execution_id, body.kind, now),
        )
        for source_id in body.source_fact_ids:
            conn.execute(
                "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES (?, ?, ?)",
                (project_id, fact_id, source_id),
            )
        for artifact_id in body.artifact_ids:
            conn.execute(
                "INSERT INTO fact_artifacts (project_id, fact_id, artifact_id) VALUES (?, ?, ?)",
                (project_id, fact_id, artifact_id),
            )
        updated = conn.execute(
            "UPDATE projects SET knowledge_revision = knowledge_revision + 1, "
            "event_seq = event_seq + 1 WHERE id = ? AND protocol_mode = 'strict_v1' "
            "AND status = 'active' AND project_epoch = ?",
            (project_id, project_epoch),
        )
        if updated.rowcount != 1:
            raise HTTPException(409, "Execute identity is not current")
        revisions = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        payload = {
            "artifact_ids": _relation_metadata(body.artifact_ids),
            "event_seq": int(revisions["event_seq"]),
            "execution_id": execution_id,
            "fact_id": fact_id,
            "kind": body.kind,
            "knowledge_revision": int(revisions["knowledge_revision"]),
            "lease_expires_at": current["lease_expires_at"],
            "planning_revision": int(revisions["planning_revision"]),
            "request_hash": request_hash,
            "source_fact_ids": _relation_metadata(body.source_fact_ids),
            "step_id": step_id,
            "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
        }
        payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        if len(payload_json.encode("utf-8")) > 16 * 1024:
            raise HTTPException(413, "Fact event payload exceeds 16 KiB")
        conn.execute(
            "INSERT INTO events "
            "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, ?, 'fact.published', ?, ?, ?, ?)",
            (project_id, revisions["event_seq"], execution_id, actor_id, now, payload_json),
        )
        row = conn.execute(
            "SELECT * FROM facts WHERE project_id = ? AND id = ?", (project_id, fact_id)
        ).fetchone()
        result = fact_to_model(conn, row)
        metadata = _base_metadata(current, revisions) | {"fact_id": fact_id}
        record_receipt(
            conn,
            scope_key=_command_scope(execution_id),
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=execution_id,
            status_code=200,
            response_body=result.model_dump(mode="json"),
            response_meta=metadata,
            created_at=now,
        )
        return ExecuteCommandResult(result, metadata, False)


def _validate_finish_replay(
    conn: sqlite3.Connection,
    *,
    receipt: StoredReceipt,
    execution: sqlite3.Row,
    submitted: FinishStepRequest,
    project_id: str,
    step_id: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
) -> ExecuteCommandResult[Step]:
    invalid = HTTPException(409, "Execute finish receipt is invalid")
    _validate_receipt_envelope(
        receipt,
        project_id=project_id,
        actor_id=actor_id,
        submission_key=submission_key,
        request_hash=request_hash,
        path=path,
        execution_id=execution["execution_id"],
        command="finish",
    )
    try:
        step = Step.model_validate(receipt.response_body, strict=True)
        response_body = step.model_dump(mode="json", by_alias=True)
    except ValidationError as exc:
        raise invalid from exc
    row = conn.execute(
        "SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id)
    ).fetchone()
    if row is None:
        raise invalid
    persisted = step_to_model(conn, row, project_id)
    if (
        not _strict_equal(receipt.response_body, response_body)
        or not _strict_equal(response_body, persisted.model_dump(mode="json", by_alias=True))
        or step.id != step_id
        or step.to != submitted.outcome_fact_id
        or step.concluded_at != receipt.created_at
        or step.last_heartbeat_at != step.concluded_at
        or step.abandoned
        or step.worker is None
        or execution["status"] != "succeeded"
        or execution["finished_at"] != receipt.created_at
        or row["active_execution_id"] is not None
    ):
        raise invalid
    fact = conn.execute(
        "SELECT producer_step_id, producer_execution_id FROM facts "
        "WHERE project_id = ? AND id = ?",
        (project_id, submitted.outcome_fact_id),
    ).fetchone()
    if fact is None or tuple(fact) != (step_id, execution["execution_id"]):
        raise invalid
    metadata = receipt.response_meta
    if (
        set(metadata) != {
            "execution_id", "project_epoch", "generation", "lease_expires_at",
            "knowledge_revision", "planning_revision", "event_seq", "outcome_fact_id",
        }
        or any(type(metadata.get(key)) is not int for key in (
            "project_epoch", "generation", "knowledge_revision", "planning_revision", "event_seq",
        ))
        or not 1 <= metadata["event_seq"] <= 2**63 - 1
    ):
        raise invalid
    event = conn.execute(
        "SELECT * FROM events WHERE project_id = ? AND event_seq = ?",
        (project_id, metadata["event_seq"]),
    ).fetchone()
    if event is None:
        raise invalid
    try:
        created_at = _parse_canonical_timestamp(receipt.created_at)
        lease_expires_at = _parse_canonical_timestamp(metadata.get("lease_expires_at"))
        payload = json.loads(event["payload_json"])
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise invalid from exc
    expected_metadata = {
        "execution_id": execution["execution_id"],
        "project_epoch": int(execution["project_epoch"]),
        "generation": int(execution["generation"]),
        "lease_expires_at": execution["lease_expires_at"],
        "knowledge_revision": metadata["knowledge_revision"],
        "planning_revision": metadata["planning_revision"],
        "event_seq": event["event_seq"],
        "outcome_fact_id": submitted.outcome_fact_id,
    }
    expected_payload = {
        "event_seq": event["event_seq"],
        "fact_id": submitted.outcome_fact_id,
        "knowledge_revision": metadata["knowledge_revision"],
        "lease_expires_at": execution["lease_expires_at"],
        "planning_revision": metadata["planning_revision"],
        "request_hash": request_hash,
        "step_id": step_id,
        "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
    }
    if (
        event["type"] != "step.finished"
        or event["execution_id"] != execution["execution_id"]
        or event["actor_id"] != actor_id
        or event["created_at"] != receipt.created_at
        or lease_expires_at <= created_at
        or not _strict_equal(payload, expected_payload)
        or not _strict_equal(metadata, expected_metadata)
    ):
        raise invalid
    return ExecuteCommandResult(step, expected_metadata, True)


def finish_step_command(
    *,
    project_id: str,
    step_id: str,
    body: FinishStepRequest,
    actor_id: str,
    submission_key: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
) -> ExecuteCommandResult[Step]:
    path = f"/projects/{project_id}/steps/{step_id}/finish"
    identity = {
        "execution_id": execution_id,
        "project_epoch": project_epoch,
        "generation": generation,
    }
    request_hash = _request_hash(path=path, body=body, identity=identity)
    with review_write_transaction(project_id) as (conn, review):
        execution = _execute_binding(
            conn,
            project_id=project_id,
            step_id=step_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
        )
        receipt = _load_command_receipt(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            command="finish",
        )
        if receipt is not None:
            return _validate_finish_replay(
                conn,
                receipt=receipt,
                execution=execution,
                submitted=body,
                project_id=project_id,
                step_id=step_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
            )

        now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
        current = require_active_execute(
            conn,
            project_id=project_id,
            step_id=step_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            now=now,
        )
        fact = conn.execute(
            "SELECT producer_step_id, producer_execution_id FROM facts "
            "WHERE project_id = ? AND id = ?",
            (project_id, body.outcome_fact_id),
        ).fetchone()
        if fact is None:
            raise HTTPException(404, f"Fact {body.outcome_fact_id} not found")
        if fact["producer_step_id"] != step_id or fact["producer_execution_id"] != execution_id:
            raise HTTPException(409, "Outcome Fact was not produced by this execution")
        review.prepare_fresh_work()
        step_update = conn.execute(
            "UPDATE steps SET to_fact_id = ?, active_execution_id = NULL, "
            "last_heartbeat_at = ?, concluded_at = ? "
            "WHERE id = ? AND project_id = ? AND generation = ? AND active_execution_id = ? "
            "AND to_fact_id IS NULL AND concluded_at IS NULL AND abandoned = 0 "
            "AND reconciliation_required = 0",
            (body.outcome_fact_id, now, now, step_id, project_id, generation, execution_id),
        )
        execution_update = conn.execute(
            "UPDATE executions SET status = 'succeeded', finished_at = ?, cleanup_confirmed = 0 "
            "WHERE execution_id = ? AND project_id = ? AND step_id = ? AND kind = 'execute' "
            "AND owner_actor = ? AND project_epoch = ? AND generation = ? "
            "AND status IN ('claimed', 'running') AND revoked_at IS NULL AND lease_expires_at > ?",
            (now, execution_id, project_id, step_id, actor_id, project_epoch, generation, now),
        )
        if step_update.rowcount != 1 or execution_update.rowcount != 1:
            raise HTTPException(409, "Execute identity is not current")
        updated = conn.execute(
            "UPDATE projects SET planning_revision = planning_revision + 1, "
            "event_seq = event_seq + 1 WHERE id = ? AND protocol_mode = 'strict_v1' "
            "AND status = 'active' AND project_epoch = ?",
            (project_id, project_epoch),
        )
        if updated.rowcount != 1:
            raise HTTPException(409, "Execute identity is not current")
        revisions = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        payload = json.dumps(
            {
                "event_seq": int(revisions["event_seq"]),
                "fact_id": body.outcome_fact_id,
                "knowledge_revision": int(revisions["knowledge_revision"]),
                "lease_expires_at": current["lease_expires_at"],
                "planning_revision": int(revisions["planning_revision"]),
                "request_hash": request_hash,
                "step_id": step_id,
                "submission_key_sha256": hashlib.sha256(
                    submission_key.encode("utf-8")
                ).hexdigest(),
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        conn.execute(
            "INSERT INTO events "
            "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, ?, 'step.finished', ?, ?, ?, ?)",
            (project_id, revisions["event_seq"], execution_id, actor_id, now, payload),
        )
        row = conn.execute(
            "SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id)
        ).fetchone()
        result = step_to_model(conn, row, project_id)
        metadata = _base_metadata(current, revisions) | {"outcome_fact_id": body.outcome_fact_id}
        record_receipt(
            conn,
            scope_key=_command_scope(execution_id),
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=execution_id,
            status_code=200,
            response_body=result.model_dump(mode="json", by_alias=True),
            response_meta=metadata,
            created_at=now,
        )
        return ExecuteCommandResult(result, metadata, False)


_RECONCILIATION_CONFLICT = "Step reconciliation conflict"
RECONCILIATION_RECEIPT_UNVERIFIABLE_DETAIL = {
    "code": "reconciliation_receipt_unverifiable",
}
_IJSON_MAX_INTEGER = 2**53 - 1


def _reconciliation_binding(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    owner_actor_id: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
        "AND step_id = ? AND kind = 'execute' AND owner_actor = ? "
        "AND project_epoch = ? AND generation = ?",
        (execution_id, project_id, step_id, owner_actor_id, project_epoch, generation),
    ).fetchone()
    if row is None:
        raise HTTPException(409, _RECONCILIATION_CONFLICT)
    return row


def _validate_reconciliation_replay(
    conn: sqlite3.Connection,
    *,
    receipt: StoredReceipt,
    project_id: str,
    step_id: str,
    execution_id: str,
    historical_project_epoch: int,
    historical_generation: int,
    expected_project_epoch: int,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
    body: ReconcileStepRequest,
) -> ReconcileCommandResult:
    invalid = HTTPException(409, RECONCILIATION_RECEIPT_UNVERIFIABLE_DETAIL)
    if (
        receipt.scope_key != f"project:{project_id}"
        or receipt.project_id != project_id
        or receipt.actor_id != actor_id
        or receipt.submission_key != submission_key
        or receipt.request_hash != request_hash
        or receipt.method != "POST"
        or receipt.path != path
        or receipt.execution_id != execution_id
        or type(receipt.status_code) is not int
        or receipt.status_code != 200
        or type(receipt.response_body) is not dict
        or type(receipt.response_meta) is not dict
    ):
        raise invalid
    try:
        result = ReconcileStepResponse.model_validate(receipt.response_body, strict=True)
        created_at = _parse_canonical_timestamp(receipt.created_at)
    except (ValidationError, ValueError, RecursionError, TypeError) as exc:
        raise invalid from exc
    response_body = result.model_dump(mode="json")
    metadata = receipt.response_meta
    integer_keys = (
        "historical_project_epoch",
        "historical_generation",
        "project_epoch",
        "generation",
        "knowledge_revision",
        "planning_revision",
        "event_seq",
    )
    if (
        not _strict_equal(receipt.response_body, response_body)
        or set(metadata)
        != {
            "execution_id",
            "historical_project_epoch",
            "historical_generation",
            "project_epoch",
            "generation",
            "knowledge_revision",
            "planning_revision",
            "event_seq",
        }
        or any(type(metadata.get(key)) is not int for key in integer_keys)
        or any(not 0 <= metadata[key] <= _IJSON_MAX_INTEGER for key in integer_keys)
        or metadata.get("execution_id") != execution_id
        or metadata["historical_project_epoch"] != historical_project_epoch
        or metadata["historical_generation"] != historical_generation
        or metadata["project_epoch"] != expected_project_epoch
        or metadata["generation"] != result.generation
        or metadata["event_seq"] != result.event_seq
        or result.project_id != project_id
        or result.step_id != step_id
        or result.execution_id != execution_id
        or result.disposition != body.disposition
        or result.generation != historical_generation + 2
    ):
        raise invalid
    event = conn.execute(
        "SELECT type, execution_id, actor_id, created_at, "
        "typeof(payload_json) AS payload_type, "
        "CAST(payload_json AS BLOB) AS payload_bytes "
        "FROM events WHERE project_id = ? AND event_seq = ?",
        (project_id, result.event_seq),
    ).fetchone()
    if event is None or event["payload_type"] != "text":
        raise invalid
    try:
        payload = strict_json_loads(event["payload_bytes"].decode("utf-8"))
    except (json.JSONDecodeError, ValueError, RecursionError, TypeError) as exc:
        raise invalid from exc
    expected_payload = {
        "disposition": "retry_safe",
        "event_seq": result.event_seq,
        "execution_id": execution_id,
        "generation": result.generation,
        "knowledge_revision": metadata["knowledge_revision"],
        "note_sha256": hashlib.sha256(body.note.encode("utf-8")).hexdigest(),
        "planning_revision": metadata["planning_revision"],
        "project_epoch": metadata["project_epoch"],
        "request_hash": request_hash,
        "step_id": step_id,
        "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
    }
    if (
        event["type"] != "step.reconciled"
        or event["execution_id"] != execution_id
        or event["actor_id"] != actor_id
        or event["created_at"] != receipt.created_at
        or created_at.strftime(_TIMESTAMP_FORMAT) != receipt.created_at
        or not _strict_equal(payload, expected_payload)
    ):
        raise invalid
    return ReconcileCommandResult(result, metadata, True)


def reconcile_step_retry_safe_command(
    *,
    project_id: str,
    step_id: str,
    body: ReconcileStepRequest,
    actor_id: str,
    submission_key: str,
    execution_id: str,
    historical_project_epoch: int | None,
    historical_generation: int,
    expected_project_epoch: int,
    owner_actor_id: str | None = None,
    command_path: str | None = None,
    derive_historical_binding: bool = False,
) -> ReconcileCommandResult:
    path = command_path or f"/projects/{project_id}/steps/{step_id}/reconcile"
    scope_key = f"project:{project_id}"

    with review_write_transaction(project_id) as (conn, review):
        if derive_historical_binding:
            execution = conn.execute(
                "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
                "AND step_id = ? AND kind = 'execute' AND generation = ?",
                (execution_id, project_id, step_id, historical_generation),
            ).fetchone()
            if (
                execution is None
                or type(execution["project_epoch"]) is not int
                or not 0 <= execution["project_epoch"] <= _IJSON_MAX_INTEGER
                or type(execution["owner_actor"]) is not str
            ):
                try:
                    existing_receipt = load_receipt(
                        conn,
                        scope_key=scope_key,
                        actor_id=actor_id,
                        submission_key=submission_key,
                        request_hash="0" * 64,
                        strict_stored_json=True,
                    )
                except (
                    IdempotencyConflict,
                    json.JSONDecodeError,
                    ValueError,
                    RecursionError,
                    TypeError,
                ) as exc:
                    raise HTTPException(
                        409,
                        RECONCILIATION_RECEIPT_UNVERIFIABLE_DETAIL,
                    ) from exc
                if existing_receipt is not None:
                    raise HTTPException(
                        409,
                        RECONCILIATION_RECEIPT_UNVERIFIABLE_DETAIL,
                    )
                raise HTTPException(409, _RECONCILIATION_CONFLICT)
            historical_project_epoch = execution["project_epoch"]
        else:
            if type(historical_project_epoch) is not int:
                raise HTTPException(409, _RECONCILIATION_CONFLICT)
            execution = _reconciliation_binding(
                conn,
                project_id=project_id,
                step_id=step_id,
                execution_id=execution_id,
                project_epoch=historical_project_epoch,
                generation=historical_generation,
                owner_actor_id=owner_actor_id or actor_id,
            )

        identity = {
            "execution_id": execution_id,
            "project_epoch": historical_project_epoch,
            "generation": historical_generation,
        }
        try:
            request_hash = canonical_request_hash(
                method="POST",
                path=path,
                body=body.model_dump(mode="json"),
                identity=identity,
                expected_planning_revision=None,
                expected_project_epoch=expected_project_epoch,
            )
        except rfc8785.CanonicalizationError as exc:
            raise HTTPException(422, "Request cannot be canonicalized") from exc

        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(
                409,
                RECONCILIATION_RECEIPT_UNVERIFIABLE_DETAIL,
            ) from exc
        except (
            json.JSONDecodeError,
            ValueError,
            RecursionError,
            TypeError,
        ) as exc:
            raise HTTPException(
                409,
                RECONCILIATION_RECEIPT_UNVERIFIABLE_DETAIL,
            ) from exc
        if receipt is not None:
            return _validate_reconciliation_replay(
                conn,
                receipt=receipt,
                project_id=project_id,
                step_id=step_id,
                execution_id=execution_id,
                historical_project_epoch=historical_project_epoch,
                historical_generation=historical_generation,
                expected_project_epoch=expected_project_epoch,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
                body=body,
            )

        project = conn.execute(
            "SELECT * FROM projects WHERE id = ? AND protocol_mode = 'strict_v1' "
            "AND status = 'stopped' AND project_epoch = ? "
            "AND knowledge_revision BETWEEN 0 AND ? "
            "AND planning_revision BETWEEN 0 AND ? AND event_seq BETWEEN 0 AND ?",
            (
                project_id,
                expected_project_epoch,
                _IJSON_MAX_INTEGER,
                _IJSON_MAX_INTEGER,
                _IJSON_MAX_INTEGER - 1,
            ),
        ).fetchone()
        step = conn.execute(
            "SELECT * FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        produced_fact = conn.execute(
            "SELECT 1 FROM facts WHERE project_id = ? AND producer_execution_id = ? LIMIT 1",
            (project_id, execution_id),
        ).fetchone()
        cleanup_attested = exact_cleanup_attestation(conn, project_id, execution_id)
        if (
            project is None
            or any(
                type(project[key]) is not int
                for key in ("knowledge_revision", "planning_revision", "event_seq")
            )
            or execution["status"] not in {"cancelled", "expired"}
            or type(execution["cleanup_confirmed"]) is not int
            or not (execution["cleanup_confirmed"] == 1 or cleanup_attested)
            or step is None
            or step["to_fact_id"] is not None
            or step["concluded_at"] is not None
            or step["worker"] is not None
            or step["active_execution_id"] is not None
            or step["abandoned"] != 0
            or step["reconciliation_required"] != 1
            or step["generation"] != historical_generation + 1
            or step["generation"] >= _IJSON_MAX_INTEGER
            or produced_fact is not None
        ):
            raise HTTPException(409, _RECONCILIATION_CONFLICT)

        # retry_safe removes a quarantine and is fresh authority, not cleanup proof.
        review.prepare_fresh_work()
        new_generation = int(step["generation"]) + 1
        step_update = conn.execute(
            "UPDATE steps SET reconciliation_required = 0, generation = generation + 1 "
            "WHERE project_id = ? AND id = ? AND generation = ? "
            "AND reconciliation_required = 1 AND to_fact_id IS NULL "
            "AND concluded_at IS NULL AND worker IS NULL AND active_execution_id IS NULL "
            "AND abandoned = 0",
            (project_id, step_id, step["generation"]),
        )
        project_update = conn.execute(
            "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ? "
            "AND protocol_mode = 'strict_v1' AND status = 'stopped' AND project_epoch = ?",
            (project_id, expected_project_epoch),
        )
        if step_update.rowcount != 1 or project_update.rowcount != 1:
            raise HTTPException(409, _RECONCILIATION_CONFLICT)
        revisions = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
        event_seq = int(revisions["event_seq"])
        payload = {
            "disposition": "retry_safe",
            "event_seq": event_seq,
            "execution_id": execution_id,
            "generation": new_generation,
            "knowledge_revision": int(revisions["knowledge_revision"]),
            "note_sha256": hashlib.sha256(body.note.encode("utf-8")).hexdigest(),
            "planning_revision": int(revisions["planning_revision"]),
            "project_epoch": expected_project_epoch,
            "request_hash": request_hash,
            "step_id": step_id,
            "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
        }
        payload_json = json.dumps(
            payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True
        )
        if len(payload_json.encode("utf-8")) > 16 * 1024:
            raise HTTPException(413, "Reconciliation event payload exceeds 16 KiB")
        conn.execute(
            "INSERT INTO events "
            "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, ?, 'step.reconciled', ?, ?, ?, ?)",
            (project_id, event_seq, execution_id, actor_id, now, payload_json),
        )
        result = ReconcileStepResponse(
            project_id=project_id,
            step_id=step_id,
            execution_id=execution_id,
            disposition="retry_safe",
            generation=new_generation,
            event_seq=event_seq,
        )
        metadata: dict[str, int | str] = {
            "execution_id": execution_id,
            "historical_project_epoch": historical_project_epoch,
            "historical_generation": historical_generation,
            "project_epoch": expected_project_epoch,
            "generation": new_generation,
            "knowledge_revision": int(revisions["knowledge_revision"]),
            "planning_revision": int(revisions["planning_revision"]),
            "event_seq": event_seq,
        }
        record_receipt(
            conn,
            scope_key=f"project:{project_id}",
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=execution_id,
            status_code=200,
            response_body=result.model_dump(mode="json"),
            response_meta=metadata,
            created_at=now,
        )
        return ReconcileCommandResult(result, metadata, False)


def require_current_claim_receipt(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    step_id: str,
    execution_id: str | None,
    owner_actor: str,
) -> ExecuteIdentity:
    if execution_id is None:
        raise HTTPException(409, "Claim receipt has no execution identity")
    now = datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT)
    row = conn.execute(
        "SELECT e.execution_id, e.project_epoch, e.generation, e.lease_expires_at "
        "FROM executions e "
        "JOIN projects p ON p.id = e.project_id "
        "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
        "WHERE e.execution_id = ? AND e.project_id = ? AND e.step_id = ? "
        "AND e.kind = 'execute' AND e.owner_actor = ? "
        "AND e.status IN ('claimed', 'running') AND e.revoked_at IS NULL "
        "AND e.lease_expires_at > ? "
        "AND e.project_epoch = p.project_epoch AND e.generation = s.generation "
        "AND s.active_execution_id = e.execution_id",
        (execution_id, project_id, step_id, owner_actor, now),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Claim is no longer active")
    return ExecuteIdentity(
        execution_id=row["execution_id"],
        project_epoch=int(row["project_epoch"]),
        generation=int(row["generation"]),
        lease_expires_at=row["lease_expires_at"],
    )
