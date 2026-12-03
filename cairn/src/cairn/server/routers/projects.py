from collections.abc import Iterable
from dataclasses import dataclass
import hashlib
import json
import sqlite3
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Request, Response
import rfc8785

from cairn.context_capacity import EVIDENCE_CAPACITY_POLICY, SchedulingCapacityReport
from cairn.project_context_files import ensure_project_context_file
from cairn.server.automation import (
    _STATUS_EVENT_TIMESTAMP_PROJECTION,
    _decode_bounded_status_event,
    _status_retry_authority_digest,
    _validate_project_status_transition_receipt,
    cancel_project_executions,
    expire_decision_executions,
    finish_project,
)
from cairn.server.commands import (
    AUTHORITY_RECEIPT_JSON_CODEC,
    IdempotencyConflict,
    ReceiptJsonTooLarge,
    ReceiptStorageError,
    canonical_request_hash,
    load_receipt,
    receipt_authority_digest,
    record_receipt,
)
from cairn.server.cleanup_recovery import (
    _canonical_uuid,
    cleanup_attestation_resolution,
    exact_cleanup_attestation,
)
from cairn.server.db import get_conn
from cairn.server.diagnostic_media import EXECUTION_TRACE_MEDIA_TYPE
from cairn.server.execution_traces import (
    _decode_canonical_trace,
    _validate_trace_contract,
    execution_trace_artifact_id,
)
from cairn.server.executions import (
    EXECUTE_CANDIDATE_SQL,
    EXECUTE_STEP_GOAL_BLOCKER_SQL,
    UNCLAIMED_EXECUTE_STEP_SQL,
)
from cairn.server.models import (
    CompleteRequest,
    CreateProjectRequest,
    DecideClaimRequest,
    Goal,
    Hint,
    HeartbeatRequest,
    LiveProjectDetail,
    ProjectAvailabilityBlocker,
    ProjectDetail,
    ProjectLifecycleExecution,
    ProjectLifecycleStatus,
    ProjectMeta,
    ProjectSummary,
    PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
    ReopenRequest,
    ReopenResponse,
    StepGoalBlocker,
    UpdateProjectTitleRequest,
    UpdateProjectStatusRequest,
)
from cairn.server.project_review_admission import (
    ProjectionCapacityError,
    project_review_blocks_fresh_work,
    project_review_hold_confirmed,
    review_write_transaction,
)
from cairn.server.services import (
    RELEVANT_DECISION_EVENT_TYPES,
    bounded_id_metadata,
    build_project_detail,
    check_all_top_goals_completed,
    check_project_completed,
    check_project_active,
    check_project_mutable,
    clear_project_decide,
    decision_event_pending,
    expire_compatibility_step_leases,
    expire_decide_leases,
    expire_workers,
    fact_to_model,
    get_project_or_404,
    goal_to_model,
    next_fact_id,
    next_goal_id,
    next_hint_id,
    next_step_id,
    next_project_id,
    project_decide_from_row,
    project_meta_from_row,
    record_planning_change,
    require_authenticated_actor,
    step_to_model,
    utcnow,
    validate_facts_exist,
)

router = APIRouter(tags=["projects"])


def _project_summary_decide(row: sqlite3.Row):
    if (
        row["has_nonterminal_decision_execution"]
        and not row["has_current_decision_execution"]
    ):
        return None
    return project_decide_from_row(row)


@router.get("/projects", response_model=list[ProjectSummary])
def list_projects():
    with get_conn() as conn:
        expire_workers(conn)
        expire_decision_executions(conn)
        expire_decide_leases(conn)
        now = utcnow()
        relevant_placeholders = ",".join("?" for _ in RELEVANT_DECISION_EVENT_TYPES)
        rows = conn.execute(f"""
            SELECT p.*,
                (SELECT COUNT(*) FROM facts WHERE project_id = p.id) AS fact_count,
                (SELECT COUNT(*) FROM steps WHERE project_id = p.id) AS step_count,
                (SELECT COUNT(*) FROM steps s
                 WHERE s.project_id = p.id AND s.to_fact_id IS NULL
                   AND s.concluded_at IS NULL AND s.abandoned = 0
                   AND EXISTS(
                       SELECT 1 FROM executions ex
                       WHERE ex.project_id = s.project_id AND ex.step_id = s.id
                         AND ex.kind = 'execute'
                         AND ex.execution_id = s.active_execution_id
                         AND ex.generation = s.generation
                         AND ex.project_epoch = p.project_epoch
                         AND ex.worker = s.worker
                         AND ex.status IN ('claimed', 'running')
                         AND ex.revoked_at IS NULL
                         AND ex.lease_expires_at IS NOT NULL
                         AND ex.lease_expires_at > ?
                   )) AS working_step_count,
                EXISTS(
                    SELECT 1 FROM executions ex
                    WHERE ex.project_id = p.id AND ex.kind = 'decide'
                      AND ex.status IN ('claimed', 'running')
                ) AS has_nonterminal_decision_execution,
                EXISTS(
                    SELECT 1 FROM executions ex
                    WHERE ex.project_id = p.id AND ex.kind = 'decide'
                      AND p.status = 'active'
                      AND ex.status IN ('claimed', 'running')
                      AND ex.project_epoch = p.project_epoch
                      AND ex.generation = p.decide_generation
                      AND ex.worker = p.decide_worker
                      AND ex.revoked_at IS NULL
                      AND ex.lease_expires_at IS NOT NULL
                      AND ex.lease_expires_at > ?
                ) AS has_current_decision_execution,
                (SELECT COUNT(*) FROM steps s WHERE s.project_id = p.id
                   AND {EXECUTE_CANDIDATE_SQL}) AS unclaimed_step_count,
                (SELECT COUNT(*) FROM goals WHERE project_id = p.id) AS goal_count,
                (SELECT COUNT(*) FROM findings WHERE project_id = p.id) AS finding_count,
                (SELECT COUNT(*) FROM hints WHERE project_id = p.id) AS hint_count,
                EXISTS(SELECT 1 FROM project_review r WHERE r.project_id = p.id
                       AND r.state IN ('held', 'under_review', 'closed')) AS has_held_review_head,
                (SELECT COUNT(*) FROM steps WHERE project_id = p.id AND reconciliation_required = 1) AS reconciliation_required_count,
                (SELECT json_group_array(id) FROM (
                    SELECT id FROM steps
                    WHERE project_id = p.id AND reconciliation_required = 1
                    ORDER BY id
                    LIMIT {PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT}
                )) AS reconciliation_required_step_ids,
                (p.knowledge_revision > p.acknowledged_knowledge_revision OR EXISTS(
                    SELECT 1 FROM events e
                    WHERE e.project_id = p.id
                      AND e.event_seq > p.acknowledged_decision_event_seq
                      AND e.type IN ({relevant_placeholders})
                )) AS decision_event_pending
            FROM projects p
            ORDER BY p.created_at
        """, (now, now, *RELEVANT_DECISION_EVENT_TYPES)).fetchall()
        summaries = []
        for row in rows:
            review_held = bool(row["has_held_review_head"]) and project_review_hold_confirmed(conn, row["id"])
            summaries.append(ProjectSummary(
                id=row["id"],
                title=row["title"],
                status=row["status"],
                project_epoch=row["project_epoch"],
                bootstrap_enabled=bool(row["bootstrap_enabled"]),
                created_at=row["created_at"],
                decide=_project_summary_decide(row),
                fact_count=row["fact_count"],
                intent_count=row["step_count"],  # backward compat
                working_intent_count=row["working_step_count"],
                unclaimed_intent_count=row["unclaimed_step_count"],
                step_count=row["step_count"],
                working_step_count=row["working_step_count"],
                unclaimed_step_count=row["unclaimed_step_count"],
                goal_count=row["goal_count"],
                finding_count=row["finding_count"],
                hint_count=row["hint_count"],
                knowledge_revision=row["knowledge_revision"],
                planning_revision=row["planning_revision"],
                event_seq=row["event_seq"],
                acknowledged_knowledge_revision=row["acknowledged_knowledge_revision"],
                acknowledged_decision_event_seq=row["acknowledged_decision_event_seq"],
                decide_generation=row["decide_generation"],
                decision_event_pending=bool(row["decision_event_pending"]),
                project_review_held=review_held,
                execution_cleanup_pending=(
                    (row["status"] != "active" or review_held)
                    and _project_execution_cleanup_blocker(conn, row) is not None
                ),
                reconciliation_required_count=row["reconciliation_required_count"],
                reconciliation_required_step_ids=json.loads(
                    row["reconciliation_required_step_ids"]
                ),
            ))
        return summaries


@router.post("/projects", response_model=ProjectDetail, status_code=201)
def create_project(
    body: CreateProjectRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
):
    actor_id = getattr(request.state, "actor_id", None)
    if not actor_id:
        raise HTTPException(401, "Authenticated actor required")
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path="/projects",
            body=body.model_dump(mode="json"),
            identity=None,
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    replayed = False
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            receipt = load_receipt(
                conn,
                scope_key="project-create",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(
                409,
                {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
            ) from exc

        if receipt is not None:
            result = ProjectDetail.model_validate(receipt.response_body)
            metadata = receipt.response_meta
            replayed = True
            project_exists = conn.execute(
                "SELECT 1 FROM projects WHERE id = ?", (result.project.id,)
            ).fetchone() is not None
        else:
            pid = next_project_id(conn)
            now = utcnow()
            conn.execute(
                "INSERT INTO projects (id, title, status, bootstrap_enabled, created_at, protocol_mode, "
                "project_epoch, decide_generation, knowledge_revision, planning_revision, "
                "acknowledged_knowledge_revision, event_seq, acknowledged_decision_event_seq) "
                "VALUES (?, ?, 'active', 1, ?, 'strict_v1', 0, 0, 0, 0, 0, 0, 0)",
                (pid, body.title, now),
            )
            conn.execute(
                "INSERT INTO facts (id, project_id, description, producer_step_id, "
                "producer_execution_id, kind, created_at) "
                "VALUES (?, ?, ?, NULL, NULL, 'observation', ?)",
                ("origin", pid, body.origin, now),
            )
            gid = next_goal_id(conn, pid)
            conn.execute(
                "INSERT INTO goals (id, project_id, description, parent_goal_id, status, "
                "priority, created_at, completed_at) "
                "VALUES (?, ?, ?, NULL, 'active', 0, ?, NULL)",
                (gid, pid, body.goal, now),
            )
            hints = []
            for hint in body.hints or []:
                hint_id = next_hint_id(conn, pid)
                conn.execute(
                    "INSERT INTO hints (id, project_id, content, creator, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (hint_id, pid, hint.content, hint.creator, now),
                )
                hints.append(
                    Hint(id=hint_id, content=hint.content, creator=hint.creator, created_at=now)
                )
            result = ProjectDetail(
                project=ProjectMeta(
                    id=pid,
                    title=body.title,
                    status="active",
                    project_epoch=0,
                    bootstrap_enabled=True,
                    created_at=now,
                    decide=None,
                ),
                facts=[fact_to_model(conn, conn.execute(
                    "SELECT * FROM facts WHERE project_id = ? AND id = 'origin'", (pid,)
                ).fetchone())],
                steps=[],
                goals=[
                    Goal(
                        id=gid,
                        description=body.goal,
                        parent_goal_id=None,
                        status="active",
                        priority=0,
                        created_at=now,
                        completed_at=None,
                    )
                ],
                findings=[],
                hints=hints,
            )
            metadata = {
                "knowledge_revision": 0,
                "planning_revision": 0,
                "event_seq": 0,
            }
            project_exists = True
            record_receipt(
                conn,
                scope_key="project-create",
                project_id=pid,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                method="POST",
                path="/projects",
                execution_id=None,
                status_code=201,
                response_body=result.model_dump(mode="json", by_alias=True),
                response_meta=metadata,
                created_at=now,
            )

    if project_exists:
        ensure_project_context_file(result.project.id, body.origin, body.goal)
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    return result


def _parse_scheduling_page_query(value: str | None, name: str) -> int | None:
    if value is None:
        return None
    if (
        not value
        or not value.isascii()
        or not value.isdecimal()
        or (len(value) > 1 and value.startswith("0"))
    ):
        raise HTTPException(422, f"{name} must be a canonical non-negative integer")
    parsed = int(value)
    if parsed > 2**53 - 1:
        raise HTTPException(422, f"{name} exceeds the I-JSON integer range")
    return parsed


@dataclass(frozen=True, slots=True)
class _ProjectWorkAvailability:
    has_current_execution: bool
    decision_trigger: str
    autonomous_work_available: bool
    project_review_required: bool
    blockers: list[ProjectAvailabilityBlocker]


def _has_current_project_execution(conn: sqlite3.Connection, project_id: str) -> bool:
    return bool(conn.execute("""
        SELECT EXISTS(
            SELECT 1 FROM executions e
            LEFT JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id
            WHERE e.project_id = p.id AND e.project_epoch = p.project_epoch
              AND e.status IN ('claimed', 'running') AND e.revoked_at IS NULL
              AND typeof(e.lease_expires_at) = 'text' AND e.lease_expires_at > ? AND (
                (e.kind = 'decide' AND e.generation = p.decide_generation
                  AND e.worker = p.decide_worker)
                OR (e.kind = 'execute' AND e.execution_id = s.active_execution_id
                  AND e.generation = s.generation AND e.worker = s.worker
                  AND s.to_fact_id IS NULL AND s.concluded_at IS NULL AND s.abandoned = 0
                  AND s.reconciliation_required = 0)
              )
        ) OR (p.decide_worker IS NOT NULL AND NOT EXISTS(
            SELECT 1 FROM executions e WHERE e.project_id = p.id AND e.kind = 'decide'
              AND e.status IN ('claimed', 'running')
        )) FROM projects p WHERE p.id = ?
    """, (utcnow(), project_id)).fetchone()[0])


def _read_project_work_availability(
    conn: sqlite3.Connection,
    project: sqlite3.Row,
    *,
    has_execute_candidate: bool,
    reconciliation_required_count: int,
    step_goal_blockers: Iterable[StepGoalBlocker],
) -> _ProjectWorkAvailability:
    project_id = project["id"]
    if project["decide_generation"] == 0:
        decision_trigger = "initial"
    elif project["knowledge_revision"] > project["acknowledged_knowledge_revision"]:
        decision_trigger = "knowledge"
    elif decision_event_pending(conn, project_id, project["acknowledged_decision_event_seq"]):
        decision_trigger = "event"
    else:
        decision_trigger = "none"

    active = project["status"] == "active"
    current_execution = active and _has_current_project_execution(conn, project_id)
    review_required = project_review_blocks_fresh_work(conn, project_id)
    sample_complete = reconciliation_required_count <= PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
    # An incomplete sample already bars ordinary dispatcher claims. It does
    # not revoke a current execution, cancel a Decision trigger, or bar a
    # direct, authenticated claim of an otherwise valid Step.
    available = active and not review_required and (
        current_execution or decision_trigger != "none" or (has_execute_candidate and sample_complete)
    )
    blockers: list[ProjectAvailabilityBlocker] = []
    if review_required:
        blockers.append("project_review_required")
    if not sample_complete or (active and reconciliation_required_count and not available):
        blockers.append("reconciliation_required")
    blockers.extend(sorted(set(step_goal_blockers)))
    if active and not available:
        blockers.append("no_admissible_frontier")
    return _ProjectWorkAvailability(current_execution, decision_trigger, available, review_required, blockers)


@router.get("/projects/{project_id}", response_model=LiveProjectDetail)
def get_project(
    project_id: str,
    request: Request,
    response: Response,
    include_evidence: bool = True,
    scheduling_step_offset: str | None = None,
    scheduling_step_event_seq: str | None = None,
):
    page_offset = _parse_scheduling_page_query(
        scheduling_step_offset, "scheduling_step_offset",
    )
    requested_event_seq = _parse_scheduling_page_query(
        scheduling_step_event_seq, "scheduling_step_event_seq",
    )
    if scheduling_step_offset is None and requested_event_seq is not None:
        raise HTTPException(422, "scheduling_step_event_seq requires scheduling_step_offset")
    page_offset = page_offset or 0
    if page_offset > 0 and requested_event_seq is None:
        raise HTTPException(422, "A continuation page requires its scheduling Event fence")
    if page_offset % PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT != 0:
        raise HTTPException(422, "Scheduling continuation offset is not page-aligned")

    with get_conn() as conn:
        expire_workers(conn, project_id)
        expire_decision_executions(conn, project_id)
        expire_decide_leases(conn, project_id)
        project = get_project_or_404(conn, project_id)
        try:
            detail = build_project_detail(
                conn, project_id, project_row=project, include_evidence=include_evidence
            )
        except ProjectionCapacityError as exc:
            if (
                page_offset == 0 and project["status"] == "active"
                and getattr(request.state, "auth_kind", None) == "internal"
                and exc.measurement.policy == EVIDENCE_CAPACITY_POLICY
                and isinstance(exc.detail, dict)
            ):
                report = SchedulingCapacityReport(
                    project_created_at=project["created_at"], project_epoch=project["project_epoch"],
                    measurement=exc.measurement,
                )
                raise HTTPException(exc.status_code, exc.detail | {
                    "capacity_report": report.model_dump(mode="json"),
                }) from exc
            raise
        scheduling = conn.execute(f"""
            SELECT
                COUNT(*) FILTER (WHERE {EXECUTE_CANDIDATE_SQL}) AS unclaimed_step_count,
                COUNT(*) FILTER (
                    WHERE s.reconciliation_required = 1
                ) AS reconciliation_required_count,
                (SELECT json_group_array(id) FROM (
                    SELECT id FROM steps
                    WHERE project_id = ? AND reconciliation_required = 1
                    ORDER BY id
                    LIMIT {PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT}
                )) AS reconciliation_required_step_ids
            FROM steps s
            WHERE s.project_id = ?
        """, (project_id, project_id)).fetchone()
        unclaimed_step_count = scheduling["unclaimed_step_count"]
        if page_offset > 0 and page_offset >= unclaimed_step_count:
            raise HTTPException(409, "Scheduling continuation is no longer current")
        response.headers["X-Rabbit-Scheduling-Unclaimed-Step-Count"] = str(
            unclaimed_step_count
        )
        response.headers["X-Rabbit-Scheduling-Reconciliation-Required-Count"] = str(
            scheduling["reconciliation_required_count"]
        )
        response.headers["X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids"] = (
            scheduling["reconciliation_required_step_ids"]
        )
        reconciliation_generation_rows = []
        if (
            scheduling["reconciliation_required_count"]
            <= PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
        ):
            reconciliation_generation_rows = conn.execute("""
                SELECT id, generation FROM steps
                WHERE project_id = ? AND reconciliation_required = 1
                ORDER BY id
            """, (project_id,)).fetchall()
        unclaimed_generation_rows = conn.execute(f"""
            SELECT s.id, s.generation FROM steps s
            WHERE s.project_id = ? AND {EXECUTE_CANDIDATE_SQL}
            ORDER BY s.priority DESC, s.created_at, s.id
            LIMIT ? OFFSET ?
        """, (
            project_id, PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT, page_offset,
        )).fetchall()
        generation_rows = [
            *reconciliation_generation_rows,
            *unclaimed_generation_rows,
        ]
        response.headers["X-Rabbit-Scheduling-Step-Generations"] = json.dumps(
            {row["id"]: row["generation"] for row in generation_rows},
            separators=(",", ":"),
            ensure_ascii=True,
        )
        response.headers["X-Rabbit-Scheduling-Step-Generations-Format"] = "claimable-v2"
        response.headers["X-Rabbit-Scheduling-Claim-Receipt-Replay"] = "route-v1"
        snapshot_event_seq = project["event_seq"]
        if (
            requested_event_seq is not None
            and requested_event_seq != snapshot_event_seq
        ):
            raise HTTPException(409, "Scheduling continuation is no longer current")
        response.headers["X-Rabbit-Scheduling-Step-Page-Offset"] = str(page_offset)
        response.headers["X-Rabbit-Scheduling-Step-Snapshot-Event-Seq"] = str(
            snapshot_event_seq
        )
        next_offset = page_offset + len(unclaimed_generation_rows)
        if next_offset < unclaimed_step_count:
            response.headers["X-Rabbit-Scheduling-Step-Next-Offset"] = str(next_offset)
        step_goal_blockers = {
            row["id"]: row["blocker"]
            for row in conn.execute(f"""
                SELECT s.id, {EXECUTE_STEP_GOAL_BLOCKER_SQL} AS blocker FROM steps s
                WHERE s.project_id = ? AND {UNCLAIMED_EXECUTE_STEP_SQL}
                  AND s.goal_id IS NOT NULL
                ORDER BY s.id
            """, (project_id,))
            if row["blocker"] is not None
        }
        availability = _read_project_work_availability(
            conn, project,
            has_execute_candidate=unclaimed_step_count > 0,
            reconciliation_required_count=scheduling["reconciliation_required_count"],
            step_goal_blockers=step_goal_blockers.values(),
        )
        response.headers["X-Rabbit-Scheduling-Decision-Trigger"] = availability.decision_trigger
        return LiveProjectDetail(
            **dict(detail),
            step_goal_blockers=step_goal_blockers,
            availability_blockers=availability.blockers,
        )


_LIFECYCLE_BLOCKER_ORDER = (
    "legacy_protocol",
    "active_execution",
    "uncertain_execution",
    "cleanup_unconfirmed",
    "reconciliation_required",
)
_LIFECYCLE_FAILURE_STATUSES = {"failed", "rejected", "cancelled", "expired", "uncertain"}


@dataclass(frozen=True, slots=True)
class _AutoRetryBinding:
    step_id: str
    execution_id: str
    historical_project_epoch: int
    historical_generation: int
    fenced_generation: int


@dataclass(frozen=True, slots=True)
class _ResumePlan:
    interruption_policy: str | None
    blockers: tuple[str, ...]
    candidates: tuple[_AutoRetryBinding, ...]
    auto_retry_authorized: bool
    reconciliation_required_count: int


def _base_lifecycle_resume_blockers(
    conn: sqlite3.Connection, project_id: str,
) -> list[str]:
    state = conn.execute(
        "SELECT "
        "EXISTS(SELECT 1 FROM projects WHERE id = ? "
        "       AND protocol_mode != 'strict_v1') AS legacy_protocol, "
        "EXISTS(SELECT 1 FROM executions WHERE project_id = ? "
        "       AND status IN ('claimed', 'running')) AS active_execution, "
        "EXISTS(SELECT 1 FROM executions WHERE project_id = ? "
        "       AND status = 'uncertain') AS uncertain_execution, "
        "EXISTS(SELECT 1 FROM steps WHERE project_id = ? "
        "       AND reconciliation_required = 1) AS reconciliation_required",
        (project_id, project_id, project_id, project_id),
    ).fetchone()
    values = dict(state)
    values["cleanup_unconfirmed"] = _has_unconfirmed_execution_cleanup(conn, project_id)
    return [code for code in _LIFECYCLE_BLOCKER_ORDER if values[code]]


def _has_unconfirmed_execution_cleanup(conn: sqlite3.Connection, project_id: str) -> bool:
    rows = conn.execute(
        "SELECT CASE WHEN typeof(execution_id) = 'text' AND length(CAST(execution_id AS BLOB)) = 36 "
        "THEN CAST(execution_id AS BLOB) END AS id_bytes FROM executions WHERE project_id = ? "
        "AND status NOT IN ('claimed','running') AND cleanup_confirmed = 0",
        (project_id,),
    )
    for row in rows:
        if row["id_bytes"] is None:
            return True
        try:
            execution_id = row["id_bytes"].decode("utf-8")
        except UnicodeDecodeError:
            return True
        if not exact_cleanup_attestation(conn, project_id, execution_id):
            return True
    return False


def _project_execution_cleanup_blocker(conn: sqlite3.Connection, project: sqlite3.Row) -> str | None:
    if project["decide_worker"] is not None or conn.execute(
        "SELECT 1 FROM executions WHERE project_id = ? AND status IN ('claimed', 'running') LIMIT 1",
        (project["id"],),
    ).fetchone() is not None:
        return "active_execution"
    if _has_unconfirmed_execution_cleanup(conn, project["id"]):
        return "cleanup_unconfirmed"
    return None


def _require_project_execution_cleanup(conn: sqlite3.Connection, project: sqlite3.Row) -> None:
    blocker = _project_execution_cleanup_blocker(conn, project)
    if blocker == "active_execution":
        raise HTTPException(409, "Project has active executions. Stop it before continuing.")
    if blocker == "cleanup_unconfirmed":
        raise HTTPException(409, "Project execution cleanup has not been confirmed.")


def _strict_event_payload(row: sqlite3.Row) -> dict[str, object] | None:
    def reject_duplicate_members(
        pairs: list[tuple[str, object]],
    ) -> dict[str, object]:
        value: dict[str, object] = {}
        for key, member in pairs:
            if key in value:
                raise ValueError("duplicate event payload member")
            value[key] = member
        return value

    try:
        payload = json.loads(
            row["payload_json"],
            object_pairs_hook=reject_duplicate_members,
            parse_constant=lambda _value: (_ for _ in ()).throw(
                ValueError("non-finite event payload number")
            ),
        )
    except (json.JSONDecodeError, RecursionError, TypeError, UnicodeError, ValueError):
        return None
    return payload if type(payload) is dict else None


def _has_status_transition_commitment(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    target_status: str,
    request_hash: str,
) -> bool:
    event_type = "project.stopped" if target_status == "stopped" else "project.resumed"
    return conn.execute(
        "SELECT 1 FROM events WHERE project_id = ? AND type = ? "
        "AND typeof(payload_json) = 'text' AND instr(payload_json, ?) > 0 LIMIT 1",
        (project_id, event_type, request_hash),
    ).fetchone() is not None


def _current_stop_authority(
    conn: sqlite3.Connection,
    project: sqlite3.Row,
) -> tuple[str | None, sqlite3.Row | dict[str, object] | None]:
    if project["status"] != "stopped":
        return None, None
    cutover = project["authority_commitment_cutover_event_seq"]
    cutover_status = project["authority_commitment_cutover_status"]
    cutover_epoch = project["authority_commitment_cutover_project_epoch"]
    event_seq = project["event_seq"]
    project_epoch = project["project_epoch"]
    cutover_stop_is_current = (
        type(cutover) is int
        and type(cutover_epoch) is int
        and type(event_seq) is int
        and type(project_epoch) is int
        and cutover_status == "stopped"
        and project_epoch == cutover_epoch
        and 0 <= cutover <= event_seq <= 2**53 - 1
        and 0 <= cutover_epoch <= 2**53 - 1
    )
    event = conn.execute(
        "SELECT event_seq, type, "
        f"{_STATUS_EVENT_TIMESTAMP_PROJECTION} "
        "FROM events WHERE project_id = ? AND type IN "
        "('project.stopped', 'project.resumed', 'project.reopened') "
        "ORDER BY event_seq DESC LIMIT 1",
        (project["id"],),
    ).fetchone()
    if event is None:
        if not cutover_stop_is_current:
            return None, None
        if event_seq <= cutover:
            return "manual", None
        post_cutover = conn.execute(
            "SELECT COUNT(*) AS event_count FROM events WHERE project_id = ? "
            "AND event_seq > ? AND event_seq <= ?",
            (project["id"], cutover, event_seq),
        ).fetchone()
        if (
            post_cutover is not None
            and type(post_cutover["event_count"]) is int
            and post_cutover["event_count"] == event_seq - cutover
        ):
            return "manual", None
        return None, None
    event = _decode_bounded_status_event(event)
    if event["type"] != "project.stopped":
        return None, event
    if (
        type(event["event_seq"]) is not int
        or type(event_seq) is not int
        or not 1 <= event["event_seq"] <= event_seq <= 2**53 - 1
        or type(cutover) is not int
        or (
            event["event_seq"] <= cutover
            and not cutover_stop_is_current
        )
    ):
        return None, event
    payload = _strict_event_payload(event)
    if (
        payload is None
        or type(project_epoch) is not int
        or project_epoch < 1
        or not _validate_project_status_transition_receipt(
            conn,
            project_id=project["id"],
            event=dict(event),
            payload=payload,
            target_status="stopped",
            expected_previous_epoch=project_epoch - 1,
        )
    ):
        return None, event
    if (
        payload.get("transition_kind") == "operator_retry_on_resume"
        or payload.get("interruption_policy") == "operator_retry_on_resume"
    ):
        return "operator_retry_on_resume", event
    return "manual", event


def _execution_has_only_trusted_trace_artifact(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
) -> bool:
    artifacts = conn.execute(
        "SELECT artifact_id, kind, media_type, byte_length, sha256, content, redaction, "
        "provenance_json FROM artifacts WHERE project_id = ? AND execution_id = ?",
        (project_id, execution_id),
    ).fetchall()
    if not artifacts:
        return True
    if len(artifacts) != 1:
        return False
    artifact = artifacts[0]
    content = bytes(artifact["content"])
    try:
        trace = _decode_canonical_trace(content)
        _validate_trace_contract(
            trace, execution_id=execution_id, execution_kind="execute",
        )
    except HTTPException:
        return False
    return (
        artifact["artifact_id"] == execution_trace_artifact_id(execution_id)
        and artifact["kind"] == "diagnostic"
        and artifact["media_type"] == EXECUTION_TRACE_MEDIA_TYPE
        and type(artifact["byte_length"]) is int
        and artifact["byte_length"] == len(content)
        and artifact["byte_length"] > 0
        and artifact["sha256"] == hashlib.sha256(content).hexdigest()
        and artifact["redaction"] == "credentials_removed"
        and artifact["provenance_json"] is None
    )


def _load_auto_retry_binding(
    conn: sqlite3.Connection,
    *,
    project: sqlite3.Row,
    step: sqlite3.Row,
    stop_event: sqlite3.Row | dict[str, object],
) -> _AutoRetryBinding | None:
    if (
        step["to_fact_id"] is not None
        or step["concluded_at"] is not None
        or step["worker"] is not None
        or step["active_execution_id"] is not None
        or step["abandoned"] != 0
        or step["reconciliation_required"] != 1
        or type(step["generation"]) is not int
        or not 1 <= step["generation"] < 2**53 - 1
    ):
        return None
    rows = conn.execute(
        "SELECT rowid AS execution_rowid, * FROM executions "
        "WHERE project_id = ? AND step_id = ? AND kind = 'execute' AND generation = ?",
        (project["id"], step["id"], step["generation"] - 1),
    ).fetchall()
    if len(rows) != 1:
        return None
    execution = rows[0]
    latest = conn.execute(
        "SELECT rowid AS execution_rowid FROM executions "
        "WHERE project_id = ? AND step_id = ? AND kind = 'execute' "
        "ORDER BY rowid DESC LIMIT 1",
        (project["id"], step["id"]),
    ).fetchone()
    if (
        latest is None
        or latest["execution_rowid"] != execution["execution_rowid"]
        or execution["status"] != "cancelled"
        or execution["reason"] != "project_stopped"
        or execution["cleanup_confirmed"] != 1
        or execution["project_epoch"] != project["project_epoch"] - 1
        or execution["finished_at"] != stop_event["created_at"]
        or execution["revoked_at"] != stop_event["created_at"]
    ):
        return None
    cancellation = conn.execute(
        "SELECT actor_id, created_at, payload_json FROM events "
        "WHERE project_id = ? AND execution_id = ? AND type = 'execution.cancelled' "
        "AND event_seq < ? ORDER BY event_seq DESC LIMIT 1",
        (project["id"], execution["execution_id"], stop_event["event_seq"]),
    ).fetchone()
    expected_cancellation_payload = {
        "reason": "project_stopped",
        "step_id": step["id"],
    }
    if (
        cancellation is None
        or cancellation["actor_id"] != stop_event["actor_id"]
        or cancellation["created_at"] != stop_event["created_at"]
        or _strict_event_payload(cancellation) != expected_cancellation_payload
        or conn.execute(
            "SELECT 1 FROM facts WHERE project_id = ? AND producer_execution_id = ? LIMIT 1",
            (project["id"], execution["execution_id"]),
        ).fetchone() is not None
        or not _execution_has_only_trusted_trace_artifact(
            conn,
            project_id=project["id"],
            execution_id=execution["execution_id"],
        )
    ):
        return None
    return _AutoRetryBinding(
        step_id=step["id"],
        execution_id=execution["execution_id"],
        historical_project_epoch=execution["project_epoch"],
        historical_generation=execution["generation"],
        fenced_generation=step["generation"],
    )


def _build_resume_plan(
    conn: sqlite3.Connection,
    *,
    project: sqlite3.Row,
) -> _ResumePlan:
    blockers = _base_lifecycle_resume_blockers(conn, project["id"])
    policy, stop_event = _current_stop_authority(conn, project)
    if project["status"] == "stopped" and policy is None:
        blocker_set = {*blockers, "legacy_protocol"}
        blockers = [
            code for code in _LIFECYCLE_BLOCKER_ORDER if code in blocker_set
        ]
    candidates: list[_AutoRetryBinding] = []
    reconciliation_steps = conn.execute(
        "SELECT id, generation, reconciliation_required, to_fact_id, concluded_at, "
        "worker, active_execution_id, abandoned FROM steps "
        "WHERE project_id = ? AND reconciliation_required = 1 ORDER BY id",
        (project["id"],),
    ).fetchall()
    if policy == "operator_retry_on_resume" and stop_event is not None:
        for step in reconciliation_steps:
            binding = _load_auto_retry_binding(
                conn, project=project, step=step, stop_event=stop_event,
            )
            if binding is not None:
                candidates.append(binding)
    all_reconciliation_candidates_safe = (
        policy == "operator_retry_on_resume"
        and len(candidates) == len(reconciliation_steps)
    )
    if all_reconciliation_candidates_safe:
        blockers = [code for code in blockers if code != "reconciliation_required"]
    auto_retry_authorized = all_reconciliation_candidates_safe and not blockers
    return _ResumePlan(
        interruption_policy=policy,
        blockers=tuple(blockers),
        candidates=tuple(candidates),
        auto_retry_authorized=auto_retry_authorized,
        reconciliation_required_count=len(reconciliation_steps),
    )


def _lifecycle_resume_blockers(conn: sqlite3.Connection, project_id: str) -> list[str]:
    project = get_project_or_404(conn, project_id)
    return list(_build_resume_plan(conn, project=project).blockers)


def _fenced_execute_can_retire(
    conn: sqlite3.Connection, project: sqlite3.Row, execution: sqlite3.Row, cleanup_resolution: str,
) -> bool:
    if (
        project["status"] != "stopped"
        or project["protocol_mode"] != "strict_v1"
        or not execution["execution_produced_fact"]
        or type(project["project_epoch"]) is not int
        or type(execution["project_epoch"]) is not int
        or not 0 <= execution["project_epoch"] < project["project_epoch"] <= 2**53 - 1
        or type(execution["step_generation"]) is not int
        or type(execution["generation"]) is not int
        or not 1 <= execution["generation"] <= 2**53 - 2
        or type(execution["cleanup_confirmed"]) is not int
        or cleanup_resolution == "unresolved"
        or not _canonical_uuid(execution["execution_id"])
    ):
        return False
    # retry-decline concludes with the numerically latest Fact; an older match is not enough.
    fact = conn.execute(
        "SELECT id, producer_step_id FROM facts WHERE project_id = ? AND producer_execution_id = ? "
        "ORDER BY CAST(substr(id, 2) AS INTEGER) DESC, id DESC LIMIT 1",
        (project["id"], execution["execution_id"]),
    ).fetchone()
    return (
        fact is not None
        and type(fact["id"]) is str
        and fact["producer_step_id"] == execution["step_id"]
    )


@router.get(
    "/projects/{project_id}/lifecycle",
    response_model=ProjectLifecycleStatus,
)
def get_project_lifecycle(project_id: str) -> ProjectLifecycleStatus:
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        expire_workers(conn, project_id)
        expire_decision_executions(conn, project_id)
        expire_decide_leases(conn, project_id)
        project = get_project_or_404(conn, project_id)
        rows = conn.execute(
            "SELECT e.execution_id, e.kind, e.step_id, e.worker, e.generation, e.project_epoch, "
            "e.status, e.reason, e.cleanup_confirmed, "
            "s.description AS step_description, "
            "s.reconciliation_required AS step_reconciliation_required, "
            "s.generation AS step_generation, "
            "s.to_fact_id AS step_to_fact_id, s.concluded_at AS step_concluded_at, "
            "s.abandoned AS step_abandoned, s.worker AS step_worker, "
            "s.active_execution_id AS step_active_execution_id, "
            "EXISTS(SELECT 1 FROM facts f WHERE f.project_id = e.project_id "
            "       AND f.producer_execution_id = e.execution_id) "
            "       AS execution_produced_fact "
            "FROM executions e "
            "LEFT JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
            "WHERE e.project_id = ? ORDER BY e.rowid DESC",
            (project_id,),
        ).fetchall()

        executions: list[ProjectLifecycleExecution] = []
        resume_plan = _build_resume_plan(conn, project=project)
        resume_blockers = set(resume_plan.blockers)
        unclaimed_goal_blockers = {
            row[0] for row in conn.execute(f"""
                SELECT DISTINCT {EXECUTE_STEP_GOAL_BLOCKER_SQL} FROM steps s
                WHERE s.project_id = ? AND {UNCLAIMED_EXECUTE_STEP_SQL}
            """, (project_id,))
        }
        availability = _read_project_work_availability(
            conn, project,
            has_execute_candidate=None in unclaimed_goal_blockers,
            reconciliation_required_count=resume_plan.reconciliation_required_count,
            step_goal_blockers=(code for code in unclaimed_goal_blockers if code is not None),
        )
        safe_policy_candidate_ids = {
            candidate.execution_id for candidate in resume_plan.candidates
        } if (
            resume_plan.interruption_policy == "operator_retry_on_resume"
            and "reconciliation_required" not in resume_plan.blockers
        ) else set()
        auto_retry_execution_ids = (
            safe_policy_candidate_ids
            if resume_plan.auto_retry_authorized and not availability.project_review_required
            else set()
        )
        has_stored_active_execution = "active_execution" in resume_blockers
        legitimate_active_work = availability.autonomous_work_available
        passive_active_blockers = {"active_execution"}
        if project["status"] == "active":
            # Cleanup remains a strict future-Resume blocker, but does not stop
            # autonomous work. Retry review is passive only while another
            # runnable Step or a legitimate Decision trigger can make progress.
            passive_active_blockers.add("cleanup_unconfirmed")
            if legitimate_active_work:
                passive_active_blockers.add("reconciliation_required")
        attention_required = (
            availability.project_review_required
            or bool(resume_blockers - passive_active_blockers)
            or (has_stored_active_execution and project["status"] != "active")
            or (project["status"] == "active" and not legitimate_active_work)
        )
        latest_open_step_execution: set[str] = set()
        for row in rows:
            blockers: list[str] = []
            if row["status"] in {"claimed", "running"}:
                blockers.append("active_execution")
            if row["status"] == "uncertain":
                blockers.append("uncertain_execution")
            cleanup_resolution = (
                "trusted_supervisor" if row["cleanup_confirmed"] == 1
                else cleanup_attestation_resolution(conn, project_id, row["execution_id"]) or "unresolved"
            )
            if (
                row["status"] not in {"claimed", "running"}
                and cleanup_resolution == "unresolved"
            ):
                blockers.append("cleanup_unconfirmed")
            fenced_interrupted_execute = (
                row["kind"] == "execute"
                and row["status"] in {"cancelled", "expired"}
                and row["step_reconciliation_required"] == 1
                and row["step_generation"] == row["generation"] + 1
                and row["step_worker"] is None
                and row["step_to_fact_id"] is None
                and row["step_concluded_at"] is None
                and row["step_abandoned"] == 0
                and row["step_active_execution_id"] is None
            )
            manual_retry_candidate = fenced_interrupted_execute and row["execution_produced_fact"] == 0
            retire_allowed = fenced_interrupted_execute and _fenced_execute_can_retire(
                conn, project, row, cleanup_resolution,
            )
            auto_retry_on_resume = row["execution_id"] in auto_retry_execution_ids
            retry_approval_required = (
                manual_retry_candidate
                and row["execution_id"] not in safe_policy_candidate_ids
            )
            retry_decline_allowed = (
                project["status"] == "active"
                and retry_approval_required
                and row["project_epoch"] == project["project_epoch"]
            )
            if retry_approval_required:
                blockers.append("reconciliation_required")
            blockers = [code for code in _LIFECYCLE_BLOCKER_ORDER if code in blockers]
            resume_blockers.update(blockers)

            latest_open_failure = False
            step_id = row["step_id"]
            if step_id is not None and step_id not in latest_open_step_execution:
                latest_open_step_execution.add(step_id)
                latest_open_failure = (
                    row["status"] in _LIFECYCLE_FAILURE_STATUSES
                    and row["step_generation"] == row["generation"] + 1
                    and row["step_to_fact_id"] is None
                    and row["step_concluded_at"] is None
                    and row["step_abandoned"] == 0
                )
            include = bool(blockers) or latest_open_failure or retire_allowed
            if not include:
                continue
            cleanup_needs_attention = (
                "cleanup_unconfirmed" in blockers
                and project["status"] != "active"
            )
            active_quarantined_failure = (
                project["status"] == "active"
                and row["step_reconciliation_required"] == 1
            )
            if (
                (latest_open_failure and not active_quarantined_failure)
                or "uncertain_execution" in blockers
                or cleanup_needs_attention
                or (
                    project["status"] != "active"
                    and "reconciliation_required" in blockers
                )
                or (project["status"] != "active" and "active_execution" in blockers)
            ):
                attention_required = True
            trace_available = conn.execute(
                "SELECT 1 FROM artifacts WHERE project_id = ? AND artifact_id = ? LIMIT 1",
                (project_id, execution_trace_artifact_id(row["execution_id"])),
            ).fetchone() is not None
            executions.append(ProjectLifecycleExecution(
                execution_id=row["execution_id"],
                kind=row["kind"],
                step_id=step_id,
                step_description=row["step_description"],
                step_abandoned=bool(row["step_abandoned"]),
                step_reconciliation_required=bool(
                    row["step_reconciliation_required"]
                ),
                retry_decline_allowed=retry_decline_allowed,
                retire_allowed=retire_allowed,
                worker=row["worker"],
                generation=row["generation"],
                status=row["status"],
                reason=row["reason"],
                cleanup_confirmed=bool(row["cleanup_confirmed"]),
                cleanup_resolution=cleanup_resolution,
                trace_available=trace_available,
                blockers=blockers,
                retry_approval_required=retry_approval_required,
                auto_retry_on_resume=auto_retry_on_resume,
            ))

        ordered_blockers = [
            code for code in _LIFECYCLE_BLOCKER_ORDER if code in resume_blockers
        ]
        if attention_required:
            progress_state = "attention_required"
        elif project["status"] == "completed":
            progress_state = "completed"
        elif project["status"] == "stopped":
            progress_state = "stopped"
        elif availability.has_current_execution:
            progress_state = "running"
        else:
            progress_state = "ready"
        return ProjectLifecycleStatus(
            project_id=project_id,
            project_status=project["status"],
            project_epoch=project["project_epoch"],
            progress_state=progress_state,
            can_resume=(
                project["status"] == "stopped"
                and not ordered_blockers
                and not availability.project_review_required
            ),
            autonomous_work_available=legitimate_active_work,
            interruption_policy=resume_plan.interruption_policy,
            auto_retry_candidate_count=len(auto_retry_execution_ids),
            resume_blockers=ordered_blockers,
            executions=executions,
            availability_blockers=availability.blockers,
            reconciliation_required_count=(
                resume_plan.reconciliation_required_count
                if resume_plan.reconciliation_required_count > PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
                else None
            ),
        )


@router.delete("/projects/{project_id}", status_code=204)
def delete_project(project_id: str):
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        check_project_mutable(conn, project_id)
        expire_decide_leases(conn, project_id)
        expire_compatibility_step_leases(conn, project_id, now=utcnow())
        project = get_project_or_404(conn, project_id)
        _require_project_execution_cleanup(conn, project)
        if conn.execute(
            "SELECT 1 FROM steps WHERE project_id = ? AND active_execution_id IS NULL "
            "AND to_fact_id IS NULL AND concluded_at IS NULL AND abandoned = 0 "
            "AND worker IS NOT NULL LIMIT 1", (project_id,),
        ).fetchone() is not None:
            raise HTTPException(409, "Project has an active Step lease. Stop it before deleting.")
        conn.execute(
            "UPDATE receipts SET project_id = NULL "
            "WHERE scope_key = 'project-create' AND project_id = ?",
            (project_id,),
        )
        conn.execute("DELETE FROM projects WHERE id = ?", (project_id,))


@router.put("/projects/{project_id}/title", response_model=ProjectMeta)
def update_project_title(project_id: str, body: UpdateProjectTitleRequest):
    with get_conn() as conn:
        check_project_mutable(conn, project_id)
        conn.execute(
            "UPDATE projects SET title = ? WHERE id = ?",
            (body.title, project_id),
        )
        updated = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        return project_meta_from_row(updated)


def _record_lifecycle_event(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    event_type: str,
    execution_id: str | None,
    actor_id: str,
    created_at: str,
    payload: dict[str, object],
) -> int:
    conn.execute(
        "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
        (project_id,),
    )
    event_seq = conn.execute(
        "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
    ).fetchone()["event_seq"]
    conn.execute(
        "INSERT INTO events "
        "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            project_id,
            event_seq,
            event_type,
            execution_id,
            actor_id,
            created_at,
            json.dumps(payload, separators=(",", ":"), sort_keys=True),
        ),
    )
    return event_seq


def _project_epoch_conflict() -> HTTPException:
    return HTTPException(
        409,
        {
            "code": "PROJECT_EPOCH_CONFLICT",
            "message": "Project status changed; refresh and retry",
        },
    )


def _stop_project(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    actor_id: str,
    expected_epoch: int,
    *,
    interruption_policy: str | None,
    request_hash: str,
) -> None:
    project_id = row["id"]
    now = utcnow()
    transitioned = conn.execute(
        "UPDATE projects SET project_epoch = project_epoch + 1 "
        "WHERE id = ? AND protocol_mode = 'strict_v1' AND status = 'active' "
        "AND project_epoch = ?",
        (project_id, expected_epoch),
    )
    if transitioned.rowcount != 1:
        raise _project_epoch_conflict()

    cancel_project_executions(
        conn, project_id=project_id, actor_id=actor_id, now=now, reason="project_stopped",
    )
    transition_kind = interruption_policy or "manual"
    stop_payload: dict[str, object] = {
        "previous_status": "active",
        "transition_kind": transition_kind,
        "stopped_epoch": expected_epoch + 1,
        "status_request_hash": request_hash,
    }
    if interruption_policy is not None:
        stop_payload["interruption_policy"] = interruption_policy
    _record_lifecycle_event(
        conn,
        project_id=project_id,
        event_type="project.stopped",
        execution_id=None,
        actor_id=actor_id,
        created_at=now,
        payload=stop_payload,
    )
    stopped = conn.execute(
        "UPDATE projects SET status = 'stopped' WHERE id = ? AND status = 'active'",
        (project_id,),
    )
    if stopped.rowcount != 1:
        raise HTTPException(409, "Project status changed concurrently")


def _resume_project(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    actor_id: str,
    expected_epoch: int,
    *,
    request_hash: str,
    submission_key: str,
) -> int:
    project_id = row["id"]
    plan = _build_resume_plan(conn, project=row)
    if plan.blockers:
        raise HTTPException(409, "Project requires cleanup or reconciliation before resume")

    now = utcnow()
    submission_key_sha256 = hashlib.sha256(submission_key.encode("utf-8")).hexdigest()
    retry_authority: list[dict[str, object]] = []
    for candidate in plan.candidates:
        reconciled = conn.execute(
            "UPDATE steps SET reconciliation_required = 0, generation = generation + 1 "
            "WHERE project_id = ? AND id = ? AND generation = ? "
            "AND reconciliation_required = 1 AND to_fact_id IS NULL "
            "AND concluded_at IS NULL AND worker IS NULL AND active_execution_id IS NULL "
            "AND abandoned = 0",
            (project_id, candidate.step_id, candidate.fenced_generation),
        )
        if reconciled.rowcount != 1:
            raise HTTPException(409, "Project requires cleanup or reconciliation before resume")
        revisions = conn.execute(
            "SELECT knowledge_revision, planning_revision FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        retry_payload: dict[str, object] = {
            "disposition": "retry_safe",
            "source": "operator_resume",
            "interruption_policy": "operator_retry_on_resume",
            "step_id": candidate.step_id,
            "execution_id": candidate.execution_id,
            "historical_project_epoch": candidate.historical_project_epoch,
            "historical_generation": candidate.historical_generation,
            "generation": candidate.fenced_generation + 1,
            "stopped_epoch": expected_epoch,
            "knowledge_revision": revisions["knowledge_revision"],
            "planning_revision": revisions["planning_revision"],
            "resume_request_hash": request_hash,
            "resume_submission_key_sha256": submission_key_sha256,
        }
        retry_event_seq = _record_lifecycle_event(
            conn,
            project_id=project_id,
            event_type="step.reconciled",
            execution_id=candidate.execution_id,
            actor_id=actor_id,
            created_at=now,
            payload=retry_payload,
        )
        retry_authority.append({
            "event_seq": retry_event_seq,
            "execution_id": candidate.execution_id,
            "actor_id": actor_id,
            "created_at": now,
            "payload": retry_payload,
        })

    resumed = conn.execute(
        "UPDATE projects SET project_epoch = project_epoch + 1, status = 'active' "
        "WHERE id = ? AND protocol_mode = 'strict_v1' AND status = 'stopped' "
        "AND project_epoch = ?",
        (project_id, expected_epoch),
    )
    if resumed.rowcount != 1:
        raise _project_epoch_conflict()
    transition_kind = plan.interruption_policy or "manual"
    resumed_payload: dict[str, object] = {
        "previous_status": "stopped",
        "transition_kind": transition_kind,
        "stopped_epoch": expected_epoch,
        "status_request_hash": request_hash,
    }
    if plan.interruption_policy == "operator_retry_on_resume":
        resumed_payload.update({
            "interruption_policy": plan.interruption_policy,
            "auto_retry_count": len(plan.candidates),
            "retry_authority_sha256": _status_retry_authority_digest(retry_authority),
        })
    _record_lifecycle_event(
        conn,
        project_id=project_id,
        event_type="project.resumed",
        execution_id=None,
        actor_id=actor_id,
        created_at=now,
        payload=resumed_payload,
    )
    # A resumed project whose last runnable Step was retired has no
    # Decision trigger: neither step.retired nor project.resumed is a
    # relevant event. Record a continuation trigger so the operator's
    # explicit Resume actually reaches the scheduler.
    has_runnable_step = conn.execute(
        "SELECT 1 FROM steps WHERE project_id = ? AND to_fact_id IS NULL "
        "AND concluded_at IS NULL AND abandoned = 0 AND reconciliation_required = 0 "
        "AND worker IS NULL AND active_execution_id IS NULL LIMIT 1",
        (project_id,),
    ).fetchone() is not None
    has_active_goal = conn.execute(
        "SELECT 1 FROM goals WHERE project_id = ? AND status = 'active' LIMIT 1",
        (project_id,),
    ).fetchone() is not None
    if has_active_goal and not has_runnable_step:
        conn.execute(
            "UPDATE projects SET acknowledged_knowledge_revision = "
            "acknowledged_knowledge_revision - 1 "
            "WHERE id = ? AND knowledge_revision = acknowledged_knowledge_revision "
            "AND acknowledged_knowledge_revision > 0",
            (project_id,),
        )
    return len(plan.candidates)


@router.put("/projects/{project_id}/status", response_model=ProjectMeta)
def update_project_status(
    project_id: str,
    body: UpdateProjectStatusRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
    expected_project_epoch: Annotated[
        int, Header(alias="X-Rabbit-Expected-Project-Epoch", ge=0)
    ],
):
    actor_id = getattr(request.state, "actor_id", None)
    if not actor_id:
        raise HTTPException(401, "Authenticated actor required")
    path = f"/projects/{project_id}/status"
    try:
        request_hash = canonical_request_hash(
            method="PUT",
            path=path,
            body=body.model_dump(mode="json", exclude_unset=True),
            identity=None,
            expected_planning_revision=None,
            expected_project_epoch=expected_project_epoch,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    replayed = False
    with review_write_transaction(project_id) as (conn, review):
        row = check_project_mutable(conn, project_id)
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=AUTHORITY_RECEIPT_JSON_CODEC,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(
                409,
                {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
            ) from exc
        except (
            ReceiptStorageError, RecursionError, TypeError, UnicodeError,
            ValueError, json.JSONDecodeError,
        ) as exc:
            raise HTTPException(409, "Project status receipt is invalid") from exc

        if receipt is not None:
            try:
                result = ProjectMeta.model_validate(receipt.response_body, strict=True)
                metadata = receipt.response_meta
                metadata_keys = {
                    "project_epoch", "knowledge_revision", "planning_revision", "event_seq",
                }
                common_receipt_valid = (
                    receipt.scope_key == f"project:{project_id}"
                    and receipt.project_id == project_id
                    and receipt.actor_id == actor_id
                    and receipt.submission_key == submission_key
                    and receipt.request_hash == request_hash
                    and receipt.method == "PUT"
                    and receipt.path == path
                    and receipt.execution_id is None
                    and type(receipt.status_code) is int
                    and receipt.status_code == 200
                    and receipt.response_body == result.model_dump(mode="json")
                    and result.id == project_id
                    and result.status == body.status
                    and type(metadata) is dict
                    and set(metadata) == metadata_keys
                    and all(
                        type(metadata.get(field)) is int
                        and 0 <= metadata[field] <= 2**53 - 1
                        for field in metadata_keys
                    )
                    and metadata["project_epoch"] == result.project_epoch
                )
                transitioned = result.project_epoch == expected_project_epoch + 1
                no_op = (
                    result.project_epoch == expected_project_epoch
                    and row["project_epoch"] == expected_project_epoch
                    and row["status"] == body.status
                    and metadata["knowledge_revision"] <= row["knowledge_revision"]
                    and metadata["planning_revision"] <= row["planning_revision"]
                    and metadata["event_seq"] <= row["event_seq"]
                    and not _has_status_transition_commitment(
                        conn,
                        project_id=project_id,
                        target_status=body.status,
                        request_hash=request_hash,
                    )
                )
                transition_valid = False
                if common_receipt_valid and transitioned:
                    event_type = (
                        "project.stopped" if body.status == "stopped" else "project.resumed"
                    )
                    event_row = conn.execute(
                        "SELECT event_seq, type, "
                        f"{_STATUS_EVENT_TIMESTAMP_PROJECTION} "
                        "FROM events WHERE project_id = ? "
                        "AND event_seq = ? AND type = ?",
                        (project_id, metadata["event_seq"], event_type),
                    ).fetchone()
                    event = (
                        _decode_bounded_status_event(event_row)
                        if event_row is not None else None
                    )
                    payload = _strict_event_payload(event) if event is not None else None
                    expected_kind = None
                    if body.status == "stopped":
                        expected_kind = body.interruption_policy or "manual"
                    transition_valid = (
                        event is not None
                        and payload is not None
                        and _validate_project_status_transition_receipt(
                            conn,
                            project_id=project_id,
                            event=dict(event),
                            payload=payload,
                            target_status=body.status,
                            expected_previous_epoch=expected_project_epoch,
                            receipt=receipt,
                            expected_kind=expected_kind,
                        )
                    )
                if not common_receipt_valid or not (no_op or transition_valid):
                    raise ValueError("status receipt does not match its transition")
            except (KeyError, TypeError, ValueError) as exc:
                raise HTTPException(409, "Project status receipt is invalid") from exc
            replayed = True
        else:
            if row["project_epoch"] != expected_project_epoch:
                raise _project_epoch_conflict()
            if row["status"] == "completed":
                raise HTTPException(409, "Completed projects cannot change status")

            transitioned = row["status"] != body.status
            if transitioned:
                if body.status == "stopped":
                    _stop_project(
                        conn,
                        row,
                        actor_id,
                        expected_project_epoch,
                        interruption_policy=body.interruption_policy,
                        request_hash=request_hash,
                    )
                else:
                    review.prepare_fresh_work()
                    _resume_project(
                        conn,
                        row,
                        actor_id,
                        expected_project_epoch,
                        request_hash=request_hash,
                        submission_key=submission_key,
                    )
                row = get_project_or_404(conn, project_id)

            result = project_meta_from_row(row)
            metadata = {
                "project_epoch": row["project_epoch"],
                "knowledge_revision": row["knowledge_revision"],
                "planning_revision": row["planning_revision"],
                "event_seq": row["event_seq"],
            }
            response_body = result.model_dump(mode="json")
            event_type: str | None = None
            lifecycle_event: sqlite3.Row | None = None
            if transitioned:
                event_type = (
                    "project.stopped" if body.status == "stopped" else "project.resumed"
                )
                lifecycle_events = conn.execute(
                    "SELECT event_seq, type, execution_id, actor_id, created_at, payload_json "
                    "FROM events WHERE project_id = ? AND event_seq = ? AND type = ? "
                    "AND execution_id IS NULL LIMIT 2",
                    (project_id, metadata["event_seq"], event_type),
                ).fetchall()
                if len(lifecycle_events) != 1:
                    raise HTTPException(409, "Project status commitment failed")
                lifecycle_event = lifecycle_events[0]
                payload = _strict_event_payload(lifecycle_event)
                if (
                    payload is None
                    or lifecycle_event["actor_id"] != actor_id
                    or type(lifecycle_event["created_at"]) is not str
                    or payload.get("status_request_hash") != request_hash
                ):
                    raise HTTPException(409, "Project status commitment failed")
                receipt_created_at = lifecycle_event["created_at"]
            else:
                receipt_created_at = utcnow()
            try:
                record_receipt(
                    conn,
                    scope_key=f"project:{project_id}",
                    project_id=project_id,
                    actor_id=actor_id,
                    submission_key=submission_key,
                    request_hash=request_hash,
                    method="PUT",
                    path=path,
                    execution_id=None,
                    status_code=200,
                    response_body=response_body,
                    response_meta=metadata,
                    created_at=receipt_created_at,
                    json_codec=AUTHORITY_RECEIPT_JSON_CODEC,
                )
            except ReceiptJsonTooLarge as exc:
                raise HTTPException(409, {
                    "code": "STATUS_RECEIPT_TOO_LARGE",
                    "message": "Project status response exceeds the authority limit",
                }) from exc
            if transitioned:
                if event_type is None or lifecycle_event is None:
                    raise HTTPException(409, "Project status commitment failed")
                payload.update({
                    "status_submission_key_sha256": hashlib.sha256(
                        submission_key.encode("utf-8")
                    ).hexdigest(),
                    "status_receipt_sha256": receipt_authority_digest(
                        scope_key=f"project:{project_id}",
                        project_id=project_id,
                        actor_id=actor_id,
                        submission_key=submission_key,
                        request_hash=request_hash,
                        method="PUT",
                        path=path,
                        execution_id=None,
                        status_code=200,
                        response_body=response_body,
                        response_meta=metadata,
                        created_at=receipt_created_at,
                    ),
                })
                committed = conn.execute(
                    "UPDATE events SET payload_json = ? WHERE project_id = ? "
                    "AND event_seq = ? AND type = ? AND execution_id IS NULL",
                    (
                        json.dumps(
                            payload,
                            ensure_ascii=False,
                            separators=(",", ":"),
                            sort_keys=True,
                        ),
                        project_id,
                        metadata["event_seq"],
                        event_type,
                    ),
                )
                if committed.rowcount != 1:
                    raise HTTPException(409, "Project status commitment failed")

    response.headers["X-Rabbit-Project-Epoch"] = str(metadata["project_epoch"])
    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    return result


# ── Decide (was Reason) endpoints ──────────────────────────────────────

def _reject_automated_decision_overlap(conn: sqlite3.Connection, project_id: str) -> None:
    active = conn.execute(
        "SELECT 1 FROM executions WHERE project_id = ? AND kind = 'decide' "
        "AND status IN ('claimed', 'running')",
        (project_id,),
    ).fetchone()
    if active is not None:
        raise HTTPException(409, "Project has an active automated Decision")


@router.post("/projects/{project_id}/decide/claim", response_model=ProjectMeta)
def claim_project_decide(project_id: str, body: DecideClaimRequest):
    with review_write_transaction(project_id) as (conn, review):
        check_project_active(conn, project_id)
        expire_decision_executions(conn, project_id)
        expire_decide_leases(conn, project_id)
        _reject_automated_decision_overlap(conn, project_id)
        row = get_project_or_404(conn, project_id)
        current_worker = row["decide_worker"]
        if current_worker is not None and current_worker != body.worker:
            raise HTTPException(409, f"Project decide is currently claimed by {current_worker}")
        if current_worker == body.worker:
            return project_meta_from_row(row)

        review.prepare_fresh_work(claim_kind="decide")
        now = utcnow()
        issued = conn.execute(
            """
            UPDATE projects
            SET decide_worker = ?,
                decide_trigger = ?,
                decide_started_at = ?,
                decide_last_heartbeat_at = ?
            WHERE id = ?
            """,
            (body.worker, body.trigger, now, now, project_id),
        )
        if issued.rowcount != 1:
            raise HTTPException(409, "Compatibility Decide claim was not written")
        updated = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        return project_meta_from_row(updated)


@router.post("/projects/{project_id}/decide/heartbeat", response_model=ProjectMeta)
def heartbeat_project_decide(project_id: str, body: HeartbeatRequest):
    with review_write_transaction(project_id) as (conn, review):
        check_project_active(conn, project_id)
        expire_decision_executions(conn, project_id)
        expire_decide_leases(conn, project_id)
        _reject_automated_decision_overlap(conn, project_id)
        row = get_project_or_404(conn, project_id)
        current_worker = row["decide_worker"]
        if current_worker is None:
            raise HTTPException(409, "Project decide is not currently claimed")
        if current_worker != body.worker:
            raise HTTPException(409, f"Project decide is currently claimed by {current_worker}")

        review.prepare_fresh_work()
        now = utcnow()
        conn.execute(
            "UPDATE projects SET decide_last_heartbeat_at = ? WHERE id = ?",
            (now, project_id),
        )
        updated = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        return project_meta_from_row(updated)


@router.post("/projects/{project_id}/decide/release", response_model=ProjectMeta)
def release_project_decide(project_id: str, body: HeartbeatRequest):
    with get_conn() as conn:
        check_project_active(conn, project_id)
        expire_decision_executions(conn, project_id)
        expire_decide_leases(conn, project_id)
        _reject_automated_decision_overlap(conn, project_id)
        row = get_project_or_404(conn, project_id)
        current_worker = row["decide_worker"]
        if current_worker is None:
            return project_meta_from_row(row)
        if current_worker != body.worker:
            raise HTTPException(409, f"Project decide is currently claimed by {current_worker}")

        clear_project_decide(conn, project_id)
        updated = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        return project_meta_from_row(updated)


# ── Backward-compat: reason endpoints ──────────────────────────────────

@router.post("/projects/{project_id}/reason/claim", response_model=ProjectMeta)
def claim_project_reason(project_id: str, body: DecideClaimRequest):
    return claim_project_decide(project_id, body)


@router.post("/projects/{project_id}/reason/heartbeat", response_model=ProjectMeta)
def heartbeat_project_reason(project_id: str, body: HeartbeatRequest):
    return heartbeat_project_decide(project_id, body)


@router.post("/projects/{project_id}/reason/release", response_model=ProjectMeta)
def release_project_reason(project_id: str, body: HeartbeatRequest):
    return release_project_decide(project_id, body)


# ── Complete / Reopen ──────────────────────────────────────────────────

@router.post("/projects/{project_id}/complete", response_model=Goal)
def complete_project(
    project_id: str, body: CompleteRequest, request: Request
):
    """Legacy endpoint backed by real Goal completion, without a synthetic Step."""
    actor_id = require_authenticated_actor(request)
    with review_write_transaction(project_id) as (conn, review):
        check_project_active(conn, project_id)
        expire_decide_leases(conn, project_id)
        validate_facts_exist(conn, project_id, body.from_)

        # Find the first active top-level goal
        goal = conn.execute(
            "SELECT * FROM goals WHERE project_id = ? AND status = 'active' AND parent_goal_id IS NULL "
            "ORDER BY priority, created_at LIMIT 1",
            (project_id,),
        ).fetchone()
        if goal is None:
            raise HTTPException(409, "No active goal to complete")

        review.prepare_fresh_work()
        now = utcnow()
        completed_goal = conn.execute(
            "UPDATE goals SET status = 'completed', completed_at = ?, completion_description = ?, completed_by = ? "
            "WHERE id = ? AND project_id = ? AND status = 'active'",
            (now, body.description, body.worker, goal["id"], project_id),
        )
        if completed_goal.rowcount != 1:
            raise HTTPException(409, "Goal changed concurrently")

        for fid in body.from_:
            conn.execute(
                "INSERT INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, ?)",
                (goal["id"], project_id, fid),
            )

        if check_all_top_goals_completed(conn, project_id):
            finish_project(conn, project_id=project_id, actor_id=actor_id, now=now)
        record_planning_change(
            conn,
            project_id,
            "goal.completed",
            actor_id,
            {
                "action": "complete",
                "goal_id": goal["id"],
                "source_facts": bounded_id_metadata(body.from_),
            },
            created_at=now,
        )

        updated_goal = conn.execute(
            "SELECT * FROM goals WHERE id = ? AND project_id = ?",
            (goal["id"], project_id),
        ).fetchone()
        return goal_to_model(conn, updated_goal, project_id)


@router.post("/projects/{project_id}/reopen", response_model=ReopenResponse)
def reopen_project(project_id: str, body: ReopenRequest, request: Request):
    actor_id = require_authenticated_actor(request)
    with review_write_transaction(project_id) as (conn, review):
        expire_decide_leases(conn, project_id)
        project = check_project_completed(conn, project_id)
        _require_project_execution_cleanup(conn, project)
        review.prepare_fresh_work()

        now = utcnow()
        fact_id = next_fact_id(conn, project_id)
        step_id = next_step_id(conn, project_id)

        # Reset all completed goals to active
        completed_goals = conn.execute(
            "SELECT * FROM goals WHERE project_id = ? AND status = 'completed'",
            (project_id,),
        ).fetchall()
        source_rows = conn.execute(
            "SELECT DISTINCT fact_id FROM goal_sources WHERE project_id = ? ORDER BY rowid",
            (project_id,),
        ).fetchall()
        reopen_sources = [row["fact_id"] for row in source_rows] or ["origin"]
        for g in completed_goals:
            conn.execute(
                "UPDATE goals SET status = 'active', completed_at = NULL, completion_description = NULL, "
                "completed_by = NULL WHERE id = ? AND project_id = ?",
                (g["id"], project_id),
            )
            conn.execute(
                "DELETE FROM goal_sources WHERE goal_id = ? AND project_id = ?",
                (g["id"], project_id),
            )

        # Create fact recording the reopen
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, ?, ?, 'observation', ?)",
            (fact_id, project_id, body.description, now),
        )
        conn.execute(
            "INSERT INTO steps (id, project_id, to_fact_id, description, goal_id, priority, "
            "creator, worker, last_heartbeat_at, created_at, concluded_at, abandoned) "
            "VALUES (?, ?, ?, ?, NULL, 0, ?, ?, ?, ?, ?, 0)",
            (step_id, project_id, fact_id, "external_feedback", body.creator, body.creator, now, now, now),
        )
        for source_id in reopen_sources:
            conn.execute(
                "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, ?)",
                (step_id, project_id, source_id),
            )

        clear_project_decide(conn, project_id)
        reopened = conn.execute(
            "UPDATE projects SET status = 'active', project_epoch = project_epoch + 1 "
            "WHERE id = ? AND status = 'completed'",
            (project_id,),
        )
        if reopened.rowcount != 1:
            raise HTTPException(409, "Project status changed concurrently")
        record_planning_change(
            conn,
            project_id,
            "project.reopened",
            actor_id,
            {
                "action": "reopen",
                "fact_id": fact_id,
                "goals": bounded_id_metadata(goal["id"] for goal in completed_goals),
                "step_id": step_id,
            },
            increment_knowledge=True,
        )

        updated_project = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        updated_step = conn.execute(
            "SELECT * FROM steps WHERE id = ? AND project_id = ?",
            (step_id, project_id),
        ).fetchone()
        assert updated_project is not None
        assert updated_step is not None

        first_goal = completed_goals[0] if completed_goals else None
        return ReopenResponse(
            project=project_meta_from_row(updated_project),
            fact=fact_to_model(conn, conn.execute(
                "SELECT * FROM facts WHERE project_id = ? AND id = ?", (project_id, fact_id)
            ).fetchone()),
            step=step_to_model(conn, updated_step, project_id),
            goal=Goal(
                id=first_goal["id"], description=first_goal["description"],
                parent_goal_id=first_goal["parent_goal_id"], status="active",
                priority=first_goal["priority"], created_at=first_goal["created_at"],
                completed_at=None,
            ) if first_goal else None,
        )
