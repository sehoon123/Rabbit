from __future__ import annotations

import json
import logging
import uuid

from fastapi import APIRouter, HTTPException, Request, Response

from cairn.server import db
from cairn.server.executions import get_execution
from cairn.server.models import (
    CreateStepRequest, Fact, FinishStepRequest, PublishFactRequest, ReleaseStepRequest, Step,
    UpdateStepRequest, WorkerRequest, fact_kind_for_test_result,
)
from cairn.server.routers.projects import execution_headers
from cairn.server.services import (
    active_project, fact_model, lease_expired, lease_time, next_id,
    require_fact_ids, step_model, utcnow,
)

router = APIRouter()
LOG = logging.getLogger(__name__)


def _step(conn, project_id: str, step_id: str):
    row = conn.execute("SELECT * FROM steps WHERE project_id=? AND id=?", (project_id, step_id)).fetchone()
    if row is None:
        raise HTTPException(404, "Step not found")
    return row


def _identity(request: Request) -> tuple[str, int]:
    execution_id = request.headers.get("X-Rabbit-Execution-Id")
    generation = request.headers.get("X-Rabbit-Generation")
    if not execution_id or not generation or not generation.isdigit():
        raise HTTPException(409, "Execution identity required")
    return execution_id, int(generation)


@router.post("/projects/{project_id}/steps", response_model=Step, status_code=201)
def create_step(project_id: str, body: CreateStepRequest):
    with db.get_conn() as conn:
        active_project(conn, project_id)
        require_fact_ids(conn, project_id, body.from_)
        if body.goal_id:
            goal = conn.execute(
                "SELECT status FROM goals WHERE project_id=? AND id=?", (project_id, body.goal_id)
            ).fetchone()
            if goal is None:
                raise HTTPException(404, "Goal not found")
            if goal["status"] != "active":
                raise HTTPException(409, "Goal is completed")
        step_id = next_id(conn, project_id, "step", "s")
        conn.execute(
            "INSERT INTO steps(id,project_id,goal_id,description,priority,creator,created_at) VALUES(?,?,?,?,?,?,?)",
            (step_id, project_id, body.goal_id, body.description.strip(), body.priority, body.creator, utcnow()),
        )
        conn.executemany(
            "INSERT INTO step_sources(project_id,step_id,fact_id) VALUES(?,?,?)",
            [(project_id, step_id, fact_id) for fact_id in body.from_],
        )
        return step_model(conn, _step(conn, project_id, step_id))


@router.patch("/projects/{project_id}/steps/{step_id}", response_model=Step)
def update_step(project_id: str, step_id: str, body: UpdateStepRequest):
    with db.get_conn() as conn:
        active_project(conn, project_id)
        row = _step(conn, project_id, step_id)
        fields = body.model_dump(exclude_unset=True)
        if not fields:
            return step_model(conn, row)
        if fields.get("abandoned") == 1 and row["concluded_at"]:
            return step_model(conn, row)
        if fields.get("failure_count") == 0:
            # Resetting the counter revives automatic dispatch, so drop the stale
            # reason with it; otherwise the step reads as failed at count zero.
            fields["failure_reason"] = None
        assignments = ",".join(f"{name}=?" for name in fields)
        values = [int(value) if name == "abandoned" else value for name, value in fields.items()]
        conn.execute(f"UPDATE steps SET {assignments} WHERE project_id=? AND id=?", (*values, project_id, step_id))
        return step_model(conn, _step(conn, project_id, step_id))


@router.post("/projects/{project_id}/steps/{step_id}/claim", response_model=Step)
def claim_step(project_id: str, step_id: str, body: WorkerRequest, response: Response):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        now = utcnow()
        active_project(conn, project_id)
        row = _step(conn, project_id, step_id)
        if row["concluded_at"] or row["abandoned"]:
            raise HTTPException(409, "Step is not open")
        if row["goal_id"]:
            goal = conn.execute(
                "SELECT status FROM goals WHERE project_id=? AND id=?", (project_id, row["goal_id"])
            ).fetchone()
            if goal is None or goal["status"] != "active":
                raise HTTPException(409, "Step goal is not active")
        active = conn.execute(
            "SELECT * FROM executions WHERE project_id=? AND step_id=? AND status IN ('claimed','running')",
            (project_id, step_id),
        ).fetchone()
        if active and lease_expired(active["lease_expires_at"], now):
            conn.execute(
                "UPDATE executions SET status='expired',finished_at=? WHERE id=?", (now, active["id"])
            )
            conn.execute(
                "UPDATE steps SET worker=NULL,last_heartbeat_at=NULL WHERE project_id=? AND id=?",
                (project_id, step_id),
            )
            row = _step(conn, project_id, step_id)
            active = None
        if row["worker"] and row["worker"] != body.worker:
            raise HTTPException(409, "Step is already claimed")
        if active:
            if active["worker"] != body.worker:
                raise HTTPException(409, "Step is already claimed")
            execution_row = active
        else:
            generation = conn.execute(
                "SELECT COALESCE(MAX(generation),0)+1 FROM executions WHERE project_id=? AND step_id=?",
                (project_id, step_id),
            ).fetchone()[0]
            execution_id = str(uuid.uuid4())
            conn.execute(
                "INSERT INTO executions(id,project_id,step_id,kind,status,worker,generation,created_at,lease_expires_at) "
                "VALUES(?,?,?,'execute','claimed',?,?,?,?)",
                (execution_id, project_id, step_id, body.worker, generation, now, lease_time()),
            )
            execution_row = conn.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
        claimed = conn.execute(
            "UPDATE steps SET worker=?,last_heartbeat_at=? "
            "WHERE project_id=? AND id=? AND abandoned=0 AND concluded_at IS NULL",
            (body.worker, now, project_id, step_id),
        )
        if claimed.rowcount != 1:
            raise HTTPException(409, "Step is not open")
        response.headers.update(execution_headers(execution_row))
        return step_model(conn, _step(conn, project_id, step_id))


def _refresh_execution_lease(conn, execution_id: str, now: str):
    updated = conn.execute(
        "UPDATE executions SET status='running',started_at=COALESCE(started_at,?),lease_expires_at=? "
        "WHERE id=? AND status IN ('claimed','running')",
        (now, lease_time(), execution_id),
    )
    if updated.rowcount != 1:
        raise HTTPException(409, "Execution identity is stale")


@router.post("/projects/{project_id}/steps/{step_id}/heartbeat", response_model=Step)
def heartbeat_step(project_id: str, step_id: str, body: WorkerRequest, request: Request, response: Response):
    execution_id, generation = _identity(request)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = get_execution(conn, project_id, step_id, execution_id)
        if row["generation"] != generation or row["worker"] != body.worker or row["status"] not in {"claimed", "running"}:
            raise HTTPException(409, "Execution identity is stale")
        now = utcnow()
        _refresh_execution_lease(conn, execution_id, now)
        conn.execute(
            "UPDATE steps SET last_heartbeat_at=? WHERE project_id=? AND id=?", (now, project_id, step_id)
        )
        updated = conn.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
        response.headers.update(execution_headers(updated))
        return step_model(conn, _step(conn, project_id, step_id))


@router.post("/projects/{project_id}/steps/{step_id}/release", response_model=Step)
def release_step(project_id: str, step_id: str, body: ReleaseStepRequest, request: Request):
    execution_id, generation = _identity(request)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = get_execution(conn, project_id, step_id, execution_id)
        now = utcnow()
        if (
            row["generation"] != generation
            or row["worker"] != body.worker
            or row["status"] not in {"claimed", "running"}
            or lease_expired(row["lease_expires_at"], now)
        ):
            raise HTTPException(409, "Execution identity is stale")
        status = "failed" if body.failure_reason else "cancelled"
        conn.execute(
            "UPDATE executions SET status=?,finished_at=? WHERE id=?",
            (status, now, execution_id),
        )
        if body.failure_reason:
            conn.execute(
                "UPDATE steps SET failure_count=COALESCE(failure_count,0)+1,failure_reason=?,"
                "worker=NULL,last_heartbeat_at=NULL WHERE project_id=? AND id=?",
                (body.failure_reason, project_id, step_id),
            )
        else:
            conn.execute(
                "UPDATE steps SET worker=NULL,last_heartbeat_at=NULL WHERE project_id=? AND id=?",
                (project_id, step_id),
            )
        return step_model(conn, _step(conn, project_id, step_id))


@router.post("/projects/{project_id}/steps/{step_id}/facts", response_model=Fact, status_code=201)
def publish_fact(project_id: str, step_id: str, body: PublishFactRequest, request: Request):
    execution_id, generation = _identity(request)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = get_execution(conn, project_id, step_id, execution_id)
        if row["generation"] != generation or row["status"] not in {"claimed", "running"}:
            raise HTTPException(409, "Execution identity is stale")
        require_fact_ids(conn, project_id, body.source_fact_ids)
        for artifact_id in body.artifact_ids:
            artifact = conn.execute(
                "SELECT execution_id FROM artifacts WHERE id=? AND project_id=?", (artifact_id, project_id)
            ).fetchone()
            if artifact is None or artifact["execution_id"] != execution_id:
                raise HTTPException(409, "Artifact is not owned by this execution")
        if body.test:
            require_fact_ids(conn, project_id, body.test.condition_fact_ids)
        fact_id = next_id(conn, project_id, "fact", "f")
        kind = fact_kind_for_test_result(body.test_result) if body.test_result else body.kind
        conn.execute(
            "INSERT INTO facts("
            "id,project_id,description,producer_step_id,producer_execution_id,kind,created_at,"
            "test_result,test_key,test_question,test_method,test_condition_fact_ids"
            ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                fact_id, project_id, body.description, step_id, execution_id, kind, utcnow(),
                body.test_result, body.test.key if body.test else None,
                body.test.question if body.test else None, body.test.method if body.test else None,
                json.dumps(body.test.condition_fact_ids, ensure_ascii=False) if body.test else None,
            ),
        )
        conn.executemany(
            "INSERT INTO fact_sources(project_id,fact_id,source_fact_id) VALUES(?,?,?)",
            [(project_id, fact_id, source) for source in body.source_fact_ids],
        )
        conn.executemany(
            "INSERT INTO fact_artifacts(project_id,fact_id,artifact_id) VALUES(?,?,?)",
            [(project_id, fact_id, artifact) for artifact in body.artifact_ids],
        )
        inserted = conn.execute(
            "SELECT * FROM facts WHERE project_id=? AND id=?", (project_id, fact_id)
        ).fetchone()
        return fact_model(conn, inserted)


@router.post("/projects/{project_id}/steps/{step_id}/finish", response_model=Step)
def finish_step(project_id: str, step_id: str, body: FinishStepRequest, request: Request, response: Response):
    execution_id, generation = _identity(request)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = get_execution(conn, project_id, step_id, execution_id)
        if row["generation"] != generation or row["status"] not in {"claimed", "running"}:
            raise HTTPException(409, "Execution identity is stale")
        fact = conn.execute(
            "SELECT producer_execution_id FROM facts WHERE project_id=? AND id=?", (project_id, body.outcome_fact_id)
        ).fetchone()
        if fact is None or fact["producer_execution_id"] != execution_id:
            raise HTTPException(409, "Outcome Fact is not owned by this execution")
        now = utcnow()
        current_step = _step(conn, project_id, step_id)
        if current_step["abandoned"]:
            conn.execute("UPDATE executions SET status='succeeded',finished_at=? WHERE id=?", (now, execution_id))
            revisions = dict(conn.execute(
                "SELECT knowledge_revision,planning_revision,event_seq FROM projects WHERE id=?", (project_id,)
            ).fetchone())
            updated_execution = conn.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
            response.headers.update(execution_headers(updated_execution, revisions=revisions))
            return step_model(conn, current_step)
        conn.execute(
            "UPDATE steps SET to_fact_id=?,concluded_at=?,last_heartbeat_at=? WHERE project_id=? AND id=?",
            (body.outcome_fact_id, now, now, project_id, step_id),
        )
        conn.execute("UPDATE executions SET status='succeeded',finished_at=? WHERE id=?", (now, execution_id))
        conn.execute(
            "UPDATE projects SET knowledge_revision=knowledge_revision+1,planning_revision=planning_revision+1,event_seq=event_seq+1 WHERE id=?",
            (project_id,),
        )
        revisions = dict(conn.execute(
            "SELECT knowledge_revision,planning_revision,event_seq FROM projects WHERE id=?", (project_id,)
        ).fetchone())
        updated_execution = conn.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
        response.headers.update(execution_headers(updated_execution, revisions=revisions))
        return step_model(conn, _step(conn, project_id, step_id))


@router.post("/projects/{project_id}/steps/{step_id}/conclude", response_model=Step)
def conclude_step(project_id: str, step_id: str, body: dict, request: Request, response: Response):
    description = body.get("description")
    if not isinstance(description, str) or not description.strip():
        raise HTTPException(422, "description is required")
    execution_id, _ = _identity(request)
    fact = publish_fact(
        project_id, step_id,
        PublishFactRequest(description=description, kind="observation", source_fact_ids=[], artifact_ids=[]),
        request,
    )
    return finish_step(project_id, step_id, FinishStepRequest(outcome_fact_id=fact.id), request, response)


@router.post("/executions/expire-stale")
def expire_stale_executions():
    """Expire executions whose lease has passed and free their steps.

    Called by the dispatcher every interval. Without this, a dead worker
    process leaves its claim active indefinitely because lease expiry is
    only checked when a NEW claim attempt arrives.
    """
    from cairn.server.services import lease_expired, utcnow
    now = utcnow()
    expired_count = 0
    with db.get_conn() as conn:
        stale = conn.execute(
            "SELECT id, project_id, step_id FROM executions "
            "WHERE status IN ('claimed', 'running')"
        ).fetchall()
        for row in stale:
            full = conn.execute(
                "SELECT lease_expires_at FROM executions WHERE id=?", (row["id"],)
            ).fetchone()
            if full and lease_expired(full["lease_expires_at"], now):
                conn.execute(
                    "UPDATE executions SET status='expired', finished_at=? WHERE id=?",
                    (now, row["id"]),
                )
                if row["step_id"]:
                    conn.execute(
                        "UPDATE steps SET worker=NULL WHERE project_id=? AND id=?",
                        (row["project_id"], row["step_id"]),
                    )
                LOG.info(
                    "expired stale execution lease execution_id=%s project=%s step=%s",
                    row["id"], row["project_id"], row["step_id"],
                )
                expired_count += 1
    return {"expired": expired_count}
