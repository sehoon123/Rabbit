from __future__ import annotations

import uuid

import yaml
from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from cairn.server import db
from cairn.server.models import (
    CommitDecideRequest,
    CreateProjectRequest,
    DecideClaimRequest,
    ProjectDetail,
    ProjectMeta,
    ProjectSummary,
    ReleaseDecideRequest,
)
from cairn.server.services import (
    active_project,
    build_project,
    get_project,
    lease_expired,
    lease_time,
    next_id,
    project_meta,
    require_fact_ids,
    utcnow,
)

router = APIRouter()


def execution_headers(row, *, revisions: dict[str, int] | None = None) -> dict[str, str]:
    headers = {
        "X-Rabbit-Execution-Id": row["id"],
        "X-Rabbit-Project-Epoch": "0",
        "X-Rabbit-Generation": str(row["generation"]),
        "X-Rabbit-Lease-Expires-At": row["lease_expires_at"],
        "X-Rabbit-Receipt-Replayed": "false",
    }
    if revisions:
        headers |= {
            "X-Rabbit-Knowledge-Revision": str(revisions["knowledge_revision"]),
            "X-Rabbit-Planning-Revision": str(revisions["planning_revision"]),
            "X-Rabbit-Event-Seq": str(revisions["event_seq"]),
        }
    if row["snapshot_sha256"]:
        headers["X-Rabbit-Snapshot-SHA256"] = row["snapshot_sha256"]
    return headers


@router.get("/projects", response_model=list[ProjectSummary])
def list_projects():
    with db.get_conn() as conn:
        rows = conn.execute("SELECT * FROM projects ORDER BY created_at,id").fetchall()
        result = []
        for row in rows:
            counts = conn.execute(
                "SELECT (SELECT count(*) FROM facts WHERE project_id=?),"
                "(SELECT count(*) FROM steps WHERE project_id=?),"
                "(SELECT count(*) FROM steps WHERE project_id=? AND concluded_at IS NULL AND worker IS NOT NULL AND abandoned=0),"
                "(SELECT count(*) FROM steps WHERE project_id=? AND concluded_at IS NULL AND worker IS NULL AND abandoned=0 "
                "AND (goal_id IS NULL OR EXISTS (SELECT 1 FROM goals g WHERE g.project_id=steps.project_id AND g.id=steps.goal_id AND g.status='active'))),"
                "(SELECT count(*) FROM goals WHERE project_id=?),"
                "(SELECT count(*) FROM findings WHERE project_id=?),"
                "(SELECT count(*) FROM hints WHERE project_id=?)",
                (row["id"],) * 7,
            ).fetchone()
            meta = project_meta(row).model_dump()
            result.append(ProjectSummary(
                **meta, fact_count=counts[0], step_count=counts[1], working_step_count=counts[2],
                unclaimed_step_count=counts[3], goal_count=counts[4], finding_count=counts[5],
                hint_count=counts[6],
                knowledge_revision=row["knowledge_revision"], planning_revision=row["planning_revision"],
                event_seq=row["event_seq"], decide_generation=row["decide_generation"],
            ))
        return result


@router.post("/projects", response_model=ProjectDetail, status_code=201)
def create_project(body: CreateProjectRequest):
    if not body.title.strip() or not body.origin.strip() or not body.goal.strip():
        raise HTTPException(422, "title, origin, and goal are required")
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE counters SET value=value+1 WHERE name='project'")
        project_id = f"proj_{conn.execute('SELECT value FROM counters WHERE name=\'project\'').fetchone()[0]:03d}"
        conn.execute(
            "INSERT INTO projects(id,title,mode,bootstrap_enabled,created_at) VALUES(?,?,?,?,?)",
            (project_id, body.title.strip(), body.mode, body.bootstrap_enabled, now),
        )
        conn.execute(
            "INSERT INTO facts(id,project_id,description,kind,created_at) VALUES('origin',?,?, 'observation',?)",
            (project_id, body.origin.strip(), now),
        )
        conn.execute(
            "INSERT INTO goals(id,project_id,description,created_at) VALUES('g001',?,?,?)",
            (project_id, body.goal.strip(), now),
        )
        conn.execute("INSERT INTO scoped_counters VALUES(?, 'goal', 1)", (project_id,))
        for raw_hint in body.hints:
            if isinstance(raw_hint, str):
                content = raw_hint.strip()
                creator = "Human"
            else:
                content = raw_hint.content.strip()
                creator = (raw_hint.creator or "").strip() or "Human"
            if not content:
                continue
            hint_id = next_id(conn, project_id, "hint", "h")
            conn.execute(
                "INSERT INTO hints(id,project_id,content,creator,created_at) VALUES(?,?,?,?,?)",
                (hint_id, project_id, content, creator, now),
            )
        return build_project(conn, project_id)


@router.get("/projects/{project_id}", response_model=ProjectDetail)
def read_project(project_id: str):
    with db.get_conn() as conn:
        return build_project(conn, project_id)


@router.delete("/projects/{project_id}", status_code=204)
def delete_project(project_id: str):
    with db.get_conn() as conn:
        get_project(conn, project_id)
        conn.execute("DELETE FROM projects WHERE id=?", (project_id,))


@router.put("/projects/{project_id}/status", response_model=ProjectMeta)
def set_status(project_id: str, status: str):
    if status not in {"active", "stopped", "completed"}:
        raise HTTPException(422, "Invalid status")
    with db.get_conn() as conn:
        get_project(conn, project_id)
        conn.execute("UPDATE projects SET status=? WHERE id=?", (status, project_id))
        return project_meta(get_project(conn, project_id))


def _claim_decision(project_id: str, body: DecideClaimRequest, response: Response):
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        project = get_project(conn, project_id)
        if project["status"] != "active":
            raise HTTPException(403, f"Project is {project['status']}")
        active_rows = conn.execute(
            "SELECT * FROM executions WHERE project_id=? AND kind='decide' AND status IN ('claimed','running')",
            (project_id,),
        ).fetchall()
        expired_any = False
        live_active = None
        for row in active_rows:
            if lease_expired(row["lease_expires_at"], now):
                conn.execute(
                    "UPDATE executions SET status='expired',finished_at=? "
                    "WHERE id=? AND status IN ('claimed','running')",
                    (now, row["id"]),
                )
                expired_any = True
            else:
                live_active = row
        if expired_any and live_active is None:
            conn.execute(
                "UPDATE projects SET decide_worker=NULL,decide_trigger=NULL,decide_started_at=NULL,"
                "decide_last_heartbeat_at=NULL WHERE id=?",
                (project_id,),
            )
            project = get_project(conn, project_id)
        if live_active is not None:
            raise HTTPException(409, "Decision already claimed")
        generation = project["decide_generation"] + 1
        event_seq = project["event_seq"] + 1
        conn.execute(
            "UPDATE projects SET decide_worker=?,decide_trigger=?,decide_started_at=?,"
            "decide_last_heartbeat_at=?,decide_generation=?,event_seq=? WHERE id=?",
            (body.worker, body.trigger, now, now, generation, event_seq, project_id),
        )
        execution_id = str(uuid.uuid4())
        expires = lease_time()
        conn.execute(
            "INSERT INTO executions(id,project_id,kind,status,worker,generation,created_at,started_at,lease_expires_at,input_snapshot,snapshot_sha256) "
            "VALUES(?,?,'decide','running',?,?,?,?,?,NULL,NULL)",
            (execution_id, project_id, body.worker, generation, now, now, expires),
        )
        execution = conn.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
        revisions = dict(conn.execute(
            "SELECT knowledge_revision,planning_revision,event_seq FROM projects WHERE id=?", (project_id,)
        ).fetchone())
        response.headers.update(execution_headers(execution, revisions=revisions))
        return project_meta(get_project(conn, project_id))


@router.post("/projects/{project_id}/decisions/claim", response_model=ProjectMeta)
def claim_decision(project_id: str, body: DecideClaimRequest, response: Response):
    return _claim_decision(project_id, body, response)


@router.get("/projects/{project_id}/decisions/{execution_id}/snapshot")
def decision_snapshot(project_id: str, execution_id: str):
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT input_snapshot FROM executions WHERE id=? AND project_id=? AND kind='decide'",
            (execution_id, project_id),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "Decision not found")
        if row[0] is not None:
            return Response(content=row[0], media_type="application/json")
        payload = build_project(conn, project_id).model_dump_json(by_alias=True)
        return Response(content=payload, media_type="application/json")


@router.post("/projects/{project_id}/decide/claim", response_model=ProjectMeta)
def claim_decide(project_id: str, body: DecideClaimRequest, response: Response):
    return _claim_decision(project_id, body, response)


@router.post("/projects/{project_id}/decide/heartbeat", response_model=ProjectMeta)
def heartbeat_decide(project_id: str, request: Request, response: Response):
    execution_id = request.headers.get("X-Rabbit-Execution-Id")
    generation = request.headers.get("X-Rabbit-Generation")
    if not execution_id or not generation or not (generation.isascii() and generation.isdigit()):
        raise HTTPException(409, "Execution identity required")
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        project = conn.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        if project is None or project["status"] != "active":
            raise HTTPException(409, "Project is not active")
        execution = conn.execute(
            "SELECT * FROM executions WHERE id=? AND project_id=? AND kind='decide'",
            (execution_id, project_id),
        ).fetchone()
        now = utcnow()
        if (
            execution is None
            or execution["generation"] != int(generation)
            or project["decide_generation"] != int(generation)
            or execution["status"] not in {"claimed", "running"}
            or project["decide_worker"] != execution["worker"]
        ):
            raise HTTPException(409, "Decision identity is stale")
        updated_execution = conn.execute(
            "UPDATE executions SET status='running',started_at=COALESCE(started_at,?),"
            "lease_expires_at=? WHERE id=? AND status IN ('claimed','running')",
            (now, lease_time(), execution_id),
        )
        if updated_execution.rowcount != 1:
            raise HTTPException(409, "Decision identity is stale")
        conn.execute(
            "UPDATE projects SET decide_last_heartbeat_at=? WHERE id=?", (now, project_id)
        )
        updated = conn.execute(
            "SELECT * FROM executions WHERE id=?", (execution_id,)
        ).fetchone()
        revisions = dict(conn.execute(
            "SELECT knowledge_revision,planning_revision,event_seq FROM projects WHERE id=?",
            (project_id,),
        ).fetchone())
        response.headers.update(execution_headers(updated, revisions=revisions))
        return project_meta(get_project(conn, project_id))


def _parse_commit_priority(value: object, default: int = 0) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise HTTPException(422, "priority must be an integer")
    return value


@router.post("/projects/{project_id}/decide/commit")
def commit_decide(project_id: str, body: CommitDecideRequest, request: Request):
    """Atomically apply a Decide batch (steps, step_updates, sub_goals) in one transaction."""
    execution_id = request.headers.get("X-Rabbit-Execution-Id")
    generation = request.headers.get("X-Rabbit-Generation")
    now = utcnow()
    created_steps: list[str] = []
    created_goals: list[str] = []
    skipped_abandons: list[str] = []
    deleted_goal_ids = {
        item.get("id")
        for item in body.sub_goals
        if item.get("action") == "delete" and isinstance(item.get("id"), str) and item.get("id")
    }
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        project = active_project(conn, project_id)
        if execution_id is not None or generation is not None:
            if not execution_id or not generation or not (generation.isascii() and generation.isdigit()):
                raise HTTPException(409, "Decision identity is stale")
            gen_int = int(generation)
            execution = conn.execute(
                "SELECT * FROM executions WHERE id=? AND project_id=? AND kind='decide'",
                (execution_id, project_id),
            ).fetchone()
            if (
                execution is None
                or execution["generation"] != gen_int
                or project["decide_generation"] != gen_int
                or execution["worker"] != body.worker
                or execution["status"] not in {"claimed", "running"}
                or lease_expired(execution["lease_expires_at"], now)
            ):
                raise HTTPException(409, "Decision identity is stale")

        for item in body.steps:
            raw_desc = item.get("description")
            desc = raw_desc.strip() if isinstance(raw_desc, str) else ""
            from_ids = item.get("from")
            if (
                not desc
                or not isinstance(from_ids, list)
                or not from_ids
                or not all(isinstance(fid, str) and fid.strip() for fid in from_ids)
            ):
                raise HTTPException(422, "Invalid step in commit batch")
            from_ids = [fid.strip() for fid in from_ids]
            require_fact_ids(conn, project_id, from_ids)
            goal_id = item.get("goal_id")
            if goal_id is not None:
                if not isinstance(goal_id, str) or not goal_id.strip():
                    raise HTTPException(422, "goal_id must be a string")
                goal = conn.execute(
                    "SELECT status FROM goals WHERE project_id=? AND id=?", (project_id, goal_id)
                ).fetchone()
                if goal is None:
                    raise HTTPException(404, f"Goal {goal_id} not found")
                if goal["status"] != "active":
                    raise HTTPException(409, f"Goal {goal_id} is completed")
            priority = _parse_commit_priority(item.get("priority"), 0)
            step_id = next_id(conn, project_id, "step", "s")
            conn.execute(
                "INSERT INTO steps(id,project_id,goal_id,description,priority,creator,created_at) VALUES(?,?,?,?,?,?,?)",
                (step_id, project_id, goal_id, desc, priority, body.worker, now),
            )
            conn.executemany(
                "INSERT INTO step_sources(project_id,step_id,fact_id) VALUES(?,?,?)",
                [(project_id, step_id, fact_id) for fact_id in from_ids],
            )
            created_steps.append(step_id)

        for item in body.step_updates:
            step_id = item.get("id")
            if not isinstance(step_id, str) or not step_id.strip():
                raise HTTPException(422, "step id must be a string")
            row = conn.execute(
                "SELECT * FROM steps WHERE project_id=? AND id=?", (project_id, step_id)
            ).fetchone()
            if row is None:
                raise HTTPException(404, f"Step {step_id} not found")
            if item.get("action") == "abandon":
                if not row["concluded_at"]:
                    # Enforce the healthy in-flight guard atomically against current
                    # state (not Decide's stale snapshot): a worker that claimed the
                    # Step after Decide's snapshot must not be cancelled mid-flight.
                    guard_sql = "worker IS NULL OR COALESCE(failure_count, 0) >= 2"
                    guard_params: list[object] = []
                    if deleted_goal_ids:
                        placeholders = ",".join("?" for _ in deleted_goal_ids)
                        guard_sql += f" OR goal_id IN ({placeholders})"
                        guard_params.extend(sorted(deleted_goal_ids))
                    cursor = conn.execute(
                        "UPDATE steps SET abandoned=1 "
                        "WHERE project_id=? AND id=? AND abandoned=0 AND concluded_at IS NULL "
                        f"AND ({guard_sql})",
                        (project_id, step_id, *guard_params),
                    )
                    if cursor.rowcount == 0:
                        healthy_worker = (
                            row["worker"] is not None
                            and not row["abandoned"]
                            and (row["failure_count"] or 0) < 2
                            and row["goal_id"] not in deleted_goal_ids
                        )
                        if healthy_worker:
                            skipped_abandons.append(step_id)
            elif "priority" in item:
                conn.execute(
                    "UPDATE steps SET priority=? WHERE project_id=? AND id=?",
                    (_parse_commit_priority(item.get("priority")), project_id, step_id),
                )

        for item in body.sub_goals:
            action = item.get("action")
            if action == "delete":
                goal_id = item.get("id")
                if not isinstance(goal_id, str) or not goal_id.strip():
                    raise HTTPException(422, "goal id must be a string")
                row = conn.execute(
                    "SELECT * FROM goals WHERE project_id=? AND id=?", (project_id, goal_id)
                ).fetchone()
                if row is None:
                    raise HTTPException(404, f"Goal {goal_id} not found")
                if row["parent_goal_id"] is None:
                    raise HTTPException(409, "Root goal cannot be deleted")
                remaining_active = conn.execute(
                    "SELECT 1 FROM goals WHERE project_id=? AND status='active' AND id!=? LIMIT 1",
                    (project_id, goal_id),
                ).fetchone()
                if remaining_active is None:
                    raise HTTPException(409, "Cannot delete the only active goal")
                parent_id = row["parent_goal_id"]
                parent = conn.execute(
                    "SELECT status FROM goals WHERE project_id=? AND id=?", (project_id, parent_id)
                ).fetchone()
                reparent_step_goal = parent_id if (parent is not None and parent["status"] == "active") else None
                conn.execute(
                    "UPDATE goals SET parent_goal_id=? WHERE project_id=? AND parent_goal_id=?",
                    (parent_id, project_id, goal_id),
                )
                conn.execute(
                    "UPDATE steps SET goal_id=? WHERE project_id=? AND goal_id=? AND concluded_at IS NULL AND abandoned=0",
                    (reparent_step_goal, project_id, goal_id),
                )
                conn.execute("DELETE FROM goals WHERE project_id=? AND id=?", (project_id, goal_id))
            elif action == "create":
                raw_desc = item.get("description")
                desc = raw_desc.strip() if isinstance(raw_desc, str) else ""
                if not desc:
                    raise HTTPException(422, "Sub-goal description is required")
                parent_id = item.get("parent_goal_id")
                if parent_id is not None:
                    if not isinstance(parent_id, str) or not parent_id.strip():
                        raise HTTPException(422, "parent_goal_id must be a string")
                    parent = conn.execute(
                        "SELECT status FROM goals WHERE project_id=? AND id=?", (project_id, parent_id)
                    ).fetchone()
                    if parent is None:
                        raise HTTPException(404, f"Goal {parent_id} not found")
                    if parent["status"] != "active":
                        raise HTTPException(409, "Parent goal is completed")
                goal_id = next_id(conn, project_id, "goal", "g")
                conn.execute(
                    "INSERT INTO goals(id,project_id,description,parent_goal_id,priority,created_at) VALUES(?,?,?,?,?,?)",
                    (goal_id, project_id, desc, parent_id, _parse_commit_priority(item.get("priority"), 0), now),
                )
                created_goals.append(goal_id)

        conn.execute(
            "UPDATE projects SET planning_revision=planning_revision+1, event_seq=event_seq+1 WHERE id=?",
            (project_id,),
        )
    return {
        "accepted": True,
        "created_steps": created_steps,
        "created_goals": created_goals,
        "skipped_abandons": skipped_abandons,
    }


@router.post("/projects/{project_id}/decide/release", response_model=ProjectMeta)
def release_decide(project_id: str, body: ReleaseDecideRequest, request: Request):
    execution_id = request.headers.get("X-Rabbit-Execution-Id")
    generation = request.headers.get("X-Rabbit-Generation")
    status = body.status or "cancelled"
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = get_project(conn, project_id)
        if execution_id is not None or generation is not None:
            if not execution_id or not generation or not (generation.isascii() and generation.isdigit()):
                raise HTTPException(409, "Decision identity is stale")
            gen_int = int(generation)
            execution = conn.execute(
                "SELECT * FROM executions WHERE id=? AND project_id=? AND kind='decide'",
                (execution_id, project_id),
            ).fetchone()
            if (
                execution is None
                or execution["generation"] != gen_int
                or execution["worker"] != body.worker
                or execution["status"] not in {"claimed", "running"}
            ):
                raise HTTPException(409, "Decision identity is stale")
            updated = conn.execute(
                "UPDATE executions SET status=?,finished_at=? WHERE id=? AND status IN ('claimed','running')",
                (status, now, execution_id),
            )
            if updated.rowcount != 1:
                raise HTTPException(409, "Decision identity is stale")
            conn.execute(
                "UPDATE projects SET decide_worker=NULL,decide_trigger=NULL,decide_started_at=NULL,"
                "decide_last_heartbeat_at=NULL WHERE id=? AND decide_worker=? AND decide_generation=?",
                (project_id, body.worker, gen_int),
            )
        else:
            if row["decide_worker"] not in {None, body.worker}:
                raise HTTPException(409, "Decision is owned by another worker")
            conn.execute(
                "UPDATE projects SET decide_worker=NULL,decide_trigger=NULL,decide_started_at=NULL,decide_last_heartbeat_at=NULL WHERE id=?",
                (project_id,),
            )
            conn.execute(
                "UPDATE executions SET status=?,finished_at=? "
                "WHERE project_id=? AND kind='decide' AND status IN ('claimed','running') AND worker=?",
                (status, now, project_id, body.worker),
            )
        return project_meta(get_project(conn, project_id))


# ── Additional project endpoints (frontend support) ──────────────────

def _build_export_payload(conn, project_id: str) -> dict:
    detail = build_project(conn, project_id).model_dump(mode="json", by_alias=True)
    capabilities = [
        dict(row)
        for row in conn.execute(
            "SELECT * FROM capabilities WHERE project_id=? ORDER BY acquired_at,id",
            (project_id,),
        ).fetchall()
    ]
    detail["capabilities"] = capabilities
    return detail


def _build_timeline_events(conn, project_id: str) -> list[dict]:
    get_project(conn, project_id)
    steps = conn.execute(
        "SELECT id, description, creator, worker, concluded_at, created_at "
        "FROM steps WHERE project_id=? ORDER BY created_at",
        (project_id,),
    ).fetchall()
    facts = conn.execute(
        "SELECT id, description, producer_step_id, created_at "
        "FROM facts WHERE project_id=? ORDER BY created_at",
        (project_id,),
    ).fetchall()
    goals = conn.execute(
        "SELECT id, description, status, created_at, completed_at, completed_by "
        "FROM goals WHERE project_id=? ORDER BY created_at",
        (project_id,),
    ).fetchall()
    events: list[dict] = []
    for goal in goals:
        events.append({
            "id": f"goal-{goal['id']}",
            "event_type": "goal_created",
            "description": (goal["description"] or "")[:200],
            "timestamp": goal["created_at"],
            "actor": "system",
            "node_id": goal["id"],
        })
        if goal["status"] != "active":
            events.append({
                "id": f"goal-{goal['id']}-status",
                "event_type": f"goal_{goal['status']}",
                "description": f"Goal {goal['id']} is {goal['status']}",
                "timestamp": goal["completed_at"] or goal["created_at"],
                "actor": goal["completed_by"] or "system",
                "node_id": goal["id"],
            })
    for step in steps:
        events.append({
            "id": f"step-{step['id']}",
            "event_type": "step_created",
            "description": (step["description"] or "")[:200],
            "timestamp": step["created_at"],
            "actor": step["creator"] or "system",
            "node_id": step["id"],
        })
        if step["concluded_at"]:
            events.append({
                "id": f"step-{step['id']}-done",
                "event_type": "step_concluded",
                "description": f"Step {step['id']} concluded",
                "timestamp": step["concluded_at"],
                "actor": step["worker"] or step["creator"] or "system",
                "node_id": step["id"],
            })
    for fact in facts:
        events.append({
            "id": f"fact-{fact['id']}",
            "event_type": "fact_created",
            "description": (fact["description"] or "")[:200],
            "timestamp": fact["created_at"],
            "actor": fact["producer_step_id"] or "system",
            "node_id": fact["id"],
        })
    events.sort(key=lambda event: event["timestamp"] or "")
    return events


@router.get("/projects/{project_id}/export")
def export_project_data(project_id: str, format: str = "json"):
    """Export project data as JSON, YAML, or timeline."""
    normalized = format.strip().lower()
    if normalized not in {"json", "yaml", "timeline"}:
        raise HTTPException(422, f"Unsupported export format: {format}")
    with db.get_conn() as conn:
        if normalized == "timeline":
            return {"project_id": project_id, "events": _build_timeline_events(conn, project_id)}
        payload = _build_export_payload(conn, project_id)
    if normalized == "yaml":
        return Response(
            content=yaml.safe_dump(payload, sort_keys=False, allow_unicode=True),
            media_type="text/yaml",
            headers={"Content-Disposition": f'attachment; filename="{project_id}.yaml"'},
        )
    return payload


class ReopenBody(BaseModel):
    reason: str = ""
    description: str = ""
    creator: str = "Human"


@router.post("/projects/{project_id}/reopen")
def reopen_project(project_id: str, body: ReopenBody | None = None):
    """Reopen a completed project and ensure at least one active goal exists."""
    body = body or ReopenBody()
    now = utcnow()
    note = (body.description or body.reason or "").strip()
    creator = (body.creator or "Human").strip() or "Human"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        project = get_project(conn, project_id)
        if project["status"] != "completed":
            raise HTTPException(409, "Project is not completed")
        conn.execute(
            "UPDATE projects SET status='active', planning_revision=planning_revision+1, event_seq=event_seq+1 WHERE id=?",
            (project_id,),
        )
        has_active_goal = conn.execute(
            "SELECT 1 FROM goals WHERE project_id=? AND status='active' LIMIT 1",
            (project_id,),
        ).fetchone()
        if has_active_goal is None:
            root_goal = conn.execute(
                "SELECT id FROM goals WHERE project_id=? AND parent_goal_id IS NULL ORDER BY created_at, id LIMIT 1",
                (project_id,),
            ).fetchone()
            if root_goal is None:
                root_goal = conn.execute(
                    "SELECT id FROM goals WHERE project_id=? ORDER BY created_at, id LIMIT 1",
                    (project_id,),
                ).fetchone()
            if root_goal is not None:
                conn.execute(
                    "UPDATE goals SET status='active', completed_at=NULL, "
                    "completion_description=NULL, completed_by=NULL "
                    "WHERE project_id=? AND id=?",
                    (project_id, root_goal["id"]),
                )
                conn.execute(
                    "DELETE FROM goal_sources WHERE project_id=? AND goal_id=?",
                    (project_id, root_goal["id"]),
                )
        if note:
            hint_id = next_id(conn, project_id, "hint", "h")
            conn.execute(
                "INSERT INTO hints(id,project_id,content,creator,created_at) VALUES(?,?,?,?,?)",
                (hint_id, project_id, note, creator, now),
            )
    return {"accepted": True}


def _execution_trace_list_item(row) -> dict:
    return {
        "execution_id": row["id"],
        "execution_kind": row["kind"],
        "step_id": row["step_id"],
        "status": row["status"],
        "worker": row["worker"],
        "trace_created_at": row["created_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
    }


def _execution_trace_document(row) -> dict:
    return {
        **_execution_trace_list_item(row),
        "version": 1,
        "diagnostic_only": True,
        "redaction": "none",
        "complete": False,
        "summary": {
            "parse_errors": None,
            "phase_count": 1,
            "tool_count": None,
            "truncated": False,
        },
        "phases": [
            {
                "phase": row["kind"],
                "returncode": None,
                "timed_out": False,
                "cancelled": row["status"] == "cancelled",
                "cancel_reason": None,
                "stream_truncated": False,
                "event_lines": 0,
                "parse_errors": None,
                "tools": [],
            }
        ],
    }


@router.get("/projects/{project_id}/execution-traces")
def list_project_execution_traces(project_id: str):
    """List execution traces for the project."""
    with db.get_conn() as conn:
        get_project(conn, project_id)
        rows = conn.execute(
            "SELECT id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? ORDER BY created_at DESC LIMIT 100",
            (project_id,),
        ).fetchall()
    return [_execution_trace_list_item(row) for row in rows]


@router.get("/projects/{project_id}/executions/{execution_id}/trace")
def get_project_execution_trace(project_id: str, execution_id: str):
    """Get a single execution trace."""
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? AND id=?",
            (project_id, execution_id),
        ).fetchone()
    if not row:
        raise HTTPException(404, "Execution not found")
    return _execution_trace_document(row)


class TitleBody(BaseModel):
    title: str


@router.put("/projects/{project_id}/title")
def update_project_title(project_id: str, body: TitleBody):
    """Update a project title."""
    title = body.title.strip()
    if not title:
        raise HTTPException(422, "title is required")
    with db.get_conn() as conn:
        get_project(conn, project_id)
        conn.execute("UPDATE projects SET title=? WHERE id=?", (title, project_id))
    return {"accepted": True}


class CompleteBody(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    description: str = ""
    worker: str = "Human"
    from_: list[str] = Field(default_factory=list, alias="from")


@router.post("/projects/{project_id}/complete")
def complete_project(project_id: str, body: CompleteBody | None = None):
    """Mark a project and its active goals as completed."""
    body = body or CompleteBody()
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        get_project(conn, project_id)
        if body.from_:
            require_fact_ids(conn, project_id, body.from_)
        active_goals = conn.execute(
            "SELECT id FROM goals WHERE project_id=? AND status='active'",
            (project_id,),
        ).fetchall()
        conn.execute(
            "UPDATE goals SET status='completed', completed_at=?, completion_description=?, completed_by=? "
            "WHERE project_id=? AND status='active'",
            (now, body.description, body.worker, project_id),
        )
        if body.from_ and active_goals:
            conn.executemany(
                "INSERT OR IGNORE INTO goal_sources(project_id,goal_id,fact_id) VALUES(?,?,?)",
                [(project_id, goal["id"], fact_id) for goal in active_goals for fact_id in body.from_],
            )
        conn.execute("UPDATE projects SET status='completed' WHERE id=?", (project_id,))
    return {"accepted": True}
