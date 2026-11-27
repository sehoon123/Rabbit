from fastapi import APIRouter, HTTPException, Request, Response

from cairn.server.automation import terminalize_decisions_for_project_completion
from cairn.server.db import get_conn
from cairn.server.models import (
    CompleteGoalRequest,
    CreateGoalRequest,
    Goal,
    UpdateGoalRequest,
)
from cairn.server.services import (
    bounded_id_metadata,
    check_project_active,
    check_all_top_goals_completed,
    goal_to_model,
    get_goal_or_404,
    next_goal_id,
    record_planning_change,
    require_authenticated_actor,
    utcnow,
    validate_facts_exist,
    validate_goal_active,
)

router = APIRouter(tags=["goals"])


@router.post(
    "/projects/{project_id}/goals",
    response_model=Goal,
    status_code=201,
)
def create_goal(project_id: str, body: CreateGoalRequest, request: Request):
    actor_id = require_authenticated_actor(request)
    with get_conn() as conn:
        check_project_active(conn, project_id)
        if body.parent_goal_id is not None:
            validate_goal_active(conn, project_id, body.parent_goal_id)

        now = utcnow()
        gid = next_goal_id(conn, project_id)
        conn.execute(
            "INSERT INTO goals (id, project_id, description, parent_goal_id, status, priority, created_at, completed_at) "
            "VALUES (?, ?, ?, ?, 'active', ?, ?, NULL)",
            (gid, project_id, body.description, body.parent_goal_id, body.priority, now),
        )
        record_planning_change(
            conn,
            project_id,
            "goal.created",
            actor_id,
            {"action": "create", "goal_id": gid},
        )

        return Goal(
            id=gid,
            description=body.description,
            parent_goal_id=body.parent_goal_id,
            status="active",
            priority=body.priority,
            created_at=now,
            completed_at=None,
        )


@router.patch(
    "/projects/{project_id}/goals/{goal_id}",
    response_model=Goal,
)
def update_goal(
    project_id: str, goal_id: str, body: UpdateGoalRequest, request: Request
):
    actor_id = require_authenticated_actor(request)
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        check_project_active(conn, project_id)
        goal = get_goal_or_404(conn, project_id, goal_id)
        if goal["status"] == "completed":
            raise HTTPException(409, "Completed goals cannot be updated")

        changed_fields: list[str] = []
        if body.priority is not None and body.priority != goal["priority"]:
            updated = conn.execute(
                "UPDATE goals SET priority = ? WHERE id = ? AND project_id = ?",
                (body.priority, goal_id, project_id),
            )
            if updated.rowcount != 1:
                raise HTTPException(409, "Goal changed concurrently")
            changed_fields.append("priority")
        if body.description is not None and body.description != goal["description"]:
            updated = conn.execute(
                "UPDATE goals SET description = ? WHERE id = ? AND project_id = ?",
                (body.description, goal_id, project_id),
            )
            if updated.rowcount != 1:
                raise HTTPException(409, "Goal changed concurrently")
            changed_fields.append("description")
        if changed_fields:
            record_planning_change(
                conn,
                project_id,
                "goal.updated",
                actor_id,
                {
                    "action": "update",
                    "changed_fields": sorted(changed_fields),
                    "goal_id": goal_id,
                },
            )

        updated = conn.execute(
            "SELECT * FROM goals WHERE id = ? AND project_id = ?",
            (goal_id, project_id),
        ).fetchone()
        return goal_to_model(conn, updated, project_id)


@router.delete("/projects/{project_id}/goals/{goal_id}", status_code=204)
def delete_sub_goal(project_id: str, goal_id: str, request: Request):
    """Delete an unused active sub-goal; the root completion condition is immutable."""
    actor_id = require_authenticated_actor(request)
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        check_project_active(conn, project_id)
        goal = get_goal_or_404(conn, project_id, goal_id)
        if goal["parent_goal_id"] is None:
            raise HTTPException(409, "Top-level goals cannot be deleted")
        if goal["status"] != "active":
            raise HTTPException(409, "Completed goals cannot be deleted")
        child = conn.execute(
            "SELECT 1 FROM goals WHERE project_id = ? AND parent_goal_id = ? LIMIT 1",
            (project_id, goal_id),
        ).fetchone()
        if child is not None:
            raise HTTPException(409, "Goal still has sub-goals")
        linked_step = conn.execute(
            "SELECT 1 FROM steps WHERE project_id = ? AND goal_id = ? LIMIT 1",
            (project_id, goal_id),
        ).fetchone()
        if linked_step is not None:
            raise HTTPException(409, "Goal is still referenced by steps")
        deleted = conn.execute(
            "DELETE FROM goals WHERE id = ? AND project_id = ?",
            (goal_id, project_id),
        )
        if deleted.rowcount != 1:
            raise HTTPException(409, "Goal changed concurrently")
        record_planning_change(
            conn,
            project_id,
            "goal.deleted",
            actor_id,
            {"action": "delete", "goal_id": goal_id},
        )
        return Response(status_code=204)


@router.post(
    "/projects/{project_id}/goals/{goal_id}/complete",
    response_model=Goal,
)
def complete_goal(
    project_id: str, goal_id: str, body: CompleteGoalRequest, request: Request
):
    actor_id = require_authenticated_actor(request)
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        check_project_active(conn, project_id)
        goal = get_goal_or_404(conn, project_id, goal_id)
        if goal["status"] == "completed":
            raise HTTPException(409, "Goal already completed")
        validate_facts_exist(conn, project_id, body.from_)

        now = utcnow()
        completed_goal = conn.execute(
            "UPDATE goals SET status = 'completed', completed_at = ?, completion_description = ?, completed_by = ? "
            "WHERE id = ? AND project_id = ? AND status = 'active'",
            (now, body.description, body.worker, goal_id, project_id),
        )
        if completed_goal.rowcount != 1:
            raise HTTPException(409, "Goal changed concurrently")
        for fid in body.from_:
            conn.execute(
                "INSERT INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, ?)",
                (goal_id, project_id, fid),
            )

        # The project terminates only when every current completion condition is met.
        if check_all_top_goals_completed(conn, project_id):
            terminalize_decisions_for_project_completion(
                conn, project_id=project_id, actor_id=actor_id, now=now
            )
            completed = conn.execute(
                "UPDATE projects SET status = 'completed', project_epoch = project_epoch + 1 "
                "WHERE id = ? AND status = 'active'",
                (project_id,),
            )
            if completed.rowcount != 1:
                raise HTTPException(409, "Project status changed concurrently")
            conn.execute(
                "UPDATE steps SET worker = NULL WHERE project_id = ? AND concluded_at IS NULL",
                (project_id,),
            )
        record_planning_change(
            conn,
            project_id,
            "goal.completed",
            actor_id,
            {
                "action": "complete",
                "goal_id": goal_id,
                "source_facts": bounded_id_metadata(body.from_),
            },
        )

        updated = conn.execute(
            "SELECT * FROM goals WHERE id = ? AND project_id = ?",
            (goal_id, project_id),
        ).fetchone()
        return goal_to_model(conn, updated, project_id)
