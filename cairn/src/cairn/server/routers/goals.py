from __future__ import annotations

from fastapi import APIRouter, HTTPException

from cairn.server import db
from cairn.server.models import CompleteGoalRequest, CreateGoalRequest, Goal, UpdateGoalRequest
from cairn.server.services import active_project, goal_model, next_id, require_fact_ids, utcnow

router = APIRouter()


def _goal(conn, project_id: str, goal_id: str):
    row = conn.execute("SELECT * FROM goals WHERE project_id=? AND id=?", (project_id, goal_id)).fetchone()
    if row is None:
        raise HTTPException(404, "Goal not found")
    return row


@router.post("/projects/{project_id}/goals", response_model=Goal, status_code=201)
def create_goal(project_id: str, body: CreateGoalRequest):
    description = body.description.strip()
    if not description:
        raise HTTPException(422, "description is required")
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        active_project(conn, project_id)
        if body.parent_goal_id:
            parent = _goal(conn, project_id, body.parent_goal_id)
            if parent["status"] != "active":
                raise HTTPException(409, "Parent goal is completed")
        goal_id = next_id(conn, project_id, "goal", "g")
        conn.execute(
            "INSERT INTO goals(id,project_id,description,parent_goal_id,priority,created_at) VALUES(?,?,?,?,?,?)",
            (goal_id, project_id, description, body.parent_goal_id, body.priority, utcnow()),
        )
        return goal_model(conn, _goal(conn, project_id, goal_id))


@router.patch("/projects/{project_id}/goals/{goal_id}", response_model=Goal)
def update_goal(project_id: str, goal_id: str, body: UpdateGoalRequest):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        active_project(conn, project_id)
        row = _goal(conn, project_id, goal_id)
        if row["status"] != "active":
            raise HTTPException(409, "Goal is completed")
        fields = body.model_dump(exclude_none=True)
        if "description" in fields:
            stripped = fields["description"].strip()
            if not stripped:
                raise HTTPException(422, "description is required")
            fields["description"] = stripped
        if fields:
            conn.execute(
                "UPDATE goals SET " + ",".join(f"{field}=?" for field in fields) + " WHERE project_id=? AND id=?",
                (*fields.values(), project_id, goal_id),
            )
        return goal_model(conn, _goal(conn, project_id, goal_id))


@router.delete("/projects/{project_id}/goals/{goal_id}", status_code=204)
def delete_goal(project_id: str, goal_id: str):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        active_project(conn, project_id)
        row = _goal(conn, project_id, goal_id)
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


@router.post("/projects/{project_id}/goals/{goal_id}/complete", response_model=Goal)
def complete_goal(project_id: str, goal_id: str, body: CompleteGoalRequest):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        active_project(conn, project_id)
        row = _goal(conn, project_id, goal_id)
        if row["status"] != "active":
            raise HTTPException(409, "Goal is already completed")
        require_fact_ids(conn, project_id, body.from_)
        if body.from_:
            placeholders = ",".join("?" for _ in body.from_)
            interim_rows = conn.execute(
                f"SELECT id FROM facts WHERE project_id=? AND interim=1 AND id IN ({placeholders})",
                (project_id, *body.from_),
            ).fetchall()
            if interim_rows:
                final_outcome = conn.execute(
                    f"SELECT 1 FROM steps s JOIN facts f "
                    f"ON f.project_id=s.project_id AND f.id=s.to_fact_id "
                    f"WHERE s.project_id=? AND s.to_fact_id IN ({placeholders}) "
                    f"AND f.interim=0 LIMIT 1",
                    (project_id, *body.from_),
                ).fetchone()
                if final_outcome is None:
                    raise HTTPException(
                        409,
                        "Goal completion requires at least one relevant non-interim Step outcome Fact "
                        "when citing interim milestones",
                    )
        now = utcnow()
        conn.execute(
            "UPDATE goals SET status='completed',completed_at=?,completion_description=?,completed_by=? WHERE project_id=? AND id=?",
            (now, body.description, body.worker, project_id, goal_id),
        )
        conn.executemany(
            "INSERT OR IGNORE INTO goal_sources(project_id,goal_id,fact_id) VALUES(?,?,?)",
            [(project_id, goal_id, fact_id) for fact_id in body.from_],
        )
        # Completing a goal also closes its active descendant sub-goals so the
        # project finishes cleanly instead of stalling on orphaned child goals.
        descendant_rows = conn.execute(
            "WITH RECURSIVE sub(id) AS ("
            "  SELECT id FROM goals WHERE project_id=? AND parent_goal_id=? "
            "  UNION "
            "  SELECT g.id FROM goals g JOIN sub ON g.parent_goal_id=sub.id WHERE g.project_id=?"
            ") SELECT id FROM sub",
            (project_id, goal_id, project_id),
        ).fetchall()
        closed_goal_ids = [goal_id, *(r["id"] for r in descendant_rows)]
        if descendant_rows:
            placeholders = ",".join("?" for _ in descendant_rows)
            conn.execute(
                f"UPDATE goals SET status='completed',completed_at=?,completion_description=?,completed_by=? "
                f"WHERE project_id=? AND status='active' AND id IN ({placeholders})",
                (now, body.description, body.worker, project_id, *(r["id"] for r in descendant_rows)),
            )
        if conn.execute("SELECT 1 FROM goals WHERE project_id=? AND status='active'", (project_id,)).fetchone() is None:
            conn.execute("UPDATE projects SET status='completed' WHERE id=?", (project_id,))
        else:
            # Abandon all open steps bound strictly to any completed goal/sub-goal
            # (including claimed ones, which the scheduler cancels and finish_step
            # handles safely) so they never linger as unclaimable zombie open steps.
            placeholders = ",".join("?" for _ in closed_goal_ids)
            conn.execute(
                f"UPDATE steps SET abandoned=1 WHERE project_id=? AND goal_id IN ({placeholders}) "
                "AND concluded_at IS NULL AND abandoned=0",
                (project_id, *closed_goal_ids),
            )
        return goal_model(conn, _goal(conn, project_id, goal_id))
