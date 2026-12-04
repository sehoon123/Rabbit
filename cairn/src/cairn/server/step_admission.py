from collections.abc import Set
import sqlite3

from cairn.server.models import ProjectDetail, Step


MAX_EXECUTE_ATTEMPTS_PER_STEP = 12

# Step predicates use alias s; project status, review and lease admission are separate gates.
EXECUTE_STEP_GOAL_BLOCKER_SQL = (
    "CASE WHEN s.goal_id IS NOT NULL THEN CASE (SELECT g.status FROM goals g "
    "WHERE g.project_id = s.project_id AND g.id = s.goal_id) "
    "WHEN 'active' THEN NULL WHEN 'completed' THEN 'retired_by_goal' "
    "ELSE 'invalid_step_goal_reference' END END"
)
OPEN_EXECUTE_STEP_SQL = "s.to_fact_id IS NULL AND s.concluded_at IS NULL AND s.abandoned = 0"
_UNQUARANTINED_OPEN_STEP_SQL = f"{OPEN_EXECUTE_STEP_SQL} AND s.reconciliation_required = 0"
_ADMISSIBLE_GOAL_SQL = f"({EXECUTE_STEP_GOAL_BLOCKER_SQL}) IS NULL"
UNCLAIMED_EXECUTE_STEP_SQL = (
    f"{_UNQUARANTINED_OPEN_STEP_SQL} AND s.worker IS NULL AND s.active_execution_id IS NULL"
)
EXECUTE_ATTEMPT_BUDGET_SQL = (
    "(SELECT COUNT(*) FROM executions execute_attempt "
    "WHERE execute_attempt.project_id = s.project_id "
    "AND execute_attempt.step_id = s.id "
    "AND execute_attempt.kind = 'execute') "
    f"< {MAX_EXECUTE_ATTEMPTS_PER_STEP}"
)
EXECUTE_CANDIDATE_SQL = (
    f"{UNCLAIMED_EXECUTE_STEP_SQL} AND {_ADMISSIBLE_GOAL_SQL} "
    f"AND {EXECUTE_ATTEMPT_BUDGET_SQL}"
)


def has_execute_frontier(
    conn: sqlite3.Connection, project_id: str, *,
    excluding_goal_id: str | None = None, include_in_progress: bool = False,
) -> bool:
    predicate = EXECUTE_CANDIDATE_SQL
    if include_in_progress:
        predicate = (
            f"{_UNQUARANTINED_OPEN_STEP_SQL} AND {_ADMISSIBLE_GOAL_SQL} "
            "AND (s.worker IS NOT NULL OR s.active_execution_id IS NULL) "
            f"AND {EXECUTE_ATTEMPT_BUDGET_SQL}"
        )
    return conn.execute(
        f"SELECT 1 FROM steps s WHERE s.project_id = ? AND {predicate} "
        "AND (s.goal_id IS NULL OR s.goal_id IS NOT ?) LIMIT 1",
        (project_id, excluding_goal_id),
    ).fetchone() is not None


def is_open_step(step: Step, quarantined_ids: Set[str]) -> bool:
    return (
        step.to is None and step.concluded_at is None
        and not step.abandoned and step.id not in quarantined_ids
    )


def snapshot_execute_frontier(project: ProjectDetail, *, include_in_progress: bool = False) -> tuple[Step, ...]:
    """Snapshot counterpart of live Step admission, using the public worker display for occupancy."""
    if project.project.status != "active":
        return ()
    active_goal_ids = {goal.id for goal in project.goals if goal.status == "active"}
    quarantined_ids = set(project.reconciliation_required_step_ids)
    return tuple(sorted(
        (step for step in project.steps if is_open_step(step, quarantined_ids)
         and (step.goal_id is None or step.goal_id in active_goal_ids)
         and (include_in_progress or step.worker is None)),
        key=lambda step: step.id,
    ))
