from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import threading

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from cairn.server import db
from cairn.server.app import app
from cairn.server.models import ProjectSummary
from cairn.server.routers import steps as steps_router
from cairn.server.services import RELEVANT_DECISION_EVENT_TYPES, decision_event_pending
from conftest import TEST_INTERNAL_TOKEN, configure_authenticated_test_client


@pytest.fixture
def client(tmp_path, monkeypatch) -> TestClient:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cairn.db")
    context_root = tmp_path / "context"
    context_root.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context_root))
    headers = configure_authenticated_test_client(monkeypatch)
    with TestClient(app, headers=headers) as test_client:
        yield test_client


def _create_project(client: TestClient, key: str = "planning-project") -> tuple[str, str]:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": key},
        json={"title": key, "origin": "start", "goal": "finish"},
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"], response.json()["goals"][0]["id"]


def _revisions(project_id: str) -> tuple[int, int, int]:
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
    return tuple(row)


def _events(project_id: str) -> list[dict]:
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT event_seq, type, actor_id, payload_json FROM events "
            "WHERE project_id = ? ORDER BY event_seq",
            (project_id,),
        ).fetchall()
    return [
        {
            "event_seq": row["event_seq"],
            "type": row["type"],
            "actor_id": row["actor_id"],
            "payload": json.loads(row["payload_json"]),
        }
        for row in rows
    ]


def _assert_one_planning_change(client: TestClient, project_id: str, request, event_type: str):
    before_revisions = _revisions(project_id)
    before_events = len(_events(project_id))
    response = request()
    assert response.status_code in {200, 201, 204}, response.text
    after_revisions = _revisions(project_id)
    assert after_revisions == (
        before_revisions[0],
        before_revisions[1] + 1,
        before_revisions[2] + 1,
    )
    events = _events(project_id)
    assert len(events) == before_events + 1
    assert events[-1]["type"] == event_type
    assert events[-1]["actor_id"] == "service:dispatcher"
    return response, events[-1]


def test_all_retained_planning_routes_advance_once_and_alias_uses_step_event(client: TestClient) -> None:
    project_id, root_goal_id = _create_project(client)

    step, step_event = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.post(
            f"/projects/{project_id}/steps",
            json={"from": ["origin"], "description": "free form is not logged", "creator": "model"},
        ),
        "step.created",
    )
    assert step_event["payload"] == {"action": "create", "step_id": step.json()["id"]}

    intent, intent_event = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.post(
            f"/projects/{project_id}/intents",
            json={"from": ["origin"], "description": "compat", "creator": "model"},
        ),
        "step.created",
    )
    assert intent_event["payload"] == {"action": "create", "step_id": intent.json()["id"]}

    sub_goal, _ = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.post(
            f"/projects/{project_id}/goals",
            json={"description": "phase", "parent_goal_id": root_goal_id, "creator": "model"},
        ),
        "goal.created",
    )
    sub_goal_id = sub_goal.json()["id"]

    _, update_event = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.patch(
            f"/projects/{project_id}/steps/{step.json()['id']}",
            json={"priority": 4, "goal_id": sub_goal_id},
        ),
        "step.updated",
    )
    assert update_event["payload"] == {
        "action": "update",
        "changed_fields": ["goal_id", "priority"],
        "step_id": step.json()["id"],
    }

    _, abandon_event = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.patch(
            f"/projects/{project_id}/steps/{intent.json()['id']}", json={"abandoned": True}
        ),
        "step.updated",
    )
    assert abandon_event["payload"]["changed_fields"] == ["abandoned"]

    _, goal_update_event = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.patch(
            f"/projects/{project_id}/goals/{sub_goal_id}",
            json={"priority": 2, "description": "changed but not logged"},
        ),
        "goal.updated",
    )
    assert goal_update_event["payload"] == {
        "action": "update",
        "changed_fields": ["description", "priority"],
        "goal_id": sub_goal_id,
    }

    disposable, _ = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.post(
            f"/projects/{project_id}/goals",
            json={"description": "temporary", "parent_goal_id": root_goal_id, "creator": "model"},
        ),
        "goal.created",
    )
    _, delete_event = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.delete(f"/projects/{project_id}/goals/{disposable.json()['id']}"),
        "goal.deleted",
    )
    assert delete_event["payload"] == {"action": "delete", "goal_id": disposable.json()["id"]}

    _assert_one_planning_change(
        client,
        project_id,
        lambda: client.post(
            f"/projects/{project_id}/goals/{sub_goal_id}/complete",
            json={"from": ["origin"], "description": "done", "worker": "display-worker"},
        ),
        "goal.completed",
    )
    _, completion_event = _assert_one_planning_change(
        client,
        project_id,
        lambda: client.post(
            f"/projects/{project_id}/goals/{root_goal_id}/complete",
            json={"from": ["origin"], "description": "done", "worker": "display-worker"},
        ),
        "goal.completed",
    )
    assert completion_event["payload"] == {
        "action": "complete",
        "goal_id": root_goal_id,
        "source_facts": {"total_count": 1, "sample": ["origin"]},
    }

    compat_project, _ = _create_project(client, "compat-complete")
    _assert_one_planning_change(
        client,
        compat_project,
        lambda: client.post(
            f"/projects/{compat_project}/complete",
            json={"from": ["origin"], "description": "done", "worker": "display-worker"},
        ),
        "goal.completed",
    )


def test_compatibility_complete_with_remaining_goal_emits_canonical_goal_event(
    client: TestClient,
) -> None:
    project_id, root_goal_id = _create_project(client, "compat-remaining-goal")
    sub_goal_id = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "remaining", "parent_goal_id": root_goal_id, "creator": "model"},
    ).json()["id"]
    before_revisions = _revisions(project_id)
    before_events = len(_events(project_id))
    with db.get_conn() as conn:
        project_before = conn.execute(
            "SELECT status, project_epoch FROM projects WHERE id = ?", (project_id,)
        ).fetchone()

    response = client.post(
        f"/projects/{project_id}/complete",
        json={"from": ["origin"], "description": "root done", "worker": "display-worker"},
    )

    assert response.status_code == 200, response.text
    assert response.json()["id"] == root_goal_id
    assert _revisions(project_id) == (
        before_revisions[0],
        before_revisions[1] + 1,
        before_revisions[2] + 1,
    )
    events = _events(project_id)
    assert len(events) == before_events + 1
    assert events[-1]["type"] == "goal.completed"
    assert events[-1]["payload"] == {
        "action": "complete",
        "goal_id": root_goal_id,
        "source_facts": {"total_count": 1, "sample": ["origin"]},
    }
    with db.get_conn() as conn:
        project_after = conn.execute(
            "SELECT status, project_epoch FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        remaining = conn.execute(
            "SELECT status FROM goals WHERE id = ? AND project_id = ?",
            (sub_goal_id, project_id),
        ).fetchone()
    assert tuple(project_before) == tuple(project_after) == ("active", 0)
    assert remaining["status"] == "active"


def test_completion_with_thousands_of_sources_keeps_all_relations_and_bounds_event(
    client: TestClient,
) -> None:
    project_id, goal_id = _create_project(client, "large-completion-metadata")
    source_ids = [f"bulk-fact-{index:04d}" for index in range(2500)]
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES (?, ?, 'bulk')",
            ((source_id, project_id) for source_id in source_ids),
        )

    response = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": source_ids, "description": "done", "worker": "display-worker"},
    )

    assert response.status_code == 200, response.text
    event = _events(project_id)[-1]
    assert event["type"] == "goal.completed"
    assert event["payload"] == {
        "action": "complete",
        "goal_id": goal_id,
        "source_facts": {"total_count": 2500, "sample": sorted(source_ids)[:32]},
    }
    assert "source_fact_ids" not in event["payload"]
    with db.get_conn() as conn:
        stored_sources = conn.execute(
            "SELECT fact_id FROM goal_sources WHERE goal_id = ? AND project_id = ? ORDER BY fact_id",
            (goal_id, project_id),
        ).fetchall()
    assert [row["fact_id"] for row in stored_sources] == sorted(source_ids)


def test_noop_patches_do_not_advance_planning_or_event(client: TestClient) -> None:
    project_id, goal_id = _create_project(client)
    step = client.post(
        f"/projects/{project_id}/steps",
        json={
            "from": ["origin"],
            "description": "work",
            "creator": "model",
            "goal_id": goal_id,
            "priority": 3,
        },
    ).json()
    before = (_revisions(project_id), _events(project_id))

    responses = [
        client.patch(f"/projects/{project_id}/steps/{step['id']}", json={}),
        client.patch(
            f"/projects/{project_id}/steps/{step['id']}",
            json={"priority": 3, "goal_id": goal_id},
        ),
        client.patch(f"/projects/{project_id}/goals/{goal_id}", json={}),
        client.patch(
            f"/projects/{project_id}/goals/{goal_id}",
            json={"priority": 0, "description": "finish"},
        ),
    ]

    assert all(response.status_code == 200 for response in responses)
    assert (_revisions(project_id), _events(project_id)) == before


@pytest.mark.parametrize("target", ["step", "goal"])
def test_concurrent_identical_patches_record_one_semantic_change(
    client: TestClient, target: str
) -> None:
    project_id, goal_id = _create_project(client, f"concurrent-{target}-patch")
    if target == "step":
        target_id = client.post(
            f"/projects/{project_id}/steps",
            json={"from": ["origin"], "description": "work", "creator": "model"},
        ).json()["id"]
        path = f"/projects/{project_id}/steps/{target_id}"
        event_type = "step.updated"
    else:
        target_id = goal_id
        path = f"/projects/{project_id}/goals/{target_id}"
        event_type = "goal.updated"
    before_revisions = _revisions(project_id)
    before_events = len(_events(project_id))
    barrier = threading.Barrier(2)

    def submit():
        contender = TestClient(
            client.app,
            headers={"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN},
        )
        try:
            barrier.wait(timeout=5)
            return contender.patch(path, json={"priority": 7})
        finally:
            contender.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = [future.result(timeout=10) for future in (pool.submit(submit), pool.submit(submit))]

    assert [response.status_code for response in responses] == [200, 200]
    assert {response.json()["priority"] for response in responses} == {7}
    assert _revisions(project_id) == (
        before_revisions[0],
        before_revisions[1] + 1,
        before_revisions[2] + 1,
    )
    events = _events(project_id)
    assert len(events) == before_events + 1
    assert events[-1]["type"] == event_type


def test_concurrent_identical_goal_deletes_record_one_semantic_change(client: TestClient) -> None:
    project_id, root_goal_id = _create_project(client, "concurrent-goal-delete")
    goal_id = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "disposable", "parent_goal_id": root_goal_id, "creator": "model"},
    ).json()["id"]
    before_revisions = _revisions(project_id)
    before_events = len(_events(project_id))
    barrier = threading.Barrier(2)

    def submit():
        contender = TestClient(
            client.app,
            headers={"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN},
        )
        try:
            barrier.wait(timeout=5)
            return contender.delete(f"/projects/{project_id}/goals/{goal_id}")
        finally:
            contender.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = [future.result(timeout=10) for future in (pool.submit(submit), pool.submit(submit))]

    assert sorted(response.status_code for response in responses) == [204, 404]
    assert _revisions(project_id) == (
        before_revisions[0],
        before_revisions[1] + 1,
        before_revisions[2] + 1,
    )
    events = _events(project_id)
    assert len(events) == before_events + 1
    assert events[-1]["type"] == "goal.deleted"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM goals WHERE id = ? AND project_id = ?", (goal_id, project_id)
        ).fetchone()[0] == 0


def test_reopen_resets_multiple_goals_but_advances_k_p_e_once(client: TestClient) -> None:
    project_id, root_goal_id = _create_project(client)
    sub_goal_id = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "phase", "parent_goal_id": root_goal_id, "creator": "model"},
    ).json()["id"]
    for goal_id in (root_goal_id, sub_goal_id):
        response = client.post(
            f"/projects/{project_id}/goals/{goal_id}/complete",
            json={"from": ["origin"], "description": "done", "worker": "display-worker"},
        )
        assert response.status_code == 200
    before = _revisions(project_id)

    reopened = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "operator feedback", "creator": "display-creator"},
    )

    assert reopened.status_code == 200, reopened.text
    assert _revisions(project_id) == tuple(value + 1 for value in before)
    event = _events(project_id)[-1]
    assert event["type"] == "project.reopened"
    assert event["actor_id"] == "service:dispatcher"
    assert event["payload"] == {
        "action": "reopen",
        "fact_id": reopened.json()["fact"]["id"],
        "goals": {
            "total_count": 2,
            "sample": sorted([root_goal_id, sub_goal_id]),
        },
        "step_id": reopened.json()["step"]["id"],
    }
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM goals WHERE project_id = ? AND status = 'active'", (project_id,)
        ).fetchone()[0] == 2


def test_reopen_with_thousands_of_completed_goals_bounds_event_metadata(client: TestClient) -> None:
    project_id, root_goal_id = _create_project(client, "large-reopen-metadata")
    seeded_goal_ids = [f"bulk-goal-{index:04d}" for index in range(2500)]
    all_goal_ids = [root_goal_id, *seeded_goal_ids]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE goals SET status = 'completed', completed_at = '2026-01-01T00:00:00Z' "
            "WHERE id = ? AND project_id = ?",
            (root_goal_id, project_id),
        )
        conn.executemany(
            "INSERT INTO goals (id, project_id, description, parent_goal_id, status, priority, created_at, completed_at) "
            "VALUES (?, ?, 'bulk', ?, 'completed', 0, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            ((goal_id, project_id, root_goal_id) for goal_id in seeded_goal_ids),
        )
        conn.execute(
            "INSERT INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, 'origin')",
            (root_goal_id, project_id),
        )
        conn.execute("UPDATE projects SET status = 'completed' WHERE id = ?", (project_id,))
    before = _revisions(project_id)

    response = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "operator feedback", "creator": "display-creator"},
    )

    assert response.status_code == 200, response.text
    assert _revisions(project_id) == tuple(value + 1 for value in before)
    event = _events(project_id)[-1]
    assert event["type"] == "project.reopened"
    assert event["payload"] == {
        "action": "reopen",
        "fact_id": response.json()["fact"]["id"],
        "goals": {"total_count": 2501, "sample": sorted(all_goal_ids)[:32]},
        "step_id": response.json()["step"]["id"],
    }
    assert "goal_ids" not in event["payload"]
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM goals WHERE project_id = ? AND status = 'active'", (project_id,)
        ).fetchone()[0] == 2501


def test_planning_event_failure_rolls_back_graph_counter_revisions_and_event(
    client: TestClient, monkeypatch
) -> None:
    project_id, _ = _create_project(client)
    original = steps_router.record_planning_change

    def fail_after_event(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("injected planning event failure")

    monkeypatch.setattr(steps_router, "record_planning_change", fail_after_event)
    with pytest.raises(RuntimeError, match="injected planning event failure"):
        client.post(
            f"/projects/{project_id}/steps",
            json={"from": ["origin"], "description": "rollback", "creator": "model"},
        )

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM steps WHERE project_id = ?", (project_id,)
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0] == 0
        counter = conn.execute(
            "SELECT value FROM scoped_counters WHERE project_id = ? AND kind = 'step'",
            (project_id,),
        ).fetchone()
    assert counter is None
    assert _revisions(project_id) == (0, 0, 0)


def test_completion_terminalizes_decision_with_distinct_event_but_one_planning_increment(
    client: TestClient,
) -> None:
    project_id, goal_id = _create_project(client)
    claim = client.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "completion-decision"},
        json={"worker": "planner", "trigger": "initial"},
    )
    assert claim.status_code == 200
    before = _revisions(project_id)

    completed = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "done", "worker": "display-worker"},
    )

    assert completed.status_code == 200, completed.text
    assert _revisions(project_id) == (before[0], before[1] + 1, before[2] + 2)
    assert [event["type"] for event in _events(project_id)] == [
        "decision.claimed",
        "decision.cancelled",
        "goal.completed",
    ]
    assert {event["actor_id"] for event in _events(project_id)[1:]} == {"service:dispatcher"}


def test_relevant_decision_event_policy_is_exact() -> None:
    assert RELEVANT_DECISION_EVENT_TYPES == (
        "goal.created",
        "goal.updated",
        "step.finished",
        "step.retry_declined",
        "decision.released",
        "decision.expired",
        "decision.continue_required",
    )


@pytest.mark.parametrize(
    ("event_type", "expected"),
    [
        ("decision.claimed", False),
        ("decision.applied", False),
        ("decision.incomplete", False),
        ("decision.cancelled", False),
        ("step.created", False),
        ("goal.created", True),
        ("goal.updated", True),
        ("goal.deleted", False),
        ("goal.completed", False),
        ("heartbeat", False),
        ("runtime_terminal", False),
        ("artifact.registered", False),
        ("fact.published", False),
        ("receipt.replayed", False),
        ("step.finished", True),
        ("decision.released", True),
        ("decision.expired", True),
        ("decision.continue_required", True),
    ],
)
def test_relevant_event_allowlist_and_acknowledgement_boundary(
    client: TestClient, event_type: str, expected: bool
) -> None:
    project_id, _ = _create_project(client, f"event-{event_type}")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = 2, acknowledged_decision_event_seq = 1 WHERE id = ?",
            (project_id,),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, 2, ?, NULL, 'service:test', '2026-01-01T00:00:00Z', '{}')",
            (project_id, event_type),
        )
        assert decision_event_pending(conn, project_id, 1) is expected
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["decision_event_pending"] is expected

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET acknowledged_decision_event_seq = 2 WHERE id = ?", (project_id,)
        )
        assert decision_event_pending(conn, project_id, 2) is False
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["decision_event_pending"] is False


def test_project_summary_exposes_exact_revision_values_and_defaults_remain_compatible(
    client: TestClient,
) -> None:
    project_id, _ = _create_project(client)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision = 7, planning_revision = 5, event_seq = 9, "
            "acknowledged_knowledge_revision = 4, acknowledged_decision_event_seq = 8, "
            "decide_generation = 3 WHERE id = ?",
            (project_id,),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, 9, 'step.finished', NULL, 'service:test', '2026-01-01T00:00:00Z', '{}')",
            (project_id,),
        )

    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert {
        key: summary[key]
        for key in (
            "knowledge_revision",
            "planning_revision",
            "event_seq",
            "acknowledged_knowledge_revision",
            "acknowledged_decision_event_seq",
            "decide_generation",
            "decision_event_pending",
            "reconciliation_required_count",
        )
    } == {
        "knowledge_revision": 7,
        "planning_revision": 5,
        "event_seq": 9,
        "acknowledged_knowledge_revision": 4,
        "acknowledged_decision_event_seq": 8,
        "decide_generation": 3,
        "decision_event_pending": True,
        "reconciliation_required_count": 0,
    }

    fixture = ProjectSummary(
        id="fixture",
        title="fixture",
        status="active",
        bootstrap_enabled=True,
        created_at="2026-01-01T00:00:00Z",
        fact_count=1,
        intent_count=0,
        working_intent_count=0,
        unclaimed_intent_count=0,
        hint_count=0,
    )
    assert (
        fixture.knowledge_revision,
        fixture.planning_revision,
        fixture.event_seq,
        fixture.acknowledged_knowledge_revision,
        fixture.acknowledged_decision_event_seq,
        fixture.decide_generation,
        fixture.decision_event_pending,
        fixture.reconciliation_required_count,
    ) == (0, 0, 0, 0, 0, 0, False, 0)


def test_operator_mutation_after_decision_snapshot_changes_current_p_not_stored_input(
    client: TestClient,
) -> None:
    project_id, _ = _create_project(client)
    claim = client.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "snapshot-before-operator"},
        json={"worker": "planner", "trigger": "initial"},
    )
    assert claim.status_code == 200
    assert claim.headers["X-Rabbit-Planning-Revision"] == "0"

    created = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "operator mutation", "creator": "display"},
    )
    assert created.status_code == 201

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT planning_revision FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        execution = conn.execute(
            "SELECT input_planning_revision, input_snapshot_json FROM executions "
            "WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    assert project["planning_revision"] == 1
    assert execution["input_planning_revision"] == 0
    assert "operator mutation" not in execution["input_snapshot_json"]


def test_execute_conclude_keeps_its_single_authoritative_planning_increment(client: TestClient) -> None:
    project_id, _ = _create_project(client)
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "execute", "creator": "planner"},
    ).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim",
        headers={"Idempotency-Key": "execute-claim"},
        json={"worker": "executor"},
    )
    headers = {
        "Idempotency-Key": "execute-conclude",
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    before = _revisions(project_id)

    concluded = client.post(
        f"/projects/{project_id}/steps/{step['id']}/conclude",
        headers=headers,
        json={"worker": "executor", "description": "result"},
    )

    assert concluded.status_code == 200, concluded.text
    assert _revisions(project_id) == (before[0] + 1, before[1] + 1, before[2] + 1)
    assert [event["type"] for event in _events(project_id)].count("step.finished") == 1


def test_planning_routes_reject_missing_or_unknown_actor_at_the_route_boundary(
    client: TestClient,
) -> None:
    project_id, _ = _create_project(client)
    payload = {"from": ["origin"], "description": "unauthorized", "creator": "display"}

    unprotected = FastAPI()
    unprotected.include_router(steps_router.router)
    with TestClient(unprotected) as anonymous:
        missing = anonymous.post(f"/projects/{project_id}/steps", json=payload)

    def set_unknown_actor(request: Request) -> None:
        request.state.auth_kind = "unknown"
        request.state.actor_id = "unknown:actor"

    unknown_actor = FastAPI()
    unknown_actor.include_router(
        steps_router.router, dependencies=[Depends(set_unknown_actor)]
    )
    with TestClient(unknown_actor) as unknown:
        unrecognized = unknown.post(f"/projects/{project_id}/steps", json=payload)

    assert missing.status_code == unrecognized.status_code == 401
    assert _revisions(project_id) == (0, 0, 0)
