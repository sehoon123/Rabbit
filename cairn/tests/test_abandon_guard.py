from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from cairn.server import db
from cairn.server.app import app

TEST_INTERNAL_TOKEN = "cairn-core-test-token"


@pytest.fixture
def api_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "abandon-guard.db")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", TEST_INTERNAL_TOKEN)
    with TestClient(app, headers={"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN}) as client:
        yield client


def _project(api_client: TestClient) -> str:
    resp = api_client.post(
        "/projects",
        json={"title": "Guard", "origin": "https://target.example", "goal": "Verify guard"},
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["project"]["id"]


def _step(api_client: TestClient, pid: str, *, goal_id: str | None = None, description: str = "Probe"):
    body = {"from": ["origin"], "description": description, "creator": "planner"}
    if goal_id:
        body["goal_id"] = goal_id
    resp = api_client.post(f"/projects/{pid}/steps", json=body)
    assert resp.status_code == 201, resp.text
    return resp.json()["id"]


def test_commit_decide_abandon_guard_uses_current_state_and_allows_goal_deletion(
    api_client: TestClient,
) -> None:
    pid = _project(api_client)
    child = api_client.post(
        f"/projects/{pid}/goals", json={"description": "child", "parent_goal_id": "g001"},
    ).json()
    healthy_claimed = _step(api_client, pid, description="healthy in-flight")
    unclaimed = _step(api_client, pid, description="unclaimed obsolete")
    child_claimed = _step(api_client, pid, goal_id=child["id"], description="claimed in deleted subgoal")
    for sid, worker in ((healthy_claimed, "w1"), (child_claimed, "w2")):
        claim = api_client.post(f"/projects/{pid}/steps/{sid}/claim", json={"worker": worker})
        assert claim.status_code == 200, claim.text

    committed = api_client.post(
        f"/projects/{pid}/decide/commit",
        json={
            "worker": "planner",
            "steps": [],
            "step_updates": [
                {"id": healthy_claimed, "action": "abandon"},
                {"id": unclaimed, "action": "abandon"},
                {"id": child_claimed, "action": "abandon"},
            ],
            "sub_goals": [{"action": "delete", "id": child["id"]}],
        },
    )
    assert committed.status_code == 200, committed.text
    payload = committed.json()
    assert payload["skipped_abandons"] == [healthy_claimed]

    detail = api_client.get(f"/projects/{pid}").json()
    steps = {s["id"]: s for s in detail["steps"]}
    assert steps[healthy_claimed]["abandoned"] is False
    assert steps[healthy_claimed]["worker"] == "w1"
    assert steps[unclaimed]["abandoned"] is True
    assert steps[child_claimed]["abandoned"] is True


def test_commit_decide_guard_allows_retry_capped_claimed_step_abandon(
    api_client: TestClient,
) -> None:
    pid = _project(api_client)
    sid = _step(api_client, pid, description="failing worker")
    claim = api_client.post(f"/projects/{pid}/steps/{sid}/claim", json={"worker": "w1"})
    assert claim.status_code == 200
    with db.get_conn() as conn:
        conn.execute("UPDATE steps SET failure_count=2 WHERE project_id=? AND id=?", (pid, sid))

    committed = api_client.post(
        f"/projects/{pid}/decide/commit",
        json={
            "worker": "planner",
            "steps": [],
            "step_updates": [{"id": sid, "action": "abandon"}],
            "sub_goals": [],
        },
    )
    assert committed.status_code == 200, committed.text
    assert committed.json()["skipped_abandons"] == []
    detail = api_client.get(f"/projects/{pid}").json()
    assert detail["steps"][0]["abandoned"] is True
