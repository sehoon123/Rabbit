from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from cairn.dispatcher.contracts import validate_decide_payload, validate_execute_payload
from cairn.server import db
from cairn.server.app import app
from conftest import configure_authenticated_test_client


@pytest.fixture
def client(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "core.db")
    with TestClient(app, headers=configure_authenticated_test_client(monkeypatch)) as value:
        yield value


def project(client):
    response = client.post("/projects", json={"title": "p", "origin": "o", "goal": "g"})
    assert response.status_code == 201
    return response.json()["project"]["id"]


def test_project_goal_hint_and_fact_graph_crud(client):
    project_id = project(client)
    hint = client.post(f"/projects/{project_id}/hints", json={"content": "look", "creator": "human"})
    assert hint.status_code == 201
    goal = client.post(f"/projects/{project_id}/goals", json={"description": "sub", "creator": "planner"})
    assert goal.status_code == 201
    detail = client.get(f"/projects/{project_id}").json()
    assert [fact["id"] for fact in detail["facts"]] == ["origin"]
    assert len(detail["goals"]) == 2 and detail["hints"][0]["content"] == "look"


def test_execution_claim_running_publish_finish(client):
    project_id = project(client)
    made = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "work", "creator": "planner"
    })
    step_id = made.json()["id"]
    claim = client.post(f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "pi"})
    assert claim.status_code == 200
    headers = {key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")}
    beat = client.post(f"/projects/{project_id}/steps/{step_id}/heartbeat", headers=headers, json={"worker": "pi"})
    assert beat.status_code == 200
    fact = client.post(f"/projects/{project_id}/steps/{step_id}/facts", headers=headers, json={
        "description": "done", "kind": "observation", "source_fact_ids": ["origin"], "artifact_ids": []
    })
    assert fact.status_code == 201
    finished = client.post(f"/projects/{project_id}/steps/{step_id}/finish", headers=headers,
                           json={"outcome_fact_id": fact.json()["id"]})
    assert finished.status_code == 200 and finished.json()["to"] == fact.json()["id"]


def test_publish_not_observed_fact_uses_negative_result_kind(client):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "bounded check", "creator": "planner"
    }).json()
    claim = client.post(f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "pi"})
    headers = {key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")}

    response = client.post(f"/projects/{project_id}/steps/{step['id']}/facts", headers=headers, json={
        "description": "The expected response was not observed in the bounded check.",
        "kind": "observation",
        "source_fact_ids": ["origin"],
        "artifact_ids": [],
        "test_result": "not_observed",
    })

    assert response.status_code == 201
    assert response.json()["test_result"] == "not_observed"
    assert response.json()["kind"] == "negative_result"


def test_step_claim_requires_open_step_and_active_goal(client):
    project_id = project(client)
    goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    client.post(f"/projects/{project_id}/goals/{goal_id}/complete", json={
        "from": ["origin"], "description": "done", "worker": "planner"
    })
    response = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "late", "creator": "planner", "goal_id": goal_id
    })
    assert response.status_code == 403


def test_contracts_accept_simple_decide_and_execute():
    kind, data = validate_decide_payload({"steps": [{"from": ["origin"], "description": "x"}]}, True, 3)
    assert kind == "steps" and data["steps"][0]["description"] == "x"
    assert validate_execute_payload({"description": "observed"}) == ("fact", {"description": "observed"})
    assert validate_execute_payload({
        "description": "not observed in scope",
        "test_result": "not_observed",
        "test": {"key": "bounded-check", "question": "Was it present?", "condition_fact_ids": ["origin"]},
    }) == ("fact", {
        "description": "not observed in scope",
        "test_result": "not_observed",
        "test": {"key": "bounded-check", "question": "Was it present?", "condition_fact_ids": ["origin"]},
    })


def test_parallel_claims_are_independent(client):
    project_id = project(client)
    ids = []
    for description in ("a", "b"):
        ids.append(client.post(f"/projects/{project_id}/steps", json={
            "from": ["origin"], "description": description, "creator": "planner"
        }).json()["id"])
    claims = [client.post(f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": f"w{i}"})
              for i, step_id in enumerate(ids)]
    assert all(response.status_code == 200 for response in claims)
