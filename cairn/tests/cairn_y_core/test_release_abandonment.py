from __future__ import annotations

from fastapi.testclient import TestClient

from cairn.server import db
from cairn.server.app import app
from conftest import configure_authenticated_test_client


def _client(tmp_path, monkeypatch) -> TestClient:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "release-race.db")
    return TestClient(app, headers=configure_authenticated_test_client(monkeypatch))


def _identity(response) -> dict[str, str]:
    return {
        "X-Rabbit-Execution-Id": response.headers["x-rabbit-execution-id"],
        "X-Rabbit-Project-Epoch": "0",
        "X-Rabbit-Generation": response.headers["x-rabbit-generation"],
    }


def test_stale_release_cannot_abandon_a_newer_claim(tmp_path, monkeypatch) -> None:
    with _client(tmp_path, monkeypatch) as client:
        project_id = client.post(
            "/projects", json={"title": "p", "origin": "o", "goal": "g"},
        ).json()["project"]["id"]
        step_id = client.post(
            f"/projects/{project_id}/steps",
            json={"from": ["origin"], "description": "work", "creator": "planner"},
        ).json()["id"]

        claim_a = client.post(
            f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "A"},
        )
        identity_a = _identity(claim_a)
        released = client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            json={
                "worker": "A",
                "failure_reason": "invalid_output",
                "abandon_at_failure_count": 2,
            },
            headers=identity_a | {"Idempotency-Key": "release-A"},
        )
        assert released.status_code == 200
        assert released.json()["failure_count"] == 1
        assert released.json()["abandoned"] is False

        claim_b = client.post(
            f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "B"},
        )
        assert claim_b.status_code == 200
        identity_b = _identity(claim_b)

        stale_release = client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            json={
                "worker": "A",
                "failure_reason": "invalid_output",
                "abandon_at_failure_count": 2,
            },
            headers=identity_a | {"Idempotency-Key": "stale-release-A"},
        )
        assert stale_release.status_code == 409

        fact = client.post(
            f"/projects/{project_id}/steps/{step_id}/facts",
            json={
                "description": "B did real work",
                "kind": "observation",
                "source_fact_ids": [],
                "artifact_ids": [],
            },
            headers=identity_b | {"Idempotency-Key": "fact-B"},
        )
        assert fact.status_code == 201
        finished = client.post(
            f"/projects/{project_id}/steps/{step_id}/finish",
            json={"outcome_fact_id": fact.json()["id"]},
            headers=identity_b | {"Idempotency-Key": "finish-B"},
        )
        assert finished.status_code == 200
        assert finished.json()["to"] == fact.json()["id"]
        assert finished.json()["concluded_at"] is not None
        assert finished.json()["abandoned"] is False


def test_release_abandons_at_failure_limit_in_same_response(tmp_path, monkeypatch) -> None:
    with _client(tmp_path, monkeypatch) as client:
        project_id = client.post(
            "/projects", json={"title": "p", "origin": "o", "goal": "g"},
        ).json()["project"]["id"]
        step_id = client.post(
            f"/projects/{project_id}/steps",
            json={"from": ["origin"], "description": "work", "creator": "planner"},
        ).json()["id"]
        claim = client.post(
            f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "A"},
        )

        released = client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            json={
                "worker": "A",
                "failure_reason": "invalid_output",
                "abandon_at_failure_count": 1,
            },
            headers=_identity(claim) | {"Idempotency-Key": "release-A"},
        )

        assert released.status_code == 200
        assert released.json()["failure_count"] == 1
        assert released.json()["abandoned"] is True
        assert released.json()["worker"] is None
