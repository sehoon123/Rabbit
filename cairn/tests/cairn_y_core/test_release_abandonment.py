from __future__ import annotations

import sqlite3
import threading

import pytest
from fastapi.testclient import TestClient

from cairn.server import db
from cairn.server.app import app
from cairn.server.routers import steps as steps_router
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


def test_release_guard_and_writes_block_a_concurrent_claim(tmp_path, monkeypatch) -> None:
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

        guard_read = threading.Event()
        allow_release_write = threading.Event()
        original_get_execution = steps_router.get_execution

        def paused_get_execution(conn, *args):
            row = original_get_execution(conn, *args)
            assert conn.in_transaction
            guard_read.set()
            assert allow_release_write.wait(timeout=5)
            return row

        monkeypatch.setattr(steps_router, "get_execution", paused_get_execution)
        responses = []
        release_thread = threading.Thread(
            target=lambda: responses.append(client.post(
                f"/projects/{project_id}/steps/{step_id}/release",
                json={
                    "worker": "A",
                    "failure_reason": "invalid_output",
                    "abandon_at_failure_count": 3,
                },
                headers=_identity(claim_a) | {"Idempotency-Key": "release-A"},
            )),
        )
        release_thread.start()
        assert guard_read.wait(timeout=5)

        assert db._db_path is not None
        competing_conn = sqlite3.connect(db._db_path, timeout=0)
        try:
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                competing_conn.execute("BEGIN IMMEDIATE")
        finally:
            competing_conn.close()
            allow_release_write.set()

        release_thread.join(timeout=5)
        assert not release_thread.is_alive()
        assert responses[0].status_code == 200

        claim_b = client.post(
            f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "B"},
        )
        assert claim_b.status_code == 200
        assert claim_b.json()["worker"] == "B"
        with db.get_conn() as conn:
            execution_a = conn.execute(
                "SELECT status FROM executions WHERE id=?",
                (claim_a.headers["x-rabbit-execution-id"],),
            ).fetchone()
            execution_b = conn.execute(
                "SELECT status,worker FROM executions WHERE id=?",
                (claim_b.headers["x-rabbit-execution-id"],),
            ).fetchone()
        assert execution_a["status"] == "failed"
        assert dict(execution_b) == {"status": "claimed", "worker": "B"}


def test_release_refuses_an_expired_execution_lease(tmp_path, monkeypatch) -> None:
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
        execution_id = claim.headers["x-rabbit-execution-id"]
        with db.get_conn() as conn:
            conn.execute(
                "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?",
                (execution_id,),
            )

        released = client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            json={
                "worker": "A",
                "failure_reason": "invalid_output",
                "abandon_at_failure_count": 1,
            },
            headers=_identity(claim) | {"Idempotency-Key": "release-expired-A"},
        )

        assert released.status_code == 409
        with db.get_conn() as conn:
            execution = conn.execute(
                "SELECT status FROM executions WHERE id=?", (execution_id,),
            ).fetchone()
            step = conn.execute(
                "SELECT worker,failure_count,abandoned FROM steps WHERE project_id=? AND id=?",
                (project_id, step_id),
            ).fetchone()
        assert execution["status"] == "claimed"
        assert dict(step) == {"worker": "A", "failure_count": None, "abandoned": 0}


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
