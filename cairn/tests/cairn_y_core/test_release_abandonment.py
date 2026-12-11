from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager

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


def test_heartbeat_cannot_revive_execution_released_after_identity_read(tmp_path, monkeypatch) -> None:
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
            original_lease = conn.execute(
                "SELECT lease_expires_at FROM executions WHERE id=?", (execution_id,),
            ).fetchone()[0]

        identity_read = threading.Event()
        release_committed = threading.Event()
        first_execution_read = True
        read_lock = threading.Lock()
        original_get_execution = steps_router.get_execution
        original_get_conn = db.get_conn
        connection_count = 0
        connection_lock = threading.Lock()

        class UnlockedHeartbeatConnection:
            def __init__(self, conn):
                self._conn = conn

            def execute(self, sql, parameters=()):
                if sql == "BEGIN IMMEDIATE":
                    return self._conn.execute("SELECT 1")
                return self._conn.execute(sql, parameters)

            def __getattr__(self, name):
                return getattr(self._conn, name)

        @contextmanager
        def interleaving_connections():
            nonlocal connection_count
            with original_get_conn() as conn:
                with connection_lock:
                    connection_count += 1
                    is_heartbeat = connection_count == 1
                yield UnlockedHeartbeatConnection(conn) if is_heartbeat else conn

        def paused_get_execution(conn, *args):
            nonlocal first_execution_read
            row = original_get_execution(conn, *args)
            with read_lock:
                pause = first_execution_read
                first_execution_read = False
            if pause:
                identity_read.set()
                assert release_committed.wait(timeout=5)
            return row

        monkeypatch.setattr(db, "get_conn", interleaving_connections)
        monkeypatch.setattr(steps_router, "get_execution", paused_get_execution)
        heartbeats = []
        heartbeat_thread = threading.Thread(target=lambda: heartbeats.append(client.post(
            f"/projects/{project_id}/steps/{step_id}/heartbeat",
            json={"worker": "A"},
            headers=_identity(claim) | {"Idempotency-Key": "heartbeat-A"},
        )))
        heartbeat_thread.start()
        assert identity_read.wait(timeout=5)

        released = client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            json={"worker": "A", "failure_reason": "invalid_output"},
            headers=_identity(claim) | {"Idempotency-Key": "release-A"},
        )
        assert released.status_code == 200
        release_committed.set()
        heartbeat_thread.join(timeout=5)

        assert not heartbeat_thread.is_alive()
        assert heartbeats[0].status_code == 409
        with original_get_conn() as conn:
            execution = conn.execute(
                "SELECT status,lease_expires_at FROM executions WHERE id=?", (execution_id,),
            ).fetchone()
        assert dict(execution) == {"status": "failed", "lease_expires_at": original_lease}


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


def test_claim_waits_for_release_and_then_succeeds(tmp_path, monkeypatch) -> None:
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

        release_has_lock = threading.Event()
        allow_release_write = threading.Event()
        original_get_execution = steps_router.get_execution

        def paused_get_execution(conn, *args):
            row = original_get_execution(conn, *args)
            assert conn.in_transaction
            release_has_lock.set()
            assert allow_release_write.wait(timeout=5)
            return row

        monkeypatch.setattr(steps_router, "get_execution", paused_get_execution)
        releases = []
        claims = []
        release_thread = threading.Thread(target=lambda: releases.append(client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            json={
                "worker": "A",
                "failure_reason": "invalid_output",
            },
            headers=_identity(claim_a) | {"Idempotency-Key": "release-A"},
        )))
        release_thread.start()
        assert release_has_lock.wait(timeout=5)

        claim_thread = threading.Thread(target=lambda: claims.append(client.post(
            f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "B"},
        )))
        claim_thread.start()
        time.sleep(0.1)
        assert claim_thread.is_alive()
        allow_release_write.set()
        release_thread.join(timeout=5)
        claim_thread.join(timeout=5)

        assert not release_thread.is_alive()
        assert not claim_thread.is_alive()
        assert releases[0].status_code == 200
        assert releases[0].json()["abandoned"] is False
        assert claims[0].status_code == 200
        with db.get_conn() as conn:
            step = conn.execute(
                "SELECT abandoned,worker FROM steps WHERE project_id=? AND id=?",
                (project_id, step_id),
            ).fetchone()
            live_executions = conn.execute(
                "SELECT COUNT(*) FROM executions WHERE project_id=? AND step_id=? "
                "AND status IN ('claimed','running')",
                (project_id, step_id),
            ).fetchone()[0]
        assert dict(step) == {"abandoned": 0, "worker": "B"}
        assert live_executions == 1


def test_same_worker_overlapping_release_gets_new_live_execution(tmp_path, monkeypatch) -> None:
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
        execution_a = claim_a.headers["x-rabbit-execution-id"]

        release_has_lock = threading.Event()
        allow_release_write = threading.Event()
        original_get_execution = steps_router.get_execution

        def paused_get_execution(conn, *args):
            row = original_get_execution(conn, *args)
            assert conn.in_transaction
            release_has_lock.set()
            assert allow_release_write.wait(timeout=5)
            return row

        monkeypatch.setattr(steps_router, "get_execution", paused_get_execution)
        releases = []
        claims = []
        release_thread = threading.Thread(target=lambda: releases.append(client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            json={
                "worker": "A",
                "failure_reason": "invalid_output",
            },
            headers=_identity(claim_a) | {"Idempotency-Key": "release-A"},
        )))
        release_thread.start()
        assert release_has_lock.wait(timeout=5)

        claim_thread = threading.Thread(target=lambda: claims.append(client.post(
            f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "A"},
        )))
        claim_thread.start()
        time.sleep(0.1)
        assert claim_thread.is_alive()
        allow_release_write.set()
        release_thread.join(timeout=5)
        claim_thread.join(timeout=5)

        assert releases[0].status_code == 200
        assert releases[0].json()["abandoned"] is False
        assert claims[0].status_code == 200
        execution_b = claims[0].headers["x-rabbit-execution-id"]
        assert execution_b != execution_a
        with db.get_conn() as conn:
            executions = {
                row["id"]: (row["status"], row["worker"])
                for row in conn.execute(
                    "SELECT id,status,worker FROM executions WHERE project_id=? AND step_id=?",
                    (project_id, step_id),
                )
            }
            step = conn.execute(
                "SELECT abandoned,worker FROM steps WHERE project_id=? AND id=?",
                (project_id, step_id),
            ).fetchone()
        assert executions[execution_a] == ("failed", "A")
        assert executions[execution_b] == ("claimed", "A")
        assert dict(step) == {"abandoned": 0, "worker": "A"}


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


def test_mixed_failures_leave_step_open_and_claimable(tmp_path, monkeypatch) -> None:
    with _client(tmp_path, monkeypatch) as client:
        project_id = client.post(
            "/projects", json={"title": "p", "origin": "o", "goal": "g"},
        ).json()["project"]["id"]
        step_id = client.post(
            f"/projects/{project_id}/steps",
            json={"from": ["origin"], "description": "work", "creator": "planner"},
        ).json()["id"]

        for index, reason in enumerate(
            ("result_persist_failed", "timeout", "invalid_output"), start=1,
        ):
            claim = client.post(
                f"/projects/{project_id}/steps/{step_id}/claim",
                json={"worker": f"worker-{index}"},
            )
            assert claim.status_code == 200
            released = client.post(
                f"/projects/{project_id}/steps/{step_id}/release",
                json={"worker": f"worker-{index}", "failure_reason": reason},
                headers=_identity(claim) | {"Idempotency-Key": f"release-{index}"},
            )
            assert released.status_code == 200
            assert released.json()["failure_count"] == index
            assert released.json()["abandoned"] is False

        explicit_claim = client.post(
            f"/projects/{project_id}/steps/{step_id}/claim",
            json={"worker": "operator"},
        )
        assert explicit_claim.status_code == 200
        assert explicit_claim.json()["abandoned"] is False
        assert explicit_claim.json()["worker"] == "operator"
