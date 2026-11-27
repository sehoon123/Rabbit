from __future__ import annotations

import json

from fastapi.testclient import TestClient
import pytest

from cairn.server import db
from cairn.server.app import app
from cairn.server.services import next_step_id, utcnow
from conftest import configure_authenticated_test_client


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


def _project(client: TestClient, key: str = "lifecycle-project") -> str:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": key},
        json={"title": "lifecycle", "origin": "start", "goal": "finish"},
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"]


def _step(project_id: str, description: str = "inspect") -> str:
    with db.get_conn() as conn:
        step_id = next_step_id(conn, project_id)
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at) "
            "VALUES (?, ?, ?, 'decider', ?)",
            (step_id, project_id, description, utcnow()),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) "
            "VALUES (?, ?, 'origin')",
            (step_id, project_id),
        )
    return step_id


def _status(
    client: TestClient, project_id: str, status: str, key: str, epoch: int
):
    return client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": key,
            "X-Rabbit-Expected-Project-Epoch": str(epoch),
        },
        json={"status": status},
    )


def _claim(client: TestClient, project_id: str, step_id: str, key: str):
    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": key},
        json={"worker": "executor"},
    )
    assert response.status_code == 200, response.text
    return response


def _identity_headers(claim, key: str) -> dict[str, str]:
    return {
        "Idempotency-Key": key,
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }


def _expire(execution_ids: list[str]) -> None:
    with db.get_conn() as conn:
        conn.executemany(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            [(execution_id,) for execution_id in execution_ids],
        )


def test_single_expiry_is_atomic_idempotent_and_blocks_reclaim(client: TestClient) -> None:
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "single-expiry-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    _expire([execution_id])

    assert client.get(f"/projects/{project_id}").status_code == 200
    assert client.get(f"/projects/{project_id}").status_code == 200

    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, finished_at, revoked_at, reason, cleanup_confirmed "
            "FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, last_heartbeat_at, "
            "reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        project = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        events = conn.execute(
            "SELECT event_seq, type, execution_id, payload_json FROM events "
            "WHERE project_id = ? ORDER BY event_seq",
            (project_id,),
        ).fetchall()

    assert tuple(execution) == (
        "expired",
        execution["finished_at"],
        execution["revoked_at"],
        "lease_expired",
        0,
    )
    assert execution["finished_at"] and execution["revoked_at"]
    assert tuple(step) == (2, None, None, None, 1)
    assert project["event_seq"] == 2
    assert [(event["event_seq"], event["type"]) for event in events] == [
        (1, "execution.claimed"),
        (2, "execution.expired"),
    ]
    assert events[-1]["execution_id"] == execution_id
    assert json.loads(events[-1]["payload_json"]) == {
        "step_id": step_id,
        "reason": "lease_expired",
    }
    reclaim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "blocked-reclaim"},
        json={"worker": "executor"},
    )
    assert reclaim.status_code == 409


def test_legacy_timestamp_cleanup_cannot_clear_strict_active_execution(
    client: TestClient,
) -> None:
    project_id = _project(client, "strict-pointer-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "strict-pointer-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET last_heartbeat_at = '2000-01-01T00:00:00Z' "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        )

    client.get(f"/projects/{project_id}")

    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    assert tuple(step) == (1, execution_id, "executor", 0)
    assert execution["status"] == "claimed"


def test_expiry_fences_matching_pointer_after_display_worker_is_cleared(
    client: TestClient,
) -> None:
    project_id = _project(client, "expiry-cleared-worker")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "expiry-cleared-worker-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET worker = NULL WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        )
    _expire([execution_id])

    client.get(f"/projects/{project_id}")

    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert execution["status"] == "expired"
    assert tuple(step) == (2, None, None, 1)


def test_stop_fences_matching_pointer_after_display_worker_is_cleared(
    client: TestClient,
) -> None:
    project_id = _project(client, "stop-cleared-worker")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "stop-cleared-worker-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET worker = NULL WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        )

    response = _status(client, project_id, "stopped", "stop-cleared-worker-status", 0)

    assert response.status_code == 200
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(execution) == ("cancelled", "project_stopped")
    assert tuple(step) == (2, None, None, 1)


def test_expiry_never_clears_a_different_execution_pointer(client: TestClient) -> None:
    project_id = _project(client, "expiry-successor-pointer")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "expiry-successor-pointer-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    successor_id = "00000000-0000-4000-8000-000000000099"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET generation = 2, active_execution_id = ?, worker = 'successor' "
            "WHERE project_id = ? AND id = ?",
            (successor_id, project_id, step_id),
        )
    _expire([execution_id])

    client.get(f"/projects/{project_id}")

    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert execution["status"] == "expired"
    assert tuple(step) == (2, successor_id, "successor", 0)


def test_multiple_expiries_receive_unique_monotonic_event_sequences(client: TestClient) -> None:
    project_id = _project(client, "multiple-expiry-project")
    step_ids = [_step(project_id, f"inspect-{index}") for index in range(2)]
    claims = [
        _claim(client, project_id, step_id, f"multiple-expiry-claim-{index}")
        for index, step_id in enumerate(step_ids)
    ]
    execution_ids = [claim.headers["X-Rabbit-Execution-Id"] for claim in claims]
    _expire(execution_ids)

    client.get(f"/projects/{project_id}")

    with db.get_conn() as conn:
        expired = conn.execute(
            "SELECT event_seq, execution_id FROM events WHERE project_id = ? "
            "AND type = 'execution.expired' ORDER BY event_seq",
            (project_id,),
        ).fetchall()
        steps = conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id = ? "
            "ORDER BY id",
            (project_id,),
        ).fetchall()
    assert [row["event_seq"] for row in expired] == [3, 4]
    assert {row["execution_id"] for row in expired} == set(execution_ids)
    assert [tuple(row) for row in steps] == [(2, 1), (2, 1)]


def test_expired_tuple_mutations_are_generic_conflicts_without_domain_changes(
    client: TestClient,
) -> None:
    project_id = _project(client, "late-tuple-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "late-tuple-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    _expire([execution_id])
    client.get(f"/projects/{project_id}")

    with db.get_conn() as conn:
        before = {
            "facts": conn.execute("SELECT COUNT(*) FROM facts").fetchone()[0],
            "findings": conn.execute("SELECT COUNT(*) FROM findings").fetchone()[0],
            "counter": conn.execute(
                "SELECT COALESCE(MAX(value), 0) FROM scoped_counters "
                "WHERE project_id = ? AND kind = 'fact'",
                (project_id,),
            ).fetchone()[0],
            "project": tuple(
                conn.execute(
                    "SELECT knowledge_revision, planning_revision, event_seq, project_epoch "
                    "FROM projects WHERE id = ?",
                    (project_id,),
                ).fetchone()
            ),
            "step": tuple(
                conn.execute(
                    "SELECT generation, active_execution_id, reconciliation_required "
                    "FROM steps WHERE project_id = ? AND id = ?",
                    (project_id, step_id),
                ).fetchone()
            ),
        }

    responses = [
        client.post(
            f"/projects/{project_id}/steps/{step_id}/heartbeat",
            headers=_identity_headers(claim, "late-heartbeat"),
            json={"worker": "executor"},
        ),
        client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            headers=_identity_headers(claim, "late-release"),
            json={"worker": "executor"},
        ),
        client.post(
            f"/projects/{project_id}/steps/{step_id}/conclude",
            headers=_identity_headers(claim, "late-conclude"),
            json={
                "worker": "executor",
                "description": "must not persist",
                "finding": {
                    "title": "must not persist",
                    "description": "must not persist",
                    "severity": "high",
                },
            },
        ),
    ]
    assert [response.status_code for response in responses] == [409, 409, 409]
    assert all(response.json()["detail"] == "Execute identity is not current" for response in responses)

    with db.get_conn() as conn:
        after = {
            "facts": conn.execute("SELECT COUNT(*) FROM facts").fetchone()[0],
            "findings": conn.execute("SELECT COUNT(*) FROM findings").fetchone()[0],
            "counter": conn.execute(
                "SELECT COALESCE(MAX(value), 0) FROM scoped_counters "
                "WHERE project_id = ? AND kind = 'fact'",
                (project_id,),
            ).fetchone()[0],
            "project": tuple(
                conn.execute(
                    "SELECT knowledge_revision, planning_revision, event_seq, project_epoch "
                    "FROM projects WHERE id = ?",
                    (project_id,),
                ).fetchone()
            ),
            "step": tuple(
                conn.execute(
                    "SELECT generation, active_execution_id, reconciliation_required "
                    "FROM steps WHERE project_id = ? AND id = ?",
                    (project_id, step_id),
                ).fetchone()
            ),
        }
    assert after == before


def test_stop_fences_active_execution_and_is_idempotent(client: TestClient) -> None:
    project_id = _project(client, "stop-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "stop-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    stopped = _status(client, project_id, "stopped", "stop-project-status", 0)
    repeated = _status(client, project_id, "stopped", "stop-project-status", 0)
    assert stopped.status_code == repeated.status_code == 200

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, finished_at, revoked_at, reason, cleanup_confirmed "
            "FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, last_heartbeat_at, "
            "reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        events = conn.execute(
            "SELECT event_seq, type FROM events WHERE project_id = ? ORDER BY event_seq",
            (project_id,),
        ).fetchall()

    assert tuple(project) == ("stopped", 1, 3)
    assert execution["status"] == "cancelled"
    assert execution["finished_at"] and execution["revoked_at"]
    assert execution["reason"] == "project_stopped"
    assert execution["cleanup_confirmed"] == 0
    assert tuple(step) == (2, None, None, None, 1)
    assert [tuple(event) for event in events] == [
        (1, "execution.claimed"),
        (2, "execution.cancelled"),
        (3, "project.stopped"),
    ]
    assert _status(client, project_id, "active", "stop-project-resume", 1).status_code == 409


def test_stop_preserves_succeeded_fact_and_finding_and_dirty_resume_rejects(
    client: TestClient,
) -> None:
    project_id = _project(client, "succeeded-stop-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "succeeded-stop-claim")
    conclusion = client.post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers=_identity_headers(claim, "succeeded-stop-conclude"),
        json={
            "worker": "executor",
            "description": "durable result",
            "finding": {
                "title": "durable finding",
                "description": "bounded evidence",
                "severity": "high",
            },
        },
    )
    assert conclusion.status_code == 200, conclusion.text
    with db.get_conn() as conn:
        before = (
            [tuple(row) for row in conn.execute("SELECT id, description FROM facts ORDER BY id")],
            [tuple(row) for row in conn.execute("SELECT id, title FROM findings ORDER BY id")],
        )

    assert _status(client, project_id, "stopped", "succeeded-stop-status", 0).status_code == 200
    assert _status(client, project_id, "active", "succeeded-resume-status", 1).status_code == 409

    with db.get_conn() as conn:
        after = (
            [tuple(row) for row in conn.execute("SELECT id, description FROM facts ORDER BY id")],
            [tuple(row) for row in conn.execute("SELECT id, title FROM findings ORDER BY id")],
        )
        execution = conn.execute(
            "SELECT status, cleanup_confirmed FROM executions"
        ).fetchone()
    assert after == before
    assert tuple(execution) == ("succeeded", 0)


def test_clean_stop_resume_increments_epoch_once_per_transition(client: TestClient) -> None:
    project_id = _project(client, "clean-resume-project")

    assert _status(client, project_id, "stopped", "clean-stop", 0).status_code == 200
    assert _status(client, project_id, "stopped", "clean-stop", 0).status_code == 200
    assert _status(client, project_id, "active", "clean-resume", 1).status_code == 200
    assert _status(client, project_id, "active", "clean-resume", 1).status_code == 200

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        events = conn.execute(
            "SELECT event_seq, type FROM events WHERE project_id = ? ORDER BY event_seq",
            (project_id,),
        ).fetchall()
    assert tuple(project) == ("active", 2, 2)
    assert [tuple(event) for event in events] == [
        (1, "project.stopped"),
        (2, "project.resumed"),
    ]


@pytest.mark.parametrize("dirty_kind", ["active", "uncertain", "reconciliation"])
def test_resume_rejects_each_dirty_lifecycle_state(
    client: TestClient, dirty_kind: str
) -> None:
    project_id = _project(client, f"dirty-resume-{dirty_kind}")
    step_id = _step(project_id)
    assert _status(
        client, project_id, "stopped", f"dirty-stop-{dirty_kind}", 0
    ).status_code == 200

    with db.get_conn() as conn:
        if dirty_kind == "reconciliation":
            conn.execute(
                "UPDATE steps SET reconciliation_required = 1 WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            )
        else:
            status = "claimed" if dirty_kind == "active" else "uncertain"
            cleanup_confirmed = 0 if dirty_kind == "active" else 1
            conn.execute(
                "INSERT INTO executions "
                "(execution_id, project_id, kind, step_id, worker, owner_actor, project_epoch, "
                "generation, status, lease_expires_at, cleanup_confirmed) "
                "VALUES (?, ?, 'execute', ?, 'executor', 'service:dispatcher', 1, 1, ?, ?, ?)",
                (
                    f"00000000-0000-4000-8000-00000000000{1 if dirty_kind == 'active' else 2}",
                    project_id,
                    step_id,
                    status,
                    "2099-01-01T00:00:00Z",
                    cleanup_confirmed,
                ),
            )

    response = _status(client, project_id, "active", f"dirty-resume-{dirty_kind}", 1)
    assert response.status_code == 409
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
    assert tuple(project) == ("stopped", 1)


def test_expiry_rolls_back_all_fences_when_event_serialization_fails(
    client: TestClient, monkeypatch
) -> None:
    from cairn.server import services

    project_id = _project(client, "expiry-rollback-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "expiry-rollback-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    _expire([execution_id])

    def fail_json(*_args, **_kwargs):
        raise RuntimeError("injected expiry event failure")

    monkeypatch.setattr(services.json, "dumps", fail_json)
    with pytest.raises(RuntimeError, match="injected expiry event failure"):
        client.get(f"/projects/{project_id}")

    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, finished_at, revoked_at, reason FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        project = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
    assert tuple(execution) == ("claimed", None, None, None)
    assert tuple(step) == (1, execution_id, 0)
    assert project["event_seq"] == 1


def test_stop_rolls_back_epoch_execution_step_and_events_on_failure(
    client: TestClient, monkeypatch
) -> None:
    from cairn.server.routers import projects

    project_id = _project(client, "stop-rollback-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "stop-rollback-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    def fail_clear(*_args, **_kwargs):
        raise RuntimeError("injected stop failure")

    monkeypatch.setattr(projects, "clear_project_decide", fail_clear)
    with pytest.raises(RuntimeError, match="injected stop failure"):
        _status(client, project_id, "stopped", "stop-rollback-status", 0)

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, revoked_at FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(project) == ("active", 0, 1)
    assert tuple(execution) == ("claimed", None)
    assert tuple(step) == (1, execution_id, 0)
