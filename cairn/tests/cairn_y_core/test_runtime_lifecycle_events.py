from __future__ import annotations

from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import sys
import time

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest
import requests
from pydantic import TypeAdapter, ValidationError

from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import (
    CairnClient,
    ExecuteIdentity,
    validate_execute_execution_state_response,
)
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorStore
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.runtime_terminal import CleanupAttempt
from cairn.server import cleanup_recovery, db, services
from cairn.server.app import app
from cairn.server.models import ProjectSummary, RuntimeLifecycleEventRequest
from cairn.server.routers import runtime_events
from cairn.server.services import next_step_id, utcnow
from cairn.server.step_admission import EXECUTE_CANDIDATE_SQL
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


def _project(client: TestClient, key: str = "runtime-event-project") -> str:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": key},
        json={"title": "runtime events", "origin": "start", "goal": "finish"},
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


def _identity(claim, key: str) -> dict[str, str]:
    return {
        "Idempotency-Key": key,
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }


def _path(project_id: str, claim) -> str:
    return (
        f"/projects/{project_id}/executions/"
        f"{claim.headers['X-Rabbit-Execution-Id']}/events"
    )


def _terminal(runtime_seq: int, **changes) -> dict:
    payload = {"outcome": "settled", "exit_code": 0, "reason": None}
    payload.update(changes.pop("payload", {}))
    return {"runtime_seq": runtime_seq, "type": "runtime_terminal", "payload": payload} | changes


def _cleanup(runtime_seq: int, **changes) -> dict:
    payload = {
        "supervisor_id": "host-supervisor",
        "processes_remaining": 0,
        "reaped": True,
        "pipes_drained": True,
        "note": "process tree observed stopped",
    }
    payload.update(changes.pop("payload", {}))
    return {"runtime_seq": runtime_seq, "type": "cleanup_confirmed", "payload": payload} | changes


def _conclude(client: TestClient, project_id: str, step_id: str, claim, key: str) -> None:
    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers=_identity(claim, key),
        json={"worker": "executor", "description": "durable result"},
    )
    assert response.status_code == 200, response.text


def _release(client: TestClient, project_id: str, step_id: str, claim, key: str) -> None:
    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers=_identity(claim, key),
        json={"worker": "executor"},
    )
    assert response.status_code == 200, response.text


def _terminal_attempt(
    client: TestClient, project_id: str, step_id: str, index: int, outcome: str, reason: str,
    *, release_reason: str | None = None,
):
    claim = _claim(client, project_id, step_id, f"breaker-claim-{index}")
    _release(client, project_id, step_id, claim, f"breaker-release-{index}")
    if release_reason is not None:
        with db.get_conn() as conn:
            conn.execute(
                "UPDATE executions SET reason=? WHERE execution_id=?",
                (release_reason, claim.headers["X-Rabbit-Execution-Id"]),
            )
    terminal = client.post(
        _path(project_id, claim),
        headers=_identity(claim, f"breaker-terminal-{index}"),
        json=_terminal(1, payload={"outcome": outcome, "exit_code": 1, "reason": reason}),
    )
    assert terminal.status_code == 200, terminal.text
    cleanup = client.post(
        _path(project_id, claim),
        headers=_identity(claim, f"breaker-cleanup-{index}"),
        json=_cleanup(2),
    )
    assert cleanup.status_code == 200, cleanup.text
    return claim


def _runtime_storage_state(project_id: str, execution_id: str) -> tuple:
    with db.get_conn() as conn:
        return (
            tuple(conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id=?",
                (project_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT status, cleanup_confirmed FROM executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()),
            tuple(tuple(row) for row in conn.execute(
                "SELECT event_seq, typeof(type), type, typeof(payload_json), payload_json "
                "FROM events WHERE execution_id=? OR execution_id=CAST(? AS BLOB) ORDER BY event_seq",
                (execution_id, execution_id),
            ).fetchall()),
            tuple(tuple(row) for row in conn.execute(
                "SELECT submission_key, typeof(submission_key), method, path, status_code, "
                "typeof(response_body_json), response_body_json, typeof(response_meta_json), "
                "response_meta_json FROM receipts WHERE execution_id=? ORDER BY rowid",
                (execution_id,),
            ).fetchall()),
        )


@pytest.mark.parametrize("by_goal", [False, True])
def test_completion_cancels_execute_and_preserves_unconfirmed_cleanup(client, by_goal):
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "complete-execute-claim")
    root = f"/projects/{project_id}"
    complete = f"{root}/complete"
    if by_goal:
        goal_id = client.get(root).json()["goals"][0]["id"]
        complete = f"{root}/goals/{goal_id}/complete"
    result = client.post(complete, json={"from": ["origin"], "description": "done", "worker": "operator"})
    assert result.status_code == 200, result.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason, cleanup_confirmed FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        step = conn.execute(
            "SELECT active_execution_id, worker, reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(execution) == ("cancelled", "project_completed", 0)
    assert tuple(step) == (None, None, 1)

    reopen = {"description": "more", "creator": "operator"}
    assert client.post(f"{root}/reopen", json=reopen).status_code == 409
    assert client.delete(root).status_code == 409
    assert client.get("/projects").json()[0]["execution_cleanup_pending"] is True

    path = _path(project_id, claim)
    terminal = client.post(path, headers=_identity(claim, "complete-terminal"), json=_terminal(1))
    assert terminal.status_code == 200, terminal.text
    cleanup = client.post(path, headers=_identity(claim, "complete-cleanup"), json=_cleanup(2))
    assert cleanup.status_code == 200, cleanup.text
    assert client.get("/projects").json()[0]["execution_cleanup_pending"] is False
    assert client.post(f"{root}/reopen", json=reopen).status_code == 200


@pytest.mark.parametrize("by_goal", [False, True], ids=["project-complete", "goal-complete"])
def test_complete_rejects_cancelling_an_execute_with_published_facts(client, by_goal):
    project_id = _project(client)
    root = f"/projects/{project_id}"
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "partial-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    published = client.post(
        f"{root}/steps/{step_id}/facts", headers=_identity(claim, "partial-fact"),
        json={"description": "partial result", "kind": "inference", "source_fact_ids": ["origin"], "artifact_ids": []},
    )
    assert published.status_code == 200, published.text
    before = client.get(root).json()
    before_runtime = _runtime_storage_state(project_id, execution_id)
    path = f"{root}/goals/{before['goals'][0]['id']}/complete" if by_goal else f"{root}/complete"
    completion = {"from": ["origin"], "description": "done", "worker": "operator"}

    rejected = client.post(path, json=completion)

    assert rejected.status_code == 409, rejected.text
    assert client.get(root).json() == before
    assert _runtime_storage_state(project_id, execution_id) == before_runtime
    # A published Fact is not by itself a blocker: only cancelling its still-open Execute is.
    _conclude(client, project_id, step_id, claim, "finish-partial")
    completed = client.post(path, json=completion)
    assert completed.status_code == 200, completed.text


@pytest.mark.parametrize("operation", ["complete", "stop"])
@pytest.mark.parametrize("damage", ["cleared", "foreign", "missing-step", "older-generation"])
def test_project_cancellation_rolls_back_on_inconsistent_execute_step(client, operation, damage):
    project_id = _project(client)
    root = f"/projects/{project_id}"
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "inconsistent-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        if damage == "missing-step":
            conn.execute("PRAGMA foreign_keys=OFF")
            conn.execute("DELETE FROM steps WHERE project_id=? AND id=?", (project_id, step_id))
        else:
            conn.execute(
                "UPDATE steps SET active_execution_id=?, generation=generation-? WHERE project_id=? AND id=?",
                ("foreign" if damage == "foreign" else None, int(damage == "older-generation"), project_id, step_id),
            )
    before = client.get(root).json()
    before_runtime = _runtime_storage_state(project_id, execution_id)
    with pytest.raises(RuntimeError, match="during cancellation"):
        if operation == "complete":
            client.post(f"{root}/complete", json={"from": ["origin"], "description": "done", "worker": "operator"})
        else:
            _status(client, project_id, "stopped", "inconsistent-stop", 0)
    assert client.get(root).json() == before
    assert _runtime_storage_state(project_id, execution_id) == before_runtime
    with db.get_conn() as conn:
        assert conn.execute("SELECT 1 FROM receipts WHERE submission_key='inconsistent-stop'").fetchone() is None


@pytest.mark.parametrize("successor_id", ["successor", None])
def test_project_cancellation_preserves_a_fenced_successor_step(client, successor_id):
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "successor-claim")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET generation=generation+1, active_execution_id=?, worker='next' "
            "WHERE project_id=? AND id=?", (successor_id, project_id, step_id),
        )
        before = tuple(conn.execute("SELECT * FROM steps WHERE project_id=? AND id=?", (project_id, step_id)).fetchone())
    assert _status(client, project_id, "stopped", "successor-stop", 0).status_code == 200
    with db.get_conn() as conn:
        assert tuple(conn.execute("SELECT * FROM steps WHERE project_id=? AND id=?", (project_id, step_id)).fetchone()) == before
        assert conn.execute(
            "SELECT status FROM executions WHERE execution_id=?", (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == "cancelled"


@pytest.mark.parametrize("live_sibling", [False, True])
def test_completed_project_reopens_only_after_exact_offline_attestation(client, monkeypatch, live_sibling):
    project_id = _project(client)
    root = f"/projects/{project_id}"
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "attest-completed-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    complete = client.post(f"{root}/complete", json={"from": ["origin"], "description": "done", "worker": "operator"})
    assert complete.status_code == 200, complete.text
    reopen = {"description": "more", "creator": "operator"}
    assert client.post(f"{root}/reopen", json=reopen).status_code == 409
    with db.get_conn() as conn:
        finished_at = conn.execute("SELECT finished_at FROM executions WHERE execution_id=?", (execution_id,)).fetchone()[0]
        if live_sibling:
            conn.execute(
                "INSERT INTO executions(execution_id,project_id,kind,worker,owner_actor,project_epoch,generation,status) "
                "VALUES ('00000000-0000-4000-8000-000000000001',?,'decide','planner','service:dispatcher',0,1,'claimed')",
                (project_id,),
            )
    boot = cleanup_recovery.HostBoot("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", datetime.fromisoformat(finished_at) + timedelta(seconds=1))
    monkeypatch.setattr(cleanup_recovery, "current_linux_boot", lambda: boot)
    monkeypatch.setattr(cleanup_recovery, "utcnow", lambda: boot.booted_at.strftime("%Y-%m-%dT%H:%M:%SZ"))
    params = dict(execution_id=execution_id, expected_project_id=project_id, expected_boot_id=boot.boot_id,
                  operator_id="operator:test", idempotency_key="attest-completed", note="host boundary verified", confirm_host_boundary=True)
    if live_sibling:
        with pytest.raises(cleanup_recovery.CleanupRecoveryError, match="project has an active execution"):
            cleanup_recovery.attest_host_reboot(**params)
        return
    attested = cleanup_recovery.attest_host_reboot(**params)
    assert attested["cleanup_confirmed"] is False
    assert attested["cleanup_resolution"] == "host_reboot_attestation"
    assert cleanup_recovery.attest_host_reboot(**params) == attested
    assert client.post(f"{root}/reopen", json=reopen).status_code == 200


def test_never_launched_decision_release_already_blocks_resume_without_cleanup(
    client: TestClient,
) -> None:
    project_id = _project(client)
    root = f"/projects/{project_id}"
    claim = client.post(
        f"{root}/decisions/claim",
        headers={"Idempotency-Key": "no-launch-decision-claim"},
        json={"worker": "planner", "trigger": "initial"},
    )
    assert claim.status_code == 200, claim.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    # The dispatcher can reject the snapshot and release without renewing a
    # lease or attempting a worker launch.
    released = client.post(
        f"{root}/decisions/{execution_id}/release",
        headers=_identity(claim, "no-launch-decision-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason, started_at, cleanup_confirmed FROM executions "
            "WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
    assert tuple(execution) == ("cancelled", "dispatcher_release", None, 0)

    stopped = _status(client, project_id, "stopped", "no-launch-stop", 0)
    assert stopped.status_code == 200, stopped.text
    resumed = _status(client, project_id, "active", "no-launch-resume", 1)
    assert resumed.status_code == 409, resumed.text
    lifecycle = client.get(f"{root}/lifecycle").json()
    assert lifecycle["resume_blockers"] == ["cleanup_unconfirmed"]
    assert lifecycle["executions"][0]["execution_id"] == execution_id
    assert lifecycle["executions"][0]["cleanup_resolution"] == "unresolved"


@pytest.mark.parametrize("by_goal", [False, True], ids=["project-complete", "goal-complete"])
@pytest.mark.parametrize("mutation", ["ignore", "rewrite-actor"])
def test_complete_rolls_back_when_goal_completed_event_is_not_exactly_written(
    client: TestClient, by_goal: bool, mutation: str,
) -> None:
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "complete-event-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    root = f"/projects/{project_id}"
    completed_path = f"{root}/complete"
    before = client.get(root).json()
    goal_id = before["goals"][0]["id"]
    if by_goal:
        completed_path = f"{root}/goals/{goal_id}/complete"
    before_runtime = _runtime_storage_state(project_id, execution_id)

    def step_storage() -> tuple:
        with db.get_conn() as conn:
            return tuple(conn.execute(
                "SELECT active_execution_id, generation, worker, last_heartbeat_at, "
                "reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            ).fetchone())

    before_step = step_storage()
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER ignore_goal_completed BEFORE INSERT ON events "
            "WHEN NEW.type = 'goal.completed' BEGIN SELECT RAISE(IGNORE); END"
            if mutation == "ignore" else
            "CREATE TRIGGER rewrite_goal_completed AFTER INSERT ON events WHEN NEW.type='goal.completed' "
            "BEGIN UPDATE events SET actor_id='other' WHERE project_id=NEW.project_id AND event_seq=NEW.event_seq; END"
        )

    with pytest.raises(RuntimeError, match="Planning event insert was not uniquely persisted"):
        client.post(
            completed_path,
            json={"from": ["origin"], "description": "done", "worker": "operator"},
        )

    assert client.get(root).json() == before
    assert _runtime_storage_state(project_id, execution_id) == before_runtime
    assert step_storage() == before_step


@pytest.mark.parametrize("rewrite", ["step-quarantine", "terminal-reason", "premature-fence"])
def test_complete_rolls_back_when_cancellation_fence_is_rewritten(client, rewrite):
    project_id = _project(client)
    root = f"/projects/{project_id}"
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "complete-fence-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = client.get(root).json()
    before_runtime = _runtime_storage_state(project_id, execution_id)
    with db.get_conn() as conn:
        before_step = tuple(conn.execute(
            "SELECT * FROM steps WHERE project_id=? AND id=?", (project_id, step_id),
        ).fetchone())
        conn.execute({
            "step-quarantine": (
                "CREATE TRIGGER rewrite_step_fence AFTER UPDATE OF active_execution_id ON steps "
                "WHEN OLD.active_execution_id IS NOT NULL AND NEW.active_execution_id IS NULL "
                "BEGIN UPDATE steps SET reconciliation_required=0 WHERE rowid=NEW.rowid; END"
            ),
            "terminal-reason": (
                "CREATE TRIGGER rewrite_cancelled AFTER UPDATE OF status ON executions WHEN NEW.status='cancelled' "
                "BEGIN UPDATE executions SET reason='other' WHERE rowid=NEW.rowid; END"
            ),
            "premature-fence": (
                "CREATE TRIGGER rewrite_claim AFTER UPDATE OF status ON executions WHEN NEW.status='cancelled' "
                "BEGIN UPDATE steps SET generation=generation+1, active_execution_id=NULL WHERE project_id=NEW.project_id "
                "AND id=NEW.step_id; END"
            ),
        }[rewrite])

    with pytest.raises(RuntimeError, match="cancellation"):
        client.post(f"{root}/complete", json={"from": ["origin"], "description": "done", "worker": "operator"})

    assert client.get(root).json() == before
    assert _runtime_storage_state(project_id, execution_id) == before_runtime
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT * FROM steps WHERE project_id=? AND id=?", (project_id, step_id),
        ).fetchone()) == before_step


def test_stop_rolls_back_when_execution_fence_is_not_written(client):
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "stop-fence-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = _runtime_storage_state(project_id, execution_id)
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER ignore_step_fence BEFORE UPDATE OF active_execution_id ON steps "
            "WHEN OLD.active_execution_id IS NOT NULL AND NEW.active_execution_id IS NULL "
            "BEGIN SELECT RAISE(IGNORE); END"
        )
    with pytest.raises(RuntimeError, match="active execution pointer changed"):
        _status(client, project_id, "stopped", "stop-fence-ignored", 0)
    assert _runtime_storage_state(project_id, execution_id) == before
    project = client.get(f"/projects/{project_id}").json()["project"]
    assert (project["status"], project["project_epoch"]) == ("active", 0)


@pytest.mark.parametrize("mutation", ["ignore", "rewrite-payload"])
def test_stop_rolls_back_when_cancellation_event_is_not_exactly_written(client: TestClient, mutation) -> None:
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "stop-event-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = _runtime_storage_state(project_id, execution_id)
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER ignore_cancelled_event BEFORE INSERT ON events "
            "WHEN NEW.type = 'execution.cancelled' BEGIN SELECT RAISE(IGNORE); END"
            if mutation == "ignore" else
            "CREATE TRIGGER rewrite_cancelled AFTER INSERT ON events WHEN NEW.type='execution.cancelled' "
            "BEGIN UPDATE events SET payload_json='{}' WHERE project_id=NEW.project_id AND event_seq=NEW.event_seq; END"
        )

    with pytest.raises(RuntimeError, match="Decision event insert was not uniquely persisted"):
        _status(client, project_id, "stopped", "stop-event-ignored", 0)

    assert _runtime_storage_state(project_id, execution_id) == before
    project = client.get(f"/projects/{project_id}").json()["project"]
    assert (project["status"], project["project_epoch"]) == ("active", 0)


def test_delete_does_not_erase_live_or_unconfirmed_execution(client):
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "delete-execute-claim")
    root = f"/projects/{project_id}"
    result = client.delete(root)
    assert result.status_code == 409, result.text

    stopped = _status(client, project_id, "stopped", "delete-execute-stop", 0)
    assert stopped.status_code == 200, stopped.text
    assert client.delete(root).status_code == 409
    path = _path(project_id, claim)
    terminal = client.post(path, headers=_identity(claim, "delete-terminal"), json=_terminal(1))
    assert terminal.status_code == 200, terminal.text
    cleanup = client.post(path, headers=_identity(claim, "delete-cleanup"), json=_cleanup(2))
    assert cleanup.status_code == 200, cleanup.text
    assert client.delete(root).status_code == 204


@pytest.mark.parametrize("expired", [True, False], ids=["expired", "fresh"])
def test_delete_expires_only_stale_compatibility_decide_leases(
    client: TestClient, expired: bool,
) -> None:
    project_id = _project(client)
    heartbeat_at = "2000-01-01T00:00:00Z" if expired else utcnow()
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET decide_worker = 'legacy-decider', decide_trigger = 'new_facts', "
            "decide_started_at = ?, decide_last_heartbeat_at = ? WHERE id = ?",
            (heartbeat_at, heartbeat_at, project_id),
        )

    deleted = client.delete(f"/projects/{project_id}")

    assert deleted.status_code == (204 if expired else 409), deleted.text
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT decide_worker FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
    if expired:
        assert project is None
    else:
        assert project["decide_worker"] == "legacy-decider"


@pytest.mark.parametrize("expired", [True, False], ids=["expired", "fresh"])
def test_delete_expires_only_stale_compatibility_step_leases(client, expired):
    project_id = _project(client)
    root = f"/projects/{project_id}"
    claimed = client.post(f"{root}/steps", json={
        "from": ["origin"], "description": "in progress", "creator": "operator", "worker": "legacy-worker",
    })
    assert claimed.status_code == 201, claimed.text
    step = claimed.json()
    with db.get_conn() as conn:
        assert conn.execute("SELECT 1 FROM executions WHERE project_id=?", (project_id,)).fetchone() is None
        if expired:
            conn.execute(
                "UPDATE steps SET last_heartbeat_at='2000-01-01T00:00:00Z' WHERE project_id=? AND id=?",
                (project_id, step["id"]),
            )

    deleted = client.delete(root)

    assert deleted.status_code == (204 if expired else 409), deleted.text
    with db.get_conn() as conn:
        stored = conn.execute(
            "SELECT worker, last_heartbeat_at FROM steps WHERE project_id=? AND id=?", (project_id, step["id"]),
        ).fetchone()
    if expired:
        assert stored is None
    else:
        assert tuple(stored) == ("legacy-worker", step["last_heartbeat_at"])


def test_project_list_bad_terminal_execution_id_blocks_only_its_project(client):
    affected = _project(client, "affected-project")
    unaffected = _project(client, "unaffected-project")
    for project_id in (affected, unaffected):
        assert _status(client, project_id, "stopped", f"stop-{project_id}", 0).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO executions(execution_id, project_id, kind, worker, owner_actor, "
            "project_epoch, generation, status) VALUES (CAST(x'ff' || zeroblob(35) AS TEXT), ?, 'decide', "
            "'worker', 'service:dispatcher', 0, 1, 'cancelled')", (affected,),
        )

    listed = client.get("/projects")
    assert listed.status_code == 200, listed.text
    assert {row["id"]: row["execution_cleanup_pending"] for row in listed.json()} == {
        affected: True, unaffected: False,
    }


def test_local_reap_candidates_skip_bad_identity_without_reading_decision_snapshot(client):
    project_id = _project(client)
    ids = [f"00000000-0000-4000-8000-00000000000{i}" for i in range(1, 4)]
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO executions(execution_id, project_id, kind, worker, owner_actor, "
            "project_epoch, generation, status) VALUES (?, ?, 'decide', 'worker', "
            "'service:dispatcher', 0, 1, 'cancelled')", [(eid, project_id) for eid in ids],
        )
        conn.execute("UPDATE executions SET lease_expires_at=CAST(x'ff' AS TEXT) WHERE execution_id=?", (ids[0],))
        conn.execute("UPDATE executions SET generation=CAST(x'ff' AS TEXT) WHERE execution_id=?", (ids[1],))
        # A damaged field that is irrelevant to cleanup must not hide this candidate.
        conn.execute("UPDATE executions SET input_snapshot_json=CAST(x'ff' AS TEXT) WHERE execution_id=?", (ids[2],))

    listed = client.get("/dispatcher/local-reap-candidates")
    assert listed.status_code == 200, listed.text
    assert [row["execution_id"] for row in listed.json()] == [ids[2]]


@pytest.mark.parametrize("damage", ["exit_code", "event_seq", "generation", "missing_receipt"])
def test_local_reap_exit_requires_exact_terminal_receipt(client, damage):
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "sdk-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    step_path = f"/projects/{project_id}/steps/{step_id}"
    fact = client.post(
        f"{step_path}/facts", headers=_identity(claim, "sdk-fact"),
        json={"description": "SDK result", "kind": "inference", "source_fact_ids": ["origin"]},
    )
    assert fact.status_code == 200, fact.text
    finish = client.post(f"{step_path}/finish", headers=_identity(claim, "sdk-finish"),
                         json={"outcome_fact_id": fact.json()["id"]})
    assert finish.status_code == 200, finish.text
    exit_code = None if damage == "exit_code" else 0
    terminal = client.post(_path(project_id, claim), headers=_identity(claim, "sdk-terminal"),
                           json=_terminal(1, payload={"exit_code": exit_code}))
    assert terminal.status_code == 200, terminal.text

    def observed():
        result = client.get("/dispatcher/local-reap-candidates")
        assert result.status_code == 200, result.text
        return [row["exit_observed"] for row in result.json() if row["execution_id"] == execution_id]

    assert observed() == [exit_code is not None]
    with db.get_conn() as conn:
        conn.execute({
            "exit_code": "UPDATE events SET payload_json=json_set(payload_json, '$.payload.exit_code', 0) "
                         "WHERE type='runtime_terminal'",
            "event_seq": "UPDATE receipts SET response_body_json=json_set(response_body_json, '$.event_seq', 999), "
                         "response_meta_json=json_set(response_meta_json, '$.event_seq', 999) WHERE submission_key='sdk-terminal'",
            "generation": "UPDATE executions SET generation=generation+1",
            "missing_receipt": "DELETE FROM receipts WHERE submission_key='sdk-terminal'",
        }[damage])
    assert not any(observed())


@pytest.mark.parametrize("damage", ["missing-commitment", "invalid-fact-utf8"])
def test_local_reap_exit_requires_verified_conclude_commitment(client, damage):
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "cli-claim")
    _conclude(client, project_id, step_id, claim, "cli-conclude")
    path = "/dispatcher/local-reap-candidates"
    assert [row["exit_observed"] for row in client.get(path).json()] == [True]
    with db.get_conn() as conn:
        if damage == "missing-commitment":
            conn.execute("UPDATE events SET payload_json=json_remove(payload_json, '$.authority_sha256') "
                         "WHERE type='step.finished'")
        else:
            conn.execute("UPDATE facts SET description=CAST(x'ff' AS TEXT) WHERE producer_step_id=?", (step_id,))
    listed = client.get(path)
    assert listed.status_code == 200, listed.text
    assert not any(row["exit_observed"] for row in listed.json())


def _terminal_receipt(client: TestClient, key: str) -> tuple[str, object, str, dict]:
    project_id = _project(client, f"{key}-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, f"{key}-claim")
    path = _path(project_id, claim)
    headers = _identity(claim, f"{key}-event")
    body = _terminal(1)
    assert client.post(path, headers=headers, json=body).status_code == 200
    return project_id, claim, path, headers


def _cleanup_receipt(client: TestClient, key: str) -> tuple[str, object, str, dict, dict]:
    project_id = _project(client, f"{key}-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, f"{key}-claim")
    _conclude(client, project_id, step_id, claim, f"{key}-conclude")
    path = _path(project_id, claim)
    assert client.post(
        path, headers=_identity(claim, f"{key}-terminal"), json=_terminal(1)
    ).status_code == 200
    body = _cleanup(2, payload={"supervisor_id": "linux-subreaper-v1"})
    headers = _identity(claim, f"{key}-cleanup")
    assert client.post(path, headers=headers, json=body).status_code == 200
    return project_id, claim, path, headers, body


def test_runtime_event_models_are_strict_discriminated_and_bounded() -> None:
    adapter = TypeAdapter(RuntimeLifecycleEventRequest)
    assert adapter.validate_python(_terminal(1)).type == "runtime_terminal"
    assert adapter.validate_python(_cleanup(2)).type == "cleanup_confirmed"

    invalid = [
        _terminal(0),
        _terminal(2**53),
        _terminal(1, extra=True),
        _terminal(1, payload={"unknown": True}),
        _terminal(1, payload={"outcome": "unknown"}),
        _terminal(1, payload={"exit_code": "0"}),
        _terminal(1, payload={"reason": " "}),
        _cleanup(1, payload={"supervisor_id": " "}),
        _cleanup(1, payload={"supervisor_id": "x" * 257}),
        _cleanup(1, payload={"processes_remaining": 1}),
        _cleanup(1, payload={"processes_remaining": False}),
        _cleanup(1, payload={"processes_remaining": 0.0}),
        _cleanup(1, payload={"reaped": False}),
        _cleanup(1, payload={"reaped": 1}),
        _cleanup(1, payload={"pipes_drained": 1}),
        _cleanup(1, payload={"note": " "}),
    ]
    for value in invalid:
        with pytest.raises(ValidationError):
            adapter.validate_python(value)


def test_endpoint_rejects_unknown_fields_and_invalid_cleanup_constants(
    client: TestClient,
) -> None:
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "schema-claim")
    _conclude(client, project_id, step_id, claim, "schema-conclude")

    with db.get_conn() as conn:
        before_event_seq = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]

    invalid = [
        _terminal(1, extra=True),
        _terminal(1, payload={"unknown": True}),
        _cleanup(1, payload={"processes_remaining": 2}),
        _cleanup(1, payload={"processes_remaining": False}),
        _cleanup(1, payload={"processes_remaining": 0.0}),
        _cleanup(1, payload={"reaped": False}),
        _cleanup(1, payload={"reaped": 1}),
    ]
    for index, body in enumerate(invalid):
        response = client.post(
            _path(project_id, claim),
            headers=_identity(claim, f"schema-invalid-{index}"),
            json=body,
        )
        assert response.status_code == 422

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT cleanup_confirmed FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0] == before_event_seq
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? "
            "AND type IN ('runtime_terminal', 'cleanup_confirmed')",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE path LIKE '%/executions/%/events'"
        ).fetchone()[0] == 0


def test_runtime_events_require_internal_host_not_authenticated_session(
    client: TestClient,
) -> None:
    project_id = _project(client, "host-only-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "host-only-claim")

    def session_actor(request: Request) -> None:
        request.state.auth_kind = "session"
        request.state.actor_id = "user:test"

    session_app = FastAPI()
    session_app.include_router(
        runtime_events.router, dependencies=[Depends(session_actor)]
    )
    with TestClient(session_app) as session_client:
        response = session_client.post(
            _path(project_id, claim),
            headers=_identity(claim, "session-event"),
            json=_terminal(1),
        )
    assert response.status_code == 403

    def other_host(request: Request) -> None:
        request.state.auth_kind = "internal"
        request.state.actor_id = "service:other-host"

    other_host_app = FastAPI()
    other_host_app.include_router(
        runtime_events.router, dependencies=[Depends(other_host)]
    )
    with TestClient(other_host_app) as other_host_client:
        wrong_owner = other_host_client.post(
            _path(project_id, claim),
            headers=_identity(claim, "wrong-owner-event"),
            json=_terminal(1),
        )
    assert wrong_owner.status_code == 409


@pytest.mark.parametrize("execution_status", ["claimed", "running"])
def test_execute_state_get_is_read_only_and_expired_lease_is_not_terminal_proof(
    client: TestClient, execution_status: str,
) -> None:
    project_id = _project(client, "read-only-execute-state")
    first_step_id = _step(project_id, "target")
    first_claim = _claim(client, project_id, first_step_id, "state-target-claim")
    second_step_id = _step(project_id, "unrelated overdue")
    second_claim = _claim(client, project_id, second_step_id, "state-overdue-claim")
    second_execution_id = second_claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status=?, lease_expires_at='2000-01-01T00:00:00Z' "
            "WHERE execution_id=?",
            (execution_status, second_execution_id),
        )
        before = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id=?",
                (project_id,),
            ).fetchone()),
            tuple(tuple(row) for row in conn.execute(
                "SELECT id, worker, generation, active_execution_id, reconciliation_required "
                "FROM steps WHERE project_id=? ORDER BY id",
                (project_id,),
            ).fetchall()),
            tuple(tuple(row) for row in conn.execute(
                "SELECT execution_id, status, finished_at, revoked_at, reason, cleanup_confirmed "
                "FROM executions WHERE project_id=? ORDER BY rowid",
                (project_id,),
            ).fetchall()),
            tuple(tuple(row) for row in conn.execute(
                "SELECT event_seq, type, execution_id, payload_json FROM events "
                "WHERE project_id=? ORDER BY event_seq",
                (project_id,),
            ).fetchall()),
        )

    first_identity = ExecuteIdentity.from_headers(first_claim.headers)
    first_response = client.get(
        f"/projects/{project_id}/executions/{first_identity.execution_id}/state",
        headers=first_identity.request_headers(),
    )
    assert first_response.status_code == 200, first_response.text
    first_state = validate_execute_execution_state_response(
        first_response.json(), first_response.headers,
        project_id=project_id, step_id=first_step_id, identity=first_identity,
    )
    assert first_state.current

    second_identity = ExecuteIdentity.from_headers(second_claim.headers)
    second_response = client.get(
        f"/projects/{project_id}/executions/{second_identity.execution_id}/state",
        headers=second_identity.request_headers(),
    )
    assert second_response.status_code == 200, second_response.text
    second_state = validate_execute_execution_state_response(
        second_response.json(), second_response.headers,
        project_id=project_id, step_id=second_step_id, identity=second_identity,
    )
    assert second_state.status == execution_status
    assert second_state.current is False
    assert second_state.historical_non_runnable is False

    with db.get_conn() as conn:
        after = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id=?",
                (project_id,),
            ).fetchone()),
            tuple(tuple(row) for row in conn.execute(
                "SELECT id, worker, generation, active_execution_id, reconciliation_required "
                "FROM steps WHERE project_id=? ORDER BY id",
                (project_id,),
            ).fetchall()),
            tuple(tuple(row) for row in conn.execute(
                "SELECT execution_id, status, finished_at, revoked_at, reason, cleanup_confirmed "
                "FROM executions WHERE project_id=? ORDER BY rowid",
                (project_id,),
            ).fetchall()),
            tuple(tuple(row) for row in conn.execute(
                "SELECT event_seq, type, execution_id, payload_json FROM events "
                "WHERE project_id=? ORDER BY event_seq",
                (project_id,),
            ).fetchall()),
        )
    assert after == before


@pytest.mark.parametrize("outcome", ["redirect", "not-found", "malformed-success"])
def test_execute_state_client_transport_failures_never_post_terminal(
    monkeypatch, outcome,
) -> None:
    identity = ExecuteIdentity(
        "00000000-0000-4000-8000-000000000001",
        0,
        1,
        "2026-01-01T00:05:00Z",
    )
    body = {
        "project_id": "proj_001",
        "step_id": "s001",
        "execution_id": identity.execution_id,
        "owner_actor": "service:dispatcher",
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "status": "expired",
        "current": False,
        "project_status": "active",
    }

    class Session:
        get_calls = []
        post_calls = []

        def get(self, url, **kwargs):
            self.get_calls.append((url, kwargs))
            response = requests.Response()
            response.url = url
            if outcome == "redirect":
                response.status_code = 307
                response.headers["Location"] = "http://other.invalid/state"
                response._content = b""
                response._content_consumed = True
            elif outcome == "not-found":
                response.status_code = 404
                response._content = b'{"detail":"not found"}'
                response.headers["Content-Type"] = "application/json"
            else:
                response.status_code = 200
                response._content = json.dumps(body).encode()
                response.headers["Content-Type"] = "application/json"
                # Deliberately omit the bound identity response headers.
            hooks = kwargs.get("hooks", {}).get("response", [])
            for hook in hooks if isinstance(hooks, list) else [hooks]:
                hook(response)
            return response

        def post(self, *args, **kwargs):
            self.post_calls.append((args, kwargs))
            raise AssertionError("historical observation failure must not POST")

    session = Session()
    protocol = CairnClient("http://server.invalid")
    monkeypatch.setattr(protocol, "_session", lambda: session)

    result = protocol.get_execute_execution_state(
        "proj_001", "s001", identity,
    )

    assert len(session.get_calls) == 1
    assert session.get_calls[0][1]["allow_redirects"] is False
    assert session.post_calls == []
    if outcome == "redirect":
        assert result.status_code == 307 and not result.ok
    elif outcome == "not-found":
        assert result.status_code == 404 and not result.ok
    else:
        assert result.status_code == 200 and result.uncertain and not result.ok


def test_wrong_path_header_and_stored_tuple_are_generic_conflicts(
    client: TestClient,
) -> None:
    project_id = _project(client, "wrong-tuple-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "wrong-tuple-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    other_id = "00000000-0000-4000-8000-000000000099"

    cases = [
        (
            f"/projects/{project_id}/executions/{other_id}/events",
            _identity(claim, "wrong-path"),
        ),
        (
            _path(project_id, claim),
            _identity(claim, "wrong-header") | {"X-Rabbit-Execution-Id": other_id},
        ),
        (
            _path("proj_999", claim),
            _identity(claim, "wrong-project"),
        ),
        (
            _path(project_id, claim),
            _identity(claim, "wrong-epoch") | {"X-Rabbit-Project-Epoch": "99"},
        ),
        (
            _path(project_id, claim),
            _identity(claim, "wrong-generation") | {"X-Rabbit-Generation": "99"},
        ),
    ]
    for path, headers in cases:
        response = client.post(path, headers=headers, json=_terminal(1))
        assert response.status_code == 409
        assert response.json()["detail"] == "Runtime lifecycle event conflict"

    noncanonical = client.post(
        f"/projects/{project_id}/executions/{execution_id.upper()}/events",
        headers=_identity(claim, "noncanonical-path"),
        json=_terminal(1),
    )
    assert noncanonical.status_code == 422


def test_historical_event_accepts_stale_current_project_epoch_only_for_stored_tuple(
    client: TestClient,
) -> None:
    project_id = _project(client, "historical-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "historical-claim")
    _conclude(client, project_id, step_id, claim, "historical-conclude")
    assert _status(client, project_id, "stopped", "historical-stop", 0).status_code == 200

    accepted = client.post(
        _path(project_id, claim),
        headers=_identity(claim, "historical-event"),
        json=_terminal(1),
    )
    assert accepted.status_code == 200, accepted.text

    current_epoch = int(claim.headers["X-Rabbit-Project-Epoch"]) + 1
    rejected = client.post(
        _path(project_id, claim),
        headers=_identity(claim, "current-project-epoch")
        | {"X-Rabbit-Project-Epoch": str(current_epoch)},
        json=_terminal(2),
    )
    assert rejected.status_code == 409


def test_runtime_sequence_gap_duplicate_new_key_replay_and_key_conflict(
    client: TestClient,
) -> None:
    project_id = _project(client, "sequence-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "sequence-claim")
    path = _path(project_id, claim)
    headers = _identity(claim, "event-one")

    first = client.post(path, headers=headers, json=_terminal(1))
    replay = client.post(path, headers=headers, json=_terminal(1))
    assert first.status_code == replay.status_code == 200
    assert replay.json() == first.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    duplicate = client.post(
        path, headers=_identity(claim, "event-one-new-key"), json=_terminal(1)
    )
    duplicate_changed = client.post(
        path,
        headers=_identity(claim, "event-one-different-payload"),
        json=_terminal(1, payload={"outcome": "lost", "exit_code": None, "reason": "lost"}),
    )
    gap = client.post(path, headers=_identity(claim, "event-gap"), json=_terminal(3))
    changed = client.post(
        path,
        headers=headers,
        json=_terminal(1, payload={"outcome": "failed", "exit_code": 1}),
    )
    assert [
        duplicate.status_code,
        duplicate_changed.status_code,
        gap.status_code,
        changed.status_code,
    ] == [409, 409, 409, 409]
    assert all(
        response.json()["detail"] == "Runtime lifecycle event conflict"
        for response in (duplicate, duplicate_changed, gap, changed)
    )


def test_same_key_with_different_execution_identity_conflicts_after_authorization(
    client: TestClient,
) -> None:
    project_id = _project(client, "identity-key-project")
    claims = []
    for index in range(2):
        step_id = _step(project_id, f"inspect-{index}")
        claims.append(_claim(client, project_id, step_id, f"identity-claim-{index}"))

    key = "shared-runtime-key"
    assert client.post(
        _path(project_id, claims[0]),
        headers=_identity(claims[0], key),
        json=_terminal(1),
    ).status_code == 200
    conflict = client.post(
        _path(project_id, claims[1]),
        headers=_identity(claims[1], key),
        json=_terminal(1),
    )
    assert conflict.status_code == 409


def test_receipt_failure_rolls_back_event_sequence_and_cleanup(
    client: TestClient, monkeypatch
) -> None:
    project_id = _project(client, "rollback-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "rollback-claim")
    _conclude(client, project_id, step_id, claim, "rollback-conclude")
    assert client.post(_path(project_id, claim), headers=_identity(claim, "rollback-terminal"),
                       json=_terminal(1)).status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        before_event_seq = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]

    original = runtime_events.record_receipt

    def fail_after_insert(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("injected receipt failure")

    monkeypatch.setattr(runtime_events, "record_receipt", fail_after_insert)
    with pytest.raises(RuntimeError, match="injected receipt failure"):
        client.post(
            _path(project_id, claim),
            headers=_identity(claim, "rollback-event"),
            json=_cleanup(2),
        )

    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT cleanup_confirmed FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        event_seq = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]
        event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? "
            "AND type = 'cleanup_confirmed'",
            (execution_id,),
        ).fetchone()[0]
        receipt_count = conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE submission_key = 'rollback-event'"
        ).fetchone()[0]
    assert execution["cleanup_confirmed"] == 0
    assert event_seq == before_event_seq
    assert event_count == receipt_count == 0


def test_runtime_terminal_records_only_event_receipt_and_e_revision(
    client: TestClient,
) -> None:
    project_id = _project(client, "terminal-observation-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "terminal-observation-claim")
    _conclude(client, project_id, step_id, claim, "terminal-observation-conclude")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    with db.get_conn() as conn:
        before_project = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
        )
        before_execution = tuple(
            conn.execute(
                "SELECT status, finished_at, cleanup_confirmed FROM executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
        )
        before_step = tuple(
            conn.execute(
                "SELECT to_fact_id, concluded_at, reconciliation_required FROM steps "
                "WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            ).fetchone()
        )

    response = client.post(
        _path(project_id, claim),
        headers=_identity(claim, "terminal-observation-event"),
        json=_terminal(1, payload={"outcome": "failed", "exit_code": 17, "reason": "late process exit"}),
    )
    assert response.status_code == 200, response.text
    assert response.json() == {
        "execution_id": execution_id,
        "runtime_seq": 1,
        "type": "runtime_terminal",
        "event_seq": before_project[2] + 1,
        "cleanup_confirmed": False,
    }

    with db.get_conn() as conn:
        after_project = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
        )
        after_execution = tuple(
            conn.execute(
                "SELECT status, finished_at, cleanup_confirmed FROM executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
        )
        after_step = tuple(
            conn.execute(
                "SELECT to_fact_id, concluded_at, reconciliation_required FROM steps "
                "WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            ).fetchone()
        )
        event = conn.execute(
            "SELECT actor_id, payload_json FROM events WHERE execution_id = ? "
            "AND type = 'runtime_terminal'",
            (execution_id,),
        ).fetchone()
    assert after_project == (before_project[0], before_project[1], before_project[2] + 1)
    assert after_execution == before_execution
    assert after_step == before_step
    assert event["actor_id"] == "service:dispatcher"
    assert json.loads(event["payload_json"]) == {
        "runtime_seq": 1,
        "payload": {"outcome": "failed", "exit_code": 17, "reason": "late process exit"},
    }


def test_linux_trusted_cleanup_after_stop_permits_resume(client: TestClient) -> None:
    project_id = _project(client, "linux-cleanup-resume-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "linux-cleanup-claim")
    _conclude(client, project_id, step_id, claim, "linux-cleanup-conclude")
    premature = client.post(
        _path(project_id, claim), headers=_identity(claim, "linux-cleanup-no-predecessor"),
        json=_cleanup(1, payload={"supervisor_id": "linux-subreaper-v1"}),
    )
    assert premature.status_code == 409, premature.text
    terminal = client.post(
        _path(project_id, claim),
        headers=_identity(claim, "linux-terminal-event"),
        json=_terminal(1),
    )
    assert terminal.status_code == 200, terminal.text
    stopped = _status(client, project_id, "stopped", "linux-cleanup-stop", 0)
    assert stopped.status_code == 200
    blocked = _status(client, project_id, "active", "linux-cleanup-early-resume", 1)
    assert blocked.status_code == 409

    cleanup = _cleanup(2, payload={
        "supervisor_id": "linux-subreaper-v1",
        "note": "all launched descendants were reaped by the per-attempt subreaper",
    })
    confirmed = client.post(
        _path(project_id, claim),
        headers=_identity(claim, "linux-cleanup-event"),
        json=cleanup,
    )
    assert confirmed.status_code == 200, confirmed.text
    lifecycle = client.get(f"/projects/{project_id}/lifecycle").json()
    assert lifecycle["can_resume"] is True
    assert lifecycle["resume_blockers"] == []
    resumed = _status(client, project_id, "active", "linux-cleanup-resume", 1)
    assert resumed.status_code == 200, resumed.text


def test_linux_cleanup_active_code_defers_exact_request_until_stop(client: TestClient) -> None:
    project_id = _project(client, "cleanup-active-defer-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "cleanup-active-defer-claim")
    path = _path(project_id, claim)
    assert client.post(
        path, headers=_identity(claim, "cleanup-active-terminal"), json=_terminal(1),
    ).status_code == 200
    cleanup = _cleanup(2, payload={"supervisor_id": "linux-subreaper-v1"})
    headers = _identity(claim, "cleanup-active-original-key")
    with db.get_conn() as conn:
        before = (
            conn.execute("SELECT event_seq FROM projects WHERE id=?", (project_id,)).fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0],
        )

    deferred = client.post(path, headers=headers, json=cleanup)

    assert deferred.status_code == 409
    assert deferred.json() == {"detail": "CLEANUP_EXECUTION_ACTIVE"}
    with db.get_conn() as conn:
        after = (
            conn.execute("SELECT event_seq FROM projects WHERE id=?", (project_id,)).fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0],
        )
        assert conn.execute(
            "SELECT cleanup_confirmed FROM executions WHERE execution_id=?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == 0
    assert after == before
    assert _status(client, project_id, "stopped", "cleanup-active-stop", 0).status_code == 200
    confirmed = client.post(path, headers=headers, json=cleanup)
    assert confirmed.status_code == 200
    assert confirmed.json()["cleanup_confirmed"] is True


def test_linux_cleanup_rejects_duplicate_member_in_stored_predecessor(client: TestClient) -> None:
    project_id = _project(client, "cleanup-corrupt-predecessor-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "cleanup-corrupt-predecessor-claim")
    path = _path(project_id, claim)
    assert client.post(
        path, headers=_identity(claim, "cleanup-corrupt-terminal"), json=_terminal(1),
    ).status_code == 200
    assert _status(client, project_id, "stopped", "cleanup-corrupt-stop", 0).status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        original = conn.execute(
            "SELECT payload_json FROM events WHERE execution_id=? AND type='runtime_terminal'",
            (execution_id,),
        ).fetchone()[0]
        corrupt = original.replace('"runtime_seq":1', '"runtime_seq":0,"runtime_seq":1', 1)
        conn.execute(
            "UPDATE events SET payload_json=? WHERE execution_id=? AND type='runtime_terminal'",
            (corrupt, execution_id),
        )
    cleanup = _cleanup(2, payload={"supervisor_id": "linux-subreaper-v1"})
    headers = _identity(claim, "cleanup-corrupt-key")

    rejected = client.post(path, headers=headers, json=cleanup)

    assert rejected.status_code == 409
    assert rejected.json()["detail"] == "Runtime lifecycle event conflict"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT cleanup_confirmed FROM executions WHERE execution_id=?", (execution_id,),
        ).fetchone()[0] == 0
        conn.execute(
            "UPDATE events SET payload_json=? WHERE execution_id=? AND type='runtime_terminal'",
            (original, execution_id),
        )
    assert client.post(path, headers=headers, json=cleanup).status_code == 200


def test_cleanup_is_monotonic_rejects_active_and_replays_original_receipt(
    client: TestClient,
) -> None:
    project_id = _project(client, "cleanup-monotonic-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "cleanup-monotonic-claim")
    path = _path(project_id, claim)

    active = client.post(
        path, headers=_identity(claim, "active-cleanup"), json=_cleanup(1)
    )
    assert active.status_code == 409

    _conclude(client, project_id, step_id, claim, "cleanup-monotonic-conclude")
    assert client.post(path, headers=_identity(claim, "cleanup-monotonic-terminal"),
                       json=_terminal(1)).status_code == 200
    with db.get_conn() as conn:
        before_revisions = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
        )
    headers = _identity(claim, "cleanup-once")
    first = client.post(path, headers=headers, json=_cleanup(2))
    replay = client.post(path, headers=headers, json=_cleanup(2))
    new_key = client.post(
        path, headers=_identity(claim, "cleanup-twice"), json=_cleanup(3)
    )
    assert first.status_code == replay.status_code == 200
    assert first.json() == replay.json()
    assert first.json()["cleanup_confirmed"] is True
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert new_key.status_code == 409

    with db.get_conn() as conn:
        after_revisions = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
        )
        state = conn.execute(
            "SELECT cleanup_confirmed FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0]
        event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? "
            "AND type = 'cleanup_confirmed'",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0]
    assert after_revisions == (
        before_revisions[0],
        before_revisions[1],
        before_revisions[2] + 1,
    )
    assert state == event_count == 1


@pytest.mark.parametrize("request_path", ["active-defer", "cleanup-receipt-replay"])
def test_duplicate_well_formed_runtime_sequence_one_history_never_mutates(
    client: TestClient, request_path: str,
) -> None:
    if request_path == "active-defer":
        project_id = _project(client, "duplicate-seq-active-project")
        step_id = _step(project_id)
        claim = _claim(client, project_id, step_id, "duplicate-seq-active-claim")
        path = _path(project_id, claim)
        assert client.post(
            path,
            headers=_identity(claim, "duplicate-seq-active-terminal"),
            json=_terminal(1),
        ).status_code == 200
        headers = _identity(claim, "duplicate-seq-active-cleanup")
        body = _cleanup(2, payload={"supervisor_id": "linux-subreaper-v1"})
    else:
        project_id, claim, path, headers, body = _cleanup_receipt(
            client, "duplicate-seq-cleanup-replay"
        )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        first_event_seq = conn.execute(
            "SELECT MAX(event_seq) + 1 FROM events WHERE project_id=?",
            (project_id,),
        ).fetchone()[0]
        payload_json = json.dumps(
            {"runtime_seq": 1, "payload": _terminal(1)["payload"]},
            separators=(",", ":"),
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, 'runtime_terminal', ?, "
            "'service:dispatcher', ?, ?)",
            [
                (project_id, first_event_seq + offset, execution_id, utcnow(), payload_json)
                for offset in range(2)
            ],
        )
    before = _runtime_storage_state(project_id, execution_id)

    response = client.post(path, headers=headers, json=body)

    assert response.status_code == 409
    assert response.json() == {"detail": "Runtime lifecycle event conflict"}
    assert _runtime_storage_state(project_id, execution_id) == before


def test_succeeded_cleanup_makes_stopped_project_eligible_for_clean_resume(
    client: TestClient,
) -> None:
    project_id = _project(client, "clean-resume-after-cleanup")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "clean-resume-claim")
    _conclude(client, project_id, step_id, claim, "clean-resume-conclude")
    assert _status(client, project_id, "stopped", "clean-resume-stop", 0).status_code == 200
    assert _status(client, project_id, "active", "clean-resume-before-cleanup", 1).status_code == 409

    assert client.post(_path(project_id, claim), headers=_identity(claim, "clean-resume-cleanup-terminal"),
                       json=_terminal(1)).status_code == 200
    cleanup = client.post(
        _path(project_id, claim),
        headers=_identity(claim, "clean-resume-cleanup"),
        json=_cleanup(2),
    )
    resumed = _status(client, project_id, "active", "clean-resume-after-cleanup", 1)
    assert cleanup.status_code == 200, cleanup.text
    assert resumed.status_code == 200, resumed.text

    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert step["reconciliation_required"] == 0


def test_cancelled_cleanup_clears_quarantine_allows_resume_and_fresh_reclaim(
    client: TestClient,
) -> None:
    project_id = _project(client, "quarantined-cleanup-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "quarantined-cleanup-claim")
    _release(client, project_id, step_id, claim, "quarantined-release")
    blocked = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "quarantined-before-cleanup"},
        json={"worker": "executor"},
    )
    assert blocked.status_code == 409
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT generation, reconciliation_required, active_execution_id, worker "
            "FROM steps WHERE project_id=? AND id=?", (project_id, step_id),
        ).fetchone()) == (2, 1, None, None)
    assert _status(client, project_id, "stopped", "quarantined-stop", 0).status_code == 200

    assert client.post(_path(project_id, claim), headers=_identity(claim, "quarantined-cleanup-terminal"),
                       json=_terminal(1)).status_code == 200
    cleanup_headers = _identity(claim, "quarantined-cleanup")
    cleanup = client.post(
        _path(project_id, claim), headers=cleanup_headers, json=_cleanup(2),
    )
    cleanup_replay = client.post(
        _path(project_id, claim), headers=cleanup_headers, json=_cleanup(2),
    )
    assert cleanup_replay.json() == cleanup.json()
    assert cleanup_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()) == (3, 0)
    resume = _status(client, project_id, "active", "quarantined-resume", 1)
    reclaim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "quarantined-reclaim"},
        json={"worker": "executor"},
    )
    assert cleanup.status_code == 200, cleanup.text
    assert resume.status_code == 200, resume.text
    assert reclaim.status_code == 200, reclaim.text

    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, reconciliation_required, active_execution_id "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, cleanup_confirmed FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    assert tuple(step) == (4, 0, reclaim.headers["X-Rabbit-Execution-Id"])
    assert tuple(execution) == ("cancelled", 1)


def test_stale_cleanup_records_evidence_without_clearing_newer_execute_fence(client) -> None:
    project_id = _project(client, "stale-cleanup-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "stale-cleanup-claim")
    _release(client, project_id, step_id, claim, "stale-cleanup-release")
    assert client.post(
        _path(project_id, claim), headers=_identity(claim, "stale-cleanup-terminal"),
        json=_terminal(1, payload={"outcome": "failed"}),
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES ('00000000-0000-4000-8000-000000000099', ?, 'execute', ?, 'executor', "
            "'service:dispatcher', 0, 2, 'cancelled', 0)",
            (project_id, step_id),
        )

    cleanup = client.post(
        _path(project_id, claim), headers=_identity(claim, "stale-cleanup-confirmed"),
        json=_cleanup(2),
    )
    assert cleanup.status_code == 200
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()
        confirmed = conn.execute(
            "SELECT cleanup_confirmed FROM executions WHERE execution_id=?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0]
    assert tuple(step) == (2, 1)
    assert confirmed == 1


@pytest.mark.parametrize("terminal_state", ["concluded", "abandoned"])
def test_cleanup_does_not_reopen_terminal_step(client, terminal_state) -> None:
    project_id = _project(client, f"cleanup-{terminal_state}-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, f"cleanup-{terminal_state}-claim")
    _release(client, project_id, step_id, claim, f"cleanup-{terminal_state}-release")
    with db.get_conn() as conn:
        if terminal_state == "concluded":
            conn.execute(
                "UPDATE steps SET concluded_at=? WHERE project_id=? AND id=?",
                (utcnow(), project_id, step_id),
            )
        else:
            conn.execute(
                "UPDATE steps SET abandoned=1 WHERE project_id=? AND id=?",
                (project_id, step_id),
            )
    assert client.post(
        _path(project_id, claim), headers=_identity(claim, f"cleanup-{terminal_state}-terminal"),
        json=_terminal(1, payload={"outcome": "failed"}),
    ).status_code == 200
    assert client.post(
        _path(project_id, claim), headers=_identity(claim, f"cleanup-{terminal_state}-confirmed"),
        json=_cleanup(2),
    ).status_code == 200
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()) == (2, 1)


def test_unconcluded_fact_does_not_block_automatic_retry(client) -> None:
    project_id = _project(client, "cleanup-orphan-fact-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "cleanup-orphan-fact-claim")
    _release(client, project_id, step_id, claim, "cleanup-orphan-fact-release")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, producer_step_id, producer_execution_id, "
            "kind, created_at) VALUES ('orphan', ?, 'historical evidence', ?, ?, 'observation', ?)",
            (project_id, step_id, claim.headers["X-Rabbit-Execution-Id"], utcnow()),
        )
    assert client.post(
        _path(project_id, claim), headers=_identity(claim, "cleanup-orphan-fact-terminal"),
        json=_terminal(1, payload={"outcome": "failed"}),
    ).status_code == 200
    assert client.post(
        _path(project_id, claim), headers=_identity(claim, "cleanup-orphan-fact-confirmed"),
        json=_cleanup(2),
    ).status_code == 200
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT generation, reconciliation_required, to_fact_id FROM steps "
            "WHERE project_id=? AND id=?", (project_id, step_id),
        ).fetchone()) == (3, 0, None)


def test_expired_execute_cleanup_enables_same_automatic_retry_path(client) -> None:
    project_id = _project(client, "expired-cleanup-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "expired-cleanup-claim")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE execution_id=?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        )
        services.expire_workers(conn, project_id)
    assert client.post(
        _path(project_id, claim), headers=_identity(claim, "expired-cleanup-terminal"),
        json=_terminal(1, payload={"outcome": "lost"}),
    ).status_code == 200
    assert client.post(
        _path(project_id, claim), headers=_identity(claim, "expired-cleanup-confirmed"),
        json=_cleanup(2),
    ).status_code == 200
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()) == (3, 0)


def test_live_shape_generation_291_cancelled_executions_fail_step_and_trigger_decide(client) -> None:
    project_id = _project(client, "consecutive-terminal-project")
    failed_step_id = _step(project_id, "provider rejects this content")
    other_step_id = _step(project_id, "independent progress")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET generation=290 WHERE project_id=? AND id=?",
            (project_id, failed_step_id),
        )
        conn.executemany(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES (?, ?, 'execute', ?, 'executor', 'service:dispatcher', 0, ?, 'cancelled', 1)",
            [
                (f"historical-cancelled-{generation}", project_id, failed_step_id, generation)
                for generation in range(111, 291, 2)
            ],
        )

    claim = _terminal_attempt(
        client,
        project_id,
        failed_step_id,
        90,
        "lost",
        "runtime_observation_recovered_after_non_runnable_projection",
        release_reason="runtime_observation_recovered_after_non_runnable_projection",
    )
    assert claim.headers["X-Rabbit-Generation"] == "291"

    detail = client.get(f"/projects/{project_id}").json()
    failed = next(step for step in detail["steps"] if step["id"] == failed_step_id)
    assert failed["outcome"] == "failed"
    assert failed["failure_reason"] == "consecutive_terminal_executions_without_conclusion"
    assert failed["failure_count"] == 3
    assert failed["concluded_at"] is not None
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT knowledge_revision, acknowledged_knowledge_revision FROM projects WHERE id=?",
            (project_id,),
        ).fetchone()
        event = conn.execute(
            "SELECT actor_id, payload_json FROM events WHERE project_id=? AND type='step.failed'",
            (project_id,),
        ).fetchone()
        attempts = conn.execute(
            "SELECT COUNT(*), COUNT(DISTINCT status), MIN(cleanup_confirmed) FROM executions "
            "WHERE project_id=? AND step_id=?",
            (project_id, failed_step_id),
        ).fetchone()
        assert conn.execute(
            f"SELECT 1 FROM steps s WHERE s.project_id=? AND s.id=? AND {EXECUTE_CANDIDATE_SQL}",
            (project_id, failed_step_id),
        ).fetchone() is None
        assert conn.execute(
            f"SELECT 1 FROM steps s WHERE s.project_id=? AND s.id=? AND {EXECUTE_CANDIDATE_SQL}",
            (project_id, other_step_id),
        ).fetchone() is not None
    assert tuple(project) == (1, 0)
    assert tuple(attempts) == (91, 1, 1)
    assert event["actor_id"] == "system:consecutive-failure-circuit-breaker"
    assert json.loads(event["payload_json"])["failure_reason"] == (
        "consecutive_terminal_executions_without_conclusion"
    )
    summary = client.get("/projects").json()[0]
    assert summary["decision_event_pending"] is True
    assert summary["unclaimed_step_count"] == 1


def test_mixed_runtime_terminal_classifications_still_trip_step_breaker(client) -> None:
    project_id = _project(client, "mixed-terminal-project")
    step_id = _step(project_id)
    runtime_results = (
        ("failed", "provider_error"),
        ("lost", "runtime_observation_recovered_after_non_runnable_projection"),
        ("cancelled", "provider_error"),
    )
    for index, (outcome, reason) in enumerate(runtime_results):
        _terminal_attempt(
            client, project_id, step_id, index, outcome, reason,
            release_reason=reason,
        )
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT concluded_at, outcome, failure_count FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()
    assert step["concluded_at"] is not None
    assert tuple(step)[1:] == ("failed", 3)


def test_dispatcher_shutdown_cancellations_do_not_trip_step_breaker(client) -> None:
    project_id = _project(client, "dispatcher-shutdown-terminal-project")
    step_id = _step(project_id)
    for index in range(3):
        _terminal_attempt(
            client, project_id, step_id, index, "cancelled", "dispatcher_shutdown",
            release_reason="dispatcher_shutdown",
        )
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT concluded_at, outcome, failure_count, reconciliation_required "
            "FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(step) == (None, None, None, 0)


def test_success_between_terminal_executions_resets_step_breaker(client) -> None:
    project_id = _project(client, "reset-terminal-project")
    step_id = _step(project_id)
    _terminal_attempt(client, project_id, step_id, 0, "failed", "provider_error")
    _terminal_attempt(client, project_id, step_id, 1, "lost", "runtime_recovery")
    with db.get_conn() as conn:
        generation = conn.execute(
            "SELECT generation FROM steps WHERE project_id=? AND id=?", (project_id, step_id),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) VALUES "
            "('00000000-0000-4000-8000-000000000099', ?, 'execute', ?, 'executor', "
            "'service:dispatcher', 0, ?, 'succeeded', 1)",
            (project_id, step_id, generation),
        )
    _terminal_attempt(client, project_id, step_id, 2, "cancelled", "dispatcher_shutdown")
    _terminal_attempt(client, project_id, step_id, 3, "lost", "runtime_recovery")
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT concluded_at, outcome, reconciliation_required FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(step) == (None, None, 0)


def test_cleanup_retries_step_after_more_than_fifteen_prior_attempts(client) -> None:
    project_id = _project(client, "unbounded-retry-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "unbounded-retry-current")
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES (?, ?, 'execute', ?, 'executor', 'service:dispatcher', 0, 0, 'succeeded', 1)",
            [(f"unbounded-retry-{index:02d}", project_id, step_id) for index in range(15)],
        )
    _release(client, project_id, step_id, claim, "unbounded-retry-release")
    assert client.post(
        _path(project_id, claim), headers=_identity(claim, "unbounded-retry-terminal"),
        json=_terminal(1, payload={"outcome": "failed"}),
    ).status_code == 200
    cleanup = client.post(
        _path(project_id, claim), headers=_identity(claim, "unbounded-retry-cleanup"),
        json=_cleanup(2),
    )
    assert cleanup.status_code == 200
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT generation, reconciliation_required FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()) == (3, 0)
        assert conn.execute(
            f"SELECT 1 FROM steps s WHERE s.project_id=? AND s.id=? AND {EXECUTE_CANDIDATE_SQL}",
            (project_id, step_id),
        ).fetchone() is not None
    retry = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "unbounded-retry-next"},
        json={"worker": "executor"},
    )
    assert retry.status_code == 200, retry.text
    assert retry.headers["X-Rabbit-Generation"] == "4"


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_native_localprocess_normal_exit_evidence_drives_stop_cleanup_resume(
    client: TestClient, tmp_path: Path,
) -> None:
    project_id = _project(client, "native-linux-cleanup-resume")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "native-linux-claim")
    _conclude(client, project_id, step_id, claim, "native-linux-conclude")

    attempt = CleanupAttempt("a" * 32, "b" * 64, None)
    process = LocalProcess(
        [sys.executable, "-c", "print('actual helper evidence', flush=True)"],
        cwd=str(tmp_path), env=dict(os.environ), term_grace_seconds=0.2,
        cleanup_attempt=attempt,
        linux_supervisor_store=LinuxSupervisorStore(tmp_path / "linux-supervision"),
    )
    process.start(lambda: True)
    evidence = process.communicate(timeout=5)
    assert evidence.cleanup_supervisor_id == "linux-subreaper-v1"
    assert evidence.cleanup_evidence_sha256 is not None
    assert evidence.processes_remaining == 0 and evidence.reaped is True

    terminal = client.post(
        _path(project_id, claim), headers=_identity(claim, "native-linux-terminal"),
        json=_terminal(1),
    )
    assert terminal.status_code == 200, terminal.text
    assert _status(client, project_id, "stopped", "native-linux-stop", 0).status_code == 200
    assert _status(client, project_id, "active", "native-linux-blocked", 1).status_code == 409
    cleanup = client.post(
        _path(project_id, claim), headers=_identity(claim, "native-linux-cleanup"),
        json={
            "runtime_seq": 2,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": evidence.cleanup_supervisor_id,
                "processes_remaining": evidence.processes_remaining,
                "reaped": evidence.reaped,
                "pipes_drained": evidence.pipes_drained,
                "note": "actual LocalProcess subreaper evidence",
            },
        },
    )
    assert cleanup.status_code == 200, cleanup.text
    resumed = _status(client, project_id, "active", "native-linux-resume", 1)
    assert resumed.status_code == 200, resumed.text


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_native_stop_cancels_live_localprocess_and_reaps_detached_descendant(client, tmp_path):
    project_id = _project(client, "native-live-stop-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "native-live-stop-claim")
    identity = ExecuteIdentity.from_headers(claim.headers)
    attempt = CleanupAttempt("d" * 32, "e" * 64, None)
    store = LinuxSupervisorStore(tmp_path / "linux-supervision")
    pid_file = tmp_path / "worker-pids"
    script = """
import os, subprocess, sys, time
from pathlib import Path
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], start_new_session=True)
Path(sys.argv[1]).write_text(f'{os.getpid()} {child.pid}')
time.sleep(60)
"""
    process = LocalProcess(
        [sys.executable, "-c", script, str(pid_file)], cwd=str(tmp_path), env=dict(os.environ),
        term_grace_seconds=0.2, cleanup_attempt=attempt, linux_supervisor_store=store,
    )
    cancellation = TaskCancellation()
    cancellation.attach_process(process)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.futures = {object(): RunningTask(project_id, "execute", "executor", cancellation,
                                         execution_identity=identity, release_key="unused", step_id=step_id)}
    process.start(lambda: True)
    communicating = False
    try:
        deadline = time.monotonic() + 5
        pids = []
        while time.monotonic() < deadline:
            if pid_file.exists():
                pids = pid_file.read_text().split()
                if len(pids) == 2:
                    break
            time.sleep(0.02)
        assert len(pids) == 2
        root, descendant = map(int, pids)
        assert os.getsid(descendant) == descendant != os.getsid(root)
        stop = _status(client, project_id, "stopped", "native-live-stop", 0)
        assert stop.status_code == 200, stop.text
        assert Path(f"/proc/{root}").exists() and Path(f"/proc/{descendant}").exists()
        loop._cancel_inactive_tasks([ProjectSummary.model_validate(item) for item in client.get("/projects").json()])
        assert cancellation.reason == "stopped"
        communicating = True
        evidence = process.communicate(timeout=5)
    finally:
        if not communicating:
            process.kill()
            process.communicate(timeout=5)
    assert evidence.cancelled and evidence.cancel_reason == "stopped"
    assert evidence.cleanup_supervisor_id == "linux-subreaper-v1" and evidence.reaped
    helper = store.load_complete(attempt.attempt_id, attempt.owner_digest,
                                 evidence_sha256=evidence.cleanup_evidence_sha256)
    assert helper is not None and helper.root_reaped and helper.adopted_reaped >= 1
    assert evidence.processes_remaining == helper.processes_remaining == 0
    assert not Path(f"/proc/{root}").exists() and not Path(f"/proc/{descendant}").exists()

    base = f"/projects/{project_id}"
    terminal = client.post(_path(project_id, claim), headers=_identity(claim, "native-live-terminal"),
                           json=_terminal(1, payload={"outcome": "cancelled", "reason": "stopped"}))
    assert terminal.status_code == 200, terminal.text
    reconcile_headers = _identity(claim, "native-live-retry") | {"X-Rabbit-Expected-Project-Epoch": "1"}
    retry = {"disposition": "retry_safe", "note": "Reviewed interrupted execution"}
    assert client.post(f"{base}/steps/{step_id}/reconcile", headers=reconcile_headers, json=retry).status_code == 409
    assert _status(client, project_id, "active", "native-live-blocked", 1).status_code == 409
    before = client.get(f"{base}/lifecycle").json()
    assert before["resume_blockers"] == ["cleanup_unconfirmed", "reconciliation_required"]
    cleanup = client.post(
        _path(project_id, claim), headers=_identity(claim, "native-live-cleanup"),
        json=_cleanup(2, payload={"supervisor_id": evidence.cleanup_supervisor_id,
                                 "processes_remaining": evidence.processes_remaining,
                                 "reaped": evidence.reaped, "pipes_drained": evidence.pipes_drained}),
    )
    assert cleanup.status_code == 200, cleanup.text
    assert client.get(f"{base}/lifecycle").json()["resume_blockers"] == []
    approved = client.post(f"{base}/steps/{step_id}/reconcile", headers=reconcile_headers, json=retry)
    assert approved.status_code == 409
    resumed = _status(client, project_id, "active", "native-live-resume", 1)
    assert resumed.status_code == 200, resumed.text


@pytest.mark.parametrize(
    ("column", "corruption"),
    [
        ("response_body_json", "oversize-valid-json"),
        ("response_body_json", "duplicate-member"),
        ("response_body_json", "blob"),
        ("response_meta_json", "oversize-valid-json"),
        ("response_meta_json", "duplicate-member"),
        ("response_meta_json", "blob"),
    ],
)
def test_runtime_receipt_replay_rejects_oversize_or_malformed_body_and_metadata(
    client: TestClient, column: str, corruption: str,
) -> None:
    project_id, claim, path, headers = _terminal_receipt(
        client, f"bad-receipt-{column}-{corruption}"
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        original = conn.execute(
            f"SELECT {column} FROM receipts WHERE submission_key=?",
            (headers["Idempotency-Key"],),
        ).fetchone()[0]
        if corruption == "oversize-valid-json":
            # JSON whitespace preserves the exact valid receipt value, making
            # the 64 KiB storage limit the only reason replay must reject it.
            stored: object = original + " " * (64 * 1024 + 1 - len(original.encode()))
            assert len(stored.encode()) == 64 * 1024 + 1
        elif corruption == "duplicate-member":
            member = "runtime_seq" if column == "response_body_json" else "event_seq"
            stored = "{" + f'"{member}":1,"{member}":1' + "}"
        else:
            stored = original.encode()
        conn.execute(
            f"UPDATE receipts SET {column}=? WHERE submission_key=?",
            (stored, headers["Idempotency-Key"]),
        )
    before = _runtime_storage_state(project_id, execution_id)

    response = client.post(path, headers=headers, json=_terminal(1))

    assert response.status_code == 409
    assert response.json() == {"detail": "Runtime lifecycle event conflict"}
    assert _runtime_storage_state(project_id, execution_id) == before


@pytest.mark.parametrize(
    ("column", "stored"),
    [
        ("method", "PUT"),
        ("path", "/wrong"),
        ("status_code", 201),
        ("execution_id", None),
        ("response_body_json", '{"execution_id":"00000000-0000-4000-8000-000000000099",'
         '"runtime_seq":1,"type":"runtime_terminal","event_seq":1,'
         '"cleanup_confirmed":false}'),
        ("response_meta_json", '{"execution_id":"00000000-0000-4000-8000-000000000099",'
         '"project_epoch":0,"generation":1,"knowledge_revision":0,'
         '"planning_revision":0,"event_seq":1}'),
    ],
)
def test_runtime_receipt_replay_requires_exact_method_path_status_and_response_identity(
    client: TestClient, column: str, stored: object,
) -> None:
    project_id, claim, path, headers = _terminal_receipt(client, f"identity-receipt-{column}")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            f"UPDATE receipts SET {column}=? WHERE submission_key=?",
            (stored, headers["Idempotency-Key"]),
        )
    before = _runtime_storage_state(project_id, execution_id)

    response = client.post(path, headers=headers, json=_terminal(1))

    assert response.status_code == 409
    assert response.json()["detail"] == "Runtime lifecycle event conflict"
    assert _runtime_storage_state(project_id, execution_id) == before


@pytest.mark.parametrize("corruption", ["missing", "altered"])
def test_terminal_receipt_replay_requires_extant_exact_historical_event(
    client: TestClient, corruption: str,
) -> None:
    project_id, claim, path, headers = _terminal_receipt(
        client, f"terminal-event-{corruption}"
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        if corruption == "missing":
            conn.execute(
                "DELETE FROM events WHERE execution_id=? AND type='runtime_terminal'",
                (execution_id,),
            )
        else:
            row = conn.execute(
                "SELECT event_seq, payload_json FROM events WHERE execution_id=? "
                "AND type='runtime_terminal'",
                (execution_id,),
            ).fetchone()
            envelope = json.loads(row["payload_json"])
            envelope["payload"]["reason"] = "altered terminal evidence"
            conn.execute(
                "UPDATE events SET payload_json=? WHERE project_id=? AND event_seq=?",
                (
                    json.dumps(envelope, separators=(",", ":")),
                    project_id,
                    row["event_seq"],
                ),
            )
    before = _runtime_storage_state(project_id, execution_id)

    replay = client.post(path, headers=headers, json=_terminal(1))

    assert replay.status_code == 409
    assert replay.json() == {"detail": "Runtime lifecycle event conflict"}
    assert _runtime_storage_state(project_id, execution_id) == before


def test_terminal_receipt_replay_rejects_fabricated_response_event_seq(
    client: TestClient,
) -> None:
    project_id, claim, path, headers = _terminal_receipt(client, "wrong-receipt-event-seq")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE submission_key=?",
            (headers["Idempotency-Key"],),
        ).fetchone()
        response_body = json.loads(row["response_body_json"])
        response_meta = json.loads(row["response_meta_json"])
        fabricated_event_seq = response_body["event_seq"] + 1000
        response_body["event_seq"] = fabricated_event_seq
        response_meta["event_seq"] = fabricated_event_seq
        conn.execute(
            "UPDATE receipts SET response_body_json=?, response_meta_json=? "
            "WHERE submission_key=?",
            (
                json.dumps(response_body, separators=(",", ":")),
                json.dumps(response_meta, separators=(",", ":")),
                headers["Idempotency-Key"],
            ),
        )
    before = _runtime_storage_state(project_id, execution_id)

    replay = client.post(path, headers=headers, json=_terminal(1))

    assert replay.status_code == 409
    assert replay.json() == {"detail": "Runtime lifecycle event conflict"}
    assert _runtime_storage_state(project_id, execution_id) == before


def test_runtime_receipt_replay_preserves_historical_revisions(client: TestClient) -> None:
    project_id = _project(client, "historical-receipt-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "historical-receipt-claim")
    path = _path(project_id, claim)
    headers = _identity(claim, "historical-receipt-event")
    body = _terminal(1)
    original = client.post(path, headers=headers, json=body)
    assert original.status_code == 200, original.text
    historical_headers = {
        name: original.headers[name]
        for name in (
            "X-Rabbit-Execution-Id",
            "X-Rabbit-Project-Epoch",
            "X-Rabbit-Generation",
            "X-Rabbit-Knowledge-Revision",
            "X-Rabbit-Planning-Revision",
            "X-Rabbit-Event-Seq",
        )
    }
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision=knowledge_revision+3, "
            "planning_revision=planning_revision+4, event_seq=event_seq+5 WHERE id=?",
            (project_id,),
        )
        live = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id=?",
            (project_id,),
        ).fetchone())

    replay = client.post(path, headers=headers, json=body)

    assert replay.status_code == original.status_code == 200
    assert replay.content == original.content
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert original.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert {name: replay.headers[name] for name in historical_headers} == historical_headers
    assert live == (
        int(historical_headers["X-Rabbit-Knowledge-Revision"]) + 3,
        int(historical_headers["X-Rabbit-Planning-Revision"]) + 4,
        int(historical_headers["X-Rabbit-Event-Seq"]) + 5,
    )


def test_blob_receipt_key_alias_conflicts_before_active_defer(client: TestClient) -> None:
    project_id = _project(client, "blob-receipt-alias-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "blob-receipt-alias-claim")
    path = _path(project_id, claim)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    assert client.post(
        path, headers=_identity(claim, "blob-receipt-terminal"), json=_terminal(1)
    ).status_code == 200
    key = "blob-receipt-cleanup"
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO receipts (scope_key, project_id, actor_id, submission_key, "
            "request_hash, method, path, execution_id, status_code, response_body_json, "
            "response_meta_json, created_at) VALUES (?, ?, ?, ?, ?, 'POST', ?, ?, 200, '{}', '{}', ?)",
            (
                f"project:{project_id}", project_id, "service:dispatcher", key.encode(),
                "0" * 64, path, execution_id, utcnow(),
            ),
        )
    before = _runtime_storage_state(project_id, execution_id)

    response = client.post(
        path,
        headers=_identity(claim, key),
        json=_cleanup(2, payload={"supervisor_id": "linux-subreaper-v1"}),
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "Runtime lifecycle event conflict"
    assert _runtime_storage_state(project_id, execution_id) == before


@pytest.mark.parametrize(
    "corruption", ["blob-type", "blob-payload", "oversize-payload", "malformed-payload"]
)
def test_blob_or_oversize_predecessor_conflicts(
    client: TestClient, corruption: str,
) -> None:
    project_id = _project(client, f"predecessor-{corruption}-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, f"predecessor-{corruption}-claim")
    _conclude(client, project_id, step_id, claim, f"predecessor-{corruption}-conclude")
    path = _path(project_id, claim)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    assert client.post(
        path, headers=_identity(claim, f"predecessor-{corruption}-terminal"), json=_terminal(1)
    ).status_code == 200
    with db.get_conn() as conn:
        terminal_rows = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id=? "
            "AND execution_id=? AND typeof(type)='text' AND type='runtime_terminal'",
            (project_id, execution_id),
        ).fetchall()
        assert len(terminal_rows) == 1
        terminal_row = terminal_rows[0]
        terminal_event_seq = terminal_row["event_seq"]
        original_payload_json = terminal_row["payload_json"]
        if corruption == "blob-type":
            next_project_event_seq = conn.execute(
                "SELECT MAX(event_seq) + 1 FROM events WHERE project_id=?",
                (project_id,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
                "created_at, payload_json) VALUES (?, ?, CAST('runtime_terminal' AS BLOB), "
                "?, 'service:dispatcher', ?, ?)",
                (
                    project_id,
                    next_project_event_seq,
                    execution_id,
                    utcnow(),
                    json.dumps(
                        {"runtime_seq": 2, "payload": _terminal(2)["payload"]},
                        separators=(",", ":"),
                    ),
                ),
            )
            assert conn.execute(
                "SELECT COUNT(*) FROM events WHERE execution_id=? "
                "AND typeof(type)='text' AND type='runtime_terminal'",
                (execution_id,),
            ).fetchone()[0] == 1
        elif corruption == "blob-payload":
            updated = conn.execute(
                "UPDATE events SET payload_json=CAST(payload_json AS BLOB) "
                "WHERE project_id=? AND event_seq=? AND execution_id=? "
                "AND typeof(type)='text' AND type='runtime_terminal'",
                (project_id, terminal_event_seq, execution_id),
            )
            assert updated.rowcount == 1
        else:
            if corruption == "oversize-payload":
                original_envelope = json.loads(original_payload_json)
                assert original_envelope == {
                    "runtime_seq": 1,
                    "payload": _terminal(1)["payload"],
                }
                TypeAdapter(RuntimeLifecycleEventRequest).validate_python(
                    {"type": "runtime_terminal", **original_envelope}
                )
                byte_limit = 64 * 1024
                padding_bytes = byte_limit + 1 - len(
                    original_payload_json.encode("utf-8")
                )
                assert padding_bytes > 0
                stored_payload: str = original_payload_json + " " * padding_bytes
                assert len(stored_payload.encode("utf-8")) == byte_limit + 1
                assert json.loads(stored_payload) == original_envelope
                TypeAdapter(RuntimeLifecycleEventRequest).validate_python(
                    {"type": "runtime_terminal", **json.loads(stored_payload)}
                )
            else:
                stored_payload = "{"
            updated = conn.execute(
                "UPDATE events SET payload_json=? WHERE project_id=? AND event_seq=? "
                "AND execution_id=? AND typeof(type)='text' AND type='runtime_terminal'",
                (stored_payload, project_id, terminal_event_seq, execution_id),
            )
            assert updated.rowcount == 1
    before = _runtime_storage_state(project_id, execution_id)

    response = client.post(
        path,
        headers=_identity(claim, f"predecessor-{corruption}-cleanup"),
        json=_cleanup(2, payload={"supervisor_id": "linux-subreaper-v1"}),
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "Runtime lifecycle event conflict"
    assert _runtime_storage_state(project_id, execution_id) == before


def test_out_of_order_contiguous_runtime_history_conflicts_without_sorting(
    client: TestClient,
) -> None:
    project_id, claim, path, _headers = _terminal_receipt(client, "out-of-order-history")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    adapter = TypeAdapter(RuntimeLifecycleEventRequest)
    with db.get_conn() as conn:
        terminal_rows = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id=? "
            "AND execution_id=? AND typeof(type)='text' AND type='runtime_terminal'",
            (project_id, execution_id),
        ).fetchall()
        assert len(terminal_rows) == 1
        terminal_row = terminal_rows[0]
        terminal_envelope = json.loads(terminal_row["payload_json"])
        terminal_envelope["runtime_seq"] = 2
        adapter.validate_python({"type": "runtime_terminal", **terminal_envelope})
        stored_terminal = json.dumps(terminal_envelope, separators=(",", ":"))
        updated = conn.execute(
            "UPDATE events SET payload_json=? WHERE project_id=? AND event_seq=? "
            "AND execution_id=? AND typeof(type)='text' AND type='runtime_terminal'",
            (
                stored_terminal,
                project_id,
                terminal_row["event_seq"],
                execution_id,
            ),
        )
        assert updated.rowcount == 1
        project_event_seq = conn.execute(
            "SELECT event_seq FROM projects WHERE id=?", (project_id,)
        ).fetchone()[0]
        next_project_event_seq = project_event_seq + 1
        cleanup_envelope = {
            "runtime_seq": 1,
            "payload": _cleanup(1)["payload"],
        }
        adapter.validate_python({"type": "cleanup_confirmed", **cleanup_envelope})
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, 'cleanup_confirmed', ?, ?, ?, ?)",
            (
                project_id,
                next_project_event_seq,
                execution_id,
                "service:dispatcher",
                utcnow(),
                json.dumps(cleanup_envelope, separators=(",", ":")),
            ),
        )
        advanced = conn.execute(
            "UPDATE projects SET event_seq=? WHERE id=? AND event_seq=?",
            (next_project_event_seq, project_id, project_event_seq),
        )
        assert advanced.rowcount == 1
        stored_history = conn.execute(
            "SELECT type, payload_json FROM events WHERE project_id=? AND execution_id=? "
            "AND typeof(type)='text' AND type IN ('runtime_terminal', 'cleanup_confirmed') "
            "ORDER BY event_seq",
            (project_id, execution_id),
        ).fetchall()
        assert [
            json.loads(row["payload_json"])["runtime_seq"] for row in stored_history
        ] == [2, 1]
        for row in stored_history:
            adapter.validate_python(
                {"type": row["type"], **json.loads(row["payload_json"])}
            )
    before = _runtime_storage_state(project_id, execution_id)

    response = client.post(
        path,
        headers=_identity(claim, "out-of-order-third"),
        json=_terminal(3),
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "Runtime lifecycle event conflict"
    assert _runtime_storage_state(project_id, execution_id) == before


def test_cleanup_receipt_replay_requires_exact_stored_cleanup_event(
    client: TestClient,
) -> None:
    project_id, claim, path, headers, body = _cleanup_receipt(client, "exact-cleanup-event")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE execution_id=? "
            "AND type='cleanup_confirmed'",
            (execution_id,),
        ).fetchone()
        envelope = json.loads(row["payload_json"])
        envelope["payload"]["note"] = "different stored cleanup evidence"
        conn.execute(
            "UPDATE events SET payload_json=? WHERE project_id=? AND event_seq=?",
            (json.dumps(envelope, separators=(",", ":")), project_id, row["event_seq"]),
        )
    before = _runtime_storage_state(project_id, execution_id)

    replay = client.post(path, headers=headers, json=body)

    assert replay.status_code == 409
    assert replay.json()["detail"] == "Runtime lifecycle event conflict"
    assert _runtime_storage_state(project_id, execution_id) == before


@pytest.mark.parametrize("field", ["note", "supervisor_id"])
def test_cleanup_receipt_replay_rejects_whitespace_altered_stored_text(
    client: TestClient, field: str,
) -> None:
    project_id, claim, path, headers, body = _cleanup_receipt(
        client, f"whitespace-cleanup-{field}"
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE execution_id=? "
            "AND type='cleanup_confirmed'",
            (execution_id,),
        ).fetchone()
        envelope = json.loads(row["payload_json"])
        envelope["payload"][field] = f" {envelope['payload'][field]} "
        conn.execute(
            "UPDATE events SET payload_json=? WHERE project_id=? AND event_seq=?",
            (
                json.dumps(envelope, separators=(",", ":")),
                project_id,
                row["event_seq"],
            ),
        )
    before = _runtime_storage_state(project_id, execution_id)

    replay = client.post(path, headers=headers, json=body)

    assert replay.status_code == 409
    assert replay.json() == {"detail": "Runtime lifecycle event conflict"}
    assert _runtime_storage_state(project_id, execution_id) == before


def test_already_confirmed_active_cleanup_is_generic_conflict(client: TestClient) -> None:
    project_id, claim, path, _headers, _body = _cleanup_receipt(client, "active-confirmed")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status='running' WHERE execution_id=?",
            (execution_id,),
        )
    before = _runtime_storage_state(project_id, execution_id)

    response = client.post(
        path,
        headers=_identity(claim, "active-confirmed-new-key"),
        json=_cleanup(3),
    )

    assert response.status_code == 409
    assert response.json() == {"detail": "Runtime lifecycle event conflict"}
    assert _runtime_storage_state(project_id, execution_id) == before


def _local_reap_dispatcher(tmp_path, monkeypatch, client, resolution):
    from types import SimpleNamespace

    from cairn.dispatcher.protocol.client import ApiResult

    config_file = tmp_path / 'dispatch.json'
    local = {'workspace_root': str(tmp_path / 'workspaces')}
    if resolution is not None:
        local['cleanup_resolution'] = resolution
    config_file.write_text(json.dumps({
        'server': 'http://testserver',
        'runtime': {
            'execution': 'local', 'max_workers': 2, 'max_running_projects': 1,
            'max_project_workers': 2, 'interval': 1, 'healthcheck_timeout': 1,
            'worker_healthcheck': 'disabled', 'prompt_group': 'mock',
        },
        'tasks': {'decide': {'timeout': 5}, 'execute': {'timeout': 5, 'conclude_timeout': 5}},
        'workers': [{
            'name': 'executor', 'type': 'mock', 'task_types': ['decide', 'execute'],
            'max_running': 1, 'priority': 0,
        }],
        'local': local,
    }))
    monkeypatch.setenv('CAIRN_RUNTIME_ROOT', str(tmp_path / 'runtime'))
    loop = DispatcherLoop(config_file)

    def request_json(method, path, *, json=None, headers=None, **_kwargs):
        response = client.request(method, path, json=json, headers=headers)
        return ApiResult(response.status_code, response.json(), headers=response.headers)

    session = SimpleNamespace(get=lambda url, **kwargs: client.get(url, params=kwargs.get('params')))
    monkeypatch.setattr(loop.client, '_request_json', request_json)
    monkeypatch.setattr(loop.client, '_session', lambda: session)
    monkeypatch.setattr(loop, 'run_startup_healthchecks', lambda **_kwargs: None)
    monkeypatch.setattr(loop, '_validate_server_settings', lambda: None)
    return loop


@pytest.mark.skipif(sys.platform != 'darwin', reason='tests the unsupervised macOS local runtime')
def test_default_mac_local_reap_makes_failed_step_retry_eligible(
    client, tmp_path, monkeypatch,
):
    from cairn.dispatcher.runtime.cleanup_recovery import reconcile_dispatcher_local_cleanup

    loop = _local_reap_dispatcher(tmp_path, monkeypatch, client, None)
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, 'failed-default-claim')
    identity = ExecuteIdentity.from_headers(claim.headers)
    _release(client, project_id, step_id, claim, 'failed-default-release')
    terminal = client.post(
        _path(project_id, claim),
        headers=_identity(claim, 'failed-default-terminal'),
        json=_terminal(1, payload={
            'outcome': 'failed', 'exit_code': 1, 'reason': 'response parsing failed',
        }),
    )
    assert terminal.status_code == 200, terminal.text
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT generation, reconciliation_required FROM steps "
            "WHERE project_id=? AND id=?", (project_id, step_id),
        ).fetchone()) == (identity.generation + 1, 1)

    try:
        reconcile_dispatcher_local_cleanup(
            client=loop.client,
            step_store=loop.step_recovery,
            decision_store=loop.decision_recovery,
            active_execution_ids=frozenset(),
            shutting_down=lambda: False,
        )
        with db.get_conn() as conn:
            execution = conn.execute(
                "SELECT cleanup_confirmed FROM executions WHERE execution_id=?",
                (identity.execution_id,),
            ).fetchone()
            step = conn.execute(
                "SELECT generation, reconciliation_required FROM steps "
                "WHERE project_id=? AND id=?", (project_id, step_id),
            ).fetchone()
        assert execution['cleanup_confirmed'] == 1
        assert tuple(step) == (identity.generation + 2, 0)
        retry = _claim(client, project_id, step_id, 'failed-default-retry')
        assert retry.status_code == 200, retry.text
    finally:
        loop.close()


@pytest.mark.skipif(sys.platform != 'darwin', reason='tests the unsupervised macOS local runtime')
@pytest.mark.parametrize('resolution', [None, 'dispatcher_reap'])
def test_dispatcher_local_reap_sweep_unblocks_stopped_cli_project(client, tmp_path, monkeypatch, resolution):
    project_id = _project(client)
    for index in range(3):
        step_id = _step(project_id)
        claim = _claim(client, project_id, step_id, f'cli-claim-{index}')
        _conclude(client, project_id, step_id, claim, f'cli-conclude-{index}')
        # Historical CLI terminal events record the task outcome, not an exit code.
        terminal = client.post(_path(project_id, claim), headers=_identity(claim, f'cli-terminal-{index}'),
                               json=_terminal(1, payload={'exit_code': None}))
        assert terminal.status_code == 200, terminal.text
    stopped = _status(client, project_id, 'stopped', 'stop-local', 0)
    assert stopped.status_code == 200, stopped.text
    before = _status(client, project_id, 'active', 'resume-before-sweep', 1)
    assert before.status_code == 409, before.text
    assert 'cleanup' in before.text

    _local_reap_dispatcher(tmp_path, monkeypatch, client, resolution).run(once=True)

    after = _status(client, project_id, 'active', 'resume-after-sweep', 1)
    assert after.status_code == 200, after.text
    with db.get_conn() as conn:
        cleanup_events = conn.execute(
            "SELECT payload_json FROM events WHERE project_id=? AND type='cleanup_confirmed'",
            (project_id,),
        ).fetchall()
    assert len(cleanup_events) == 3
    assert all(json.loads(row[0])['payload']['supervisor_id'] == 'dispatcher-local-reap-v1'
               for row in cleanup_events)


def _approve_local_retry(client, project_id, step_id, claim, key):
    return client.post(
        f'/projects/{project_id}/steps/{step_id}/reconcile',
        headers=_identity(claim, key) | {'X-Rabbit-Expected-Project-Epoch': '1'},
        json={'disposition': 'retry_safe', 'note': 'Reviewed local execution'},
    )


@pytest.mark.skipif(sys.platform != 'darwin', reason='tests the unsupervised macOS local runtime')
@pytest.mark.parametrize('action, success_status', [('resume', 200), ('reopen', 200), ('delete', 204), ('retry', 200)])
@pytest.mark.parametrize('resolution', [None, 'dispatcher_reap'])
def test_local_process_cleanup_confirmation_unblocks_lifecycle(
    client, tmp_path, monkeypatch, action, success_status, resolution,
):
    from cairn.dispatcher.runtime.fs import local_dispatcher_lock
    from cairn.dispatcher.runtime.runtime_terminal import TRUSTED_CLEANUP_SUPERVISORS
    from cairn.dispatcher.tasks.execute import run_execute_task

    loop = _local_reap_dispatcher(tmp_path, monkeypatch, client, resolution)
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, 'forward-claim')
    project = loop.client.get_project(project_id)
    step = next(step for step in project.steps if step.id == step_id)
    identity = ExecuteIdentity.from_headers(claim.headers)
    root = f'/projects/{project_id}'
    cancellation = TaskCancellation()
    communicate = LocalProcess.communicate

    def stop_after_reap(process, timeout):
        assert process._process is not None and process._process.poll() is None
        with db.get_conn() as conn:
            assert tuple(conn.execute(
                "SELECT status, cleanup_confirmed FROM executions WHERE execution_id=?",
                (identity.execution_id,),
            ).fetchone()) == ('running', 0)
            assert tuple(conn.execute(
                "SELECT generation, reconciliation_required, active_execution_id "
                "FROM steps WHERE project_id=? AND id=?", (project_id, step_id),
            ).fetchone()) == (identity.generation, 0, identity.execution_id)
        result = communicate(process, timeout)
        assert result.reaped
        if action in {'reopen', 'delete'}:
            terminal = client.post(f'{root}/complete', json={
                'from': ['origin'], 'description': 'done', 'worker': 'operator',
            })
            cancellation.cancel('project_completed')
        else:
            terminal = client.put(
                f'{root}/status',
                headers={'Idempotency-Key': 'forward-stop', 'X-Rabbit-Expected-Project-Epoch': '0'},
                json={'status': 'stopped'} | (
                    {'interruption_policy': 'operator_retry_on_resume'} if action == 'resume' else {}
                ),
            )
            cancellation.cancel('project_stopped')
        assert terminal.status_code == 200, terminal.text
        return result

    monkeypatch.setattr(LocalProcess, 'communicate', stop_after_reap)
    try:
        with local_dispatcher_lock(loop._local_runtime_root):
            outcome = run_execute_task(
                loop.config, loop.client, loop.container_manager, project, 'facts: []', step,
                loop.config.workers[0], identity, 'forward-release', 'forward-commit', cancellation,
                recovery_store=loop.step_recovery,
            )
        assert outcome == 'cancelled'
        with db.get_conn() as conn:
            events = conn.execute(
                "SELECT type,payload_json FROM events WHERE execution_id=? "
                "AND type IN ('runtime_terminal','cleanup_confirmed') ORDER BY event_seq",
                (identity.execution_id,),
            ).fetchall()
        assert [row['type'] for row in events] == [
            'runtime_terminal', 'cleanup_confirmed',
        ]
        assert json.loads(events[1]['payload_json']) == {'runtime_seq': 2, 'payload': {
            'supervisor_id': 'dispatcher-local-reap-v1', 'processes_remaining': 0,
            'reaped': True, 'pipes_drained': True,
            'note': TRUSTED_CLEANUP_SUPERVISORS['dispatcher-local-reap-v1'],
        }}
        if action == 'resume':
            response = _status(client, project_id, 'active', 'forward-resume', 1)
        elif action == 'reopen':
            response = client.post(f'{root}/reopen', json={'description': 'more', 'creator': 'operator'})
        elif action == 'delete':
            response = client.delete(root)
        else:
            response = _status(
                client, project_id, 'active', 'forward-automatic-retry', 1,
            )
        assert response.status_code == success_status, response.text
    finally:
        loop.close()


@pytest.mark.skipif(sys.platform != 'darwin', reason='tests the unsupervised macOS local runtime')
def test_dispatcher_local_reap_does_not_infer_exit_from_echild(tmp_path):
    process = LocalProcess([sys.executable, '-c', 'pass'], str(tmp_path), {}, dispatcher_reap=True)
    process.start()
    # A different waiter took the wait status. In particular Popen.wait() can
    # mask this as a return code of zero; it must not authorize cleanup.
    os.waitpid(process._process.pid, 0)
    result = process.communicate(5)
    assert result.reaped is False
    assert result.cleanup_supervisor_id is None
    assert result.processes_remaining is None


@pytest.mark.skipif(sys.platform != 'darwin', reason='tests the unsupervised macOS local runtime')
@pytest.mark.parametrize('evidence, expected', [
    ('sdk_exit', 1), ('sdk_finish_only', 0), ('journal_reap', 1),
    ('journal_observed_only', 0), ('missing', 0), ('null_exit', 0), ('succeeded_decide', 1),
])
def test_dispatcher_local_reap_sweep_requires_durable_exit_evidence(
    client, tmp_path, monkeypatch, evidence, expected,
):
    from cairn.dispatcher.runtime.runtime_terminal import (
        begin_cleanup_observation, cleanup_owner_digest, record_cleanup_observation,
    )

    project_id = _project(client)
    loop = _local_reap_dispatcher(tmp_path, monkeypatch, client, 'dispatcher_reap')
    if evidence == 'succeeded_decide':
        from uuid import uuid4

        execution_id = str(uuid4())
        with db.get_conn() as conn:
            conn.execute(
                "INSERT INTO executions(execution_id,project_id,kind,worker,owner_actor,project_epoch,"
                "generation,status,finished_at) VALUES (?,?,'decide','planner','service:dispatcher',0,1,"
                "'succeeded',?)",
                (execution_id, project_id, utcnow()),
            )
    else:
        step_id = _step(project_id)
        claim = _claim(client, project_id, step_id, 'evidence-claim')
        identity = ExecuteIdentity.from_headers(claim.headers)
        execution_id = identity.execution_id
        if evidence.startswith('sdk_'):
            path = f'/projects/{project_id}/steps/{step_id}'
            published = client.post(
                f'{path}/facts', headers=_identity(claim, 'evidence-publish'),
                json={'description': 'SDK result', 'kind': 'inference',
                      'source_fact_ids': ['origin'], 'artifact_ids': []},
            )
            assert published.status_code == 200, published.text
            finished = client.post(
                f'{path}/finish', headers=_identity(claim, 'evidence-finish'),
                json={'outcome_fact_id': published.json()['id']},
            )
            assert finished.status_code == 200, finished.text
            terminal = client.post(
                _path(project_id, claim), headers=_identity(claim, 'evidence-terminal'),
                json=_terminal(1, payload={'exit_code': 0 if evidence == 'sdk_exit' else None}),
            )
            assert terminal.status_code == 200, terminal.text
        else:
            _release(client, project_id, step_id, claim, 'evidence-release')
        if evidence == 'null_exit':
            terminal = client.post(
                _path(project_id, claim), headers=_identity(claim, 'evidence-terminal'),
                json=_terminal(1, payload={'outcome': 'failed', 'exit_code': None, 'reason': 'unhealthy'}),
            )
            assert terminal.status_code == 200, terminal.text
        if evidence.startswith('journal_'):
            project = loop.client.get_project(project_id)
            step = next(step for step in project.steps if step.id == step_id)
            cwd = loop.container_manager.ensure_running(project_id)
            process = LocalProcess([sys.executable, '-c', 'pass'], cwd, {},
                                   dispatcher_reap=evidence == 'journal_reap')
            process.start()
            observation = {}
            attempt = begin_cleanup_observation(observation, owner_digest=cleanup_owner_digest(
                'execute', project_id, project.project.created_at, step_id, step.created_at,
                execution_id, identity.project_epoch, identity.generation, 'execute',
            ))
            record_cleanup_observation(observation, process.communicate(5), attempt=attempt)
            loop.step_recovery.save({
                **observation, 'project_id': project_id, 'step_id': step_id,
                'instance': [project.project.created_at, step.created_at], 'status': 'needs_attention',
                'execution_id': execution_id, 'project_epoch': identity.project_epoch,
                'generation': identity.generation, 'lease_expires_at': identity.lease_expires_at,
                'commit_key': 'archived-commit', 'runtime_seq': 0, 'runtime_terminal_recorded': False,
                'runtime_terminal_key': 'archived-terminal', 'cleanup_event_key': 'archived-cleanup',
            })
            assert loop.step_recovery.archive(project_id, step_id)
    stopped = _status(client, project_id, 'stopped', 'evidence-stop', 0)
    assert stopped.status_code == 200, stopped.text
    before = _runtime_storage_state(project_id, execution_id)
    loop.run(once=True)
    after = _runtime_storage_state(project_id, execution_id)
    assert after[1][1] == expected
    if expected:
        assert len(after[2]) == len(before[2]) + 1
        assert after[2][-1][2] == 'cleanup_confirmed'
        assert json.loads(after[2][-1][4])['payload']['supervisor_id'] == 'dispatcher-local-reap-v1'
    else:
        assert after == before


def test_dispatcher_local_reap_transport_does_not_send_with_default_gate(monkeypatch):
    client = CairnClient('http://testserver')
    monkeypatch.setattr(client, '_request_json', lambda *_a, **_kw: pytest.fail('unexpected POST'))
    result = client.record_runtime_event(
        'p1', ExecuteIdentity('00000000-0000-4000-8000-000000000001', 0, 1, ''),
        1, 'cleanup_confirmed', _cleanup(1, payload={
            'supervisor_id': ' dispatcher-local-reap-v1 ',
        })['payload'],
        'gate-disabled',
    )
    assert not result.ok and result.uncertain


@pytest.mark.skipif(sys.platform != 'darwin', reason='uses the actual macOS process table')
def test_process_absence_attest_cli_refuses_live_worker_and_unblocks_stopped_project(
    client, tmp_path, monkeypatch,
):
    import subprocess

    from click.testing import CliRunner

    from cairn.cli import main
    from cairn.dispatcher.runtime.fs import local_dispatcher_lock

    loop = _local_reap_dispatcher(tmp_path, monkeypatch, client, 'dispatcher_reap')
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, 'attest-claim')
    execution_id = claim.headers['X-Rabbit-Execution-Id']
    assert _status(client, project_id, 'stopped', 'attest-stop', 0).status_code == 200
    assert _status(client, project_id, 'active', 'attest-resume-before', 1).status_code == 409
    cwd = loop.container_manager.ensure_running(project_id)
    with local_dispatcher_lock(loop._local_runtime_root):
        pass
    # Use a distinctive configured command; the live process should also block
    # on its workspace even if its command line cannot identify it as a worker.
    config = json.loads(loop.config_path.read_text())
    config['runtime']['prompt_group'] = 'default'
    config['workers'][0].update(type='pi', env={'PI_CLI': 'rabbit-unmistakable-fixture-command'})
    loop.config_path.write_text(json.dumps(config))
    argv = [
        'recover-local-cleanup', 'attest', '--config', str(loop.config_path),
        '--db-path', str(tmp_path / 'cairn.db'), '--execution-id', execution_id,
        '--expected-project-id', project_id, '--operator-id', 'operator:test',
        '--idempotency-key', 'attest-absence', '--note', 'Legacy cancelled execution',
        '--confirm-process-absence',
    ]
    before = _runtime_storage_state(project_id, execution_id)
    try:
        with local_dispatcher_lock(loop._local_runtime_root):
            locked = CliRunner().invoke(main, argv)
            assert locked.exit_code == 1 and 'already owns runtime root' in locked.output
        for directory, args in ((cwd, []), ('/', ['rabbit-unmistakable-fixture-command'])):
            process = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)', *args], cwd=directory)
            try:
                refused = CliRunner().invoke(main, argv)
                assert refused.exit_code == 1, refused.output
                assert f'PIDs {process.pid}' in refused.output
                assert _runtime_storage_state(project_id, execution_id) == before
            finally:
                process.terminate()
                process.wait(timeout=5)
        result = CliRunner().invoke(main, argv)
        assert result.exit_code == 0, result.output
        body = json.loads(result.output)
        assert body['cleanup_resolution'] == 'process_absence_attestation'
        assert body['cleanup_confirmed'] is False
        replayed = CliRunner().invoke(main, argv)
        assert replayed.exit_code == 0 and json.loads(replayed.output) == body
        after = _runtime_storage_state(project_id, execution_id)
        assert len(after[2]) == len(before[2]) + 1 and len(after[3]) == len(before[3]) + 1
        event = json.loads(after[2][-1][4])
        assert event['scan']['method'] == 'darwin-ps-lsof-v1'
        assert event['scan']['matching_pids'] == [] and event['scan']['inspected_count'] > 0
        assert len(event['scan']['scope_sha256']) == len(event['scan']['process_table_sha256']) == 64
        lifecycle = client.get(f'/projects/{project_id}/lifecycle').json()
        execution = next(item for item in lifecycle['executions'] if item['execution_id'] == execution_id)
        assert execution['cleanup_resolution'] == 'process_absence_attestation'
        assert _approve_local_retry(client, project_id, step_id, claim, 'attest-approve').status_code == 200
        resumed = _status(client, project_id, 'active', 'attest-resume-after', 1)
        assert resumed.status_code == 200, resumed.text
    finally:
        loop.close()
