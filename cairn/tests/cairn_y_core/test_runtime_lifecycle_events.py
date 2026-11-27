from __future__ import annotations

import json

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest
from pydantic import TypeAdapter, ValidationError

from cairn.server import db
from cairn.server.app import app
from cairn.server.models import RuntimeLifecycleEventRequest
from cairn.server.routers import runtime_events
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
            json=_cleanup(1),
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
    with db.get_conn() as conn:
        before_revisions = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
        )
    headers = _identity(claim, "cleanup-once")
    first = client.post(path, headers=headers, json=_cleanup(1))
    replay = client.post(path, headers=headers, json=_cleanup(1))
    new_key = client.post(
        path, headers=_identity(claim, "cleanup-twice"), json=_cleanup(2)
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


def test_succeeded_cleanup_makes_stopped_project_eligible_for_clean_resume(
    client: TestClient,
) -> None:
    project_id = _project(client, "clean-resume-after-cleanup")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "clean-resume-claim")
    _conclude(client, project_id, step_id, claim, "clean-resume-conclude")
    assert _status(client, project_id, "stopped", "clean-resume-stop", 0).status_code == 200
    assert _status(client, project_id, "active", "clean-resume-before-cleanup", 1).status_code == 409

    cleanup = client.post(
        _path(project_id, claim),
        headers=_identity(claim, "clean-resume-cleanup"),
        json=_cleanup(1),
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


def test_cancelled_cleanup_does_not_clear_quarantine_or_allow_resume_or_reclaim(
    client: TestClient,
) -> None:
    project_id = _project(client, "quarantined-cleanup-project")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "quarantined-cleanup-claim")
    _release(client, project_id, step_id, claim, "quarantined-release")
    assert _status(client, project_id, "stopped", "quarantined-stop", 0).status_code == 200

    cleanup = client.post(
        _path(project_id, claim),
        headers=_identity(claim, "quarantined-cleanup"),
        json=_cleanup(1),
    )
    resume = _status(client, project_id, "active", "quarantined-resume", 1)
    reclaim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "quarantined-reclaim"},
        json={"worker": "executor"},
    )
    assert cleanup.status_code == 200, cleanup.text
    assert resume.status_code == 409
    assert reclaim.status_code == 403  # stopped project remains unavailable for claims

    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, cleanup_confirmed FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    assert step["reconciliation_required"] == 1
    assert tuple(execution) == ("cancelled", 1)
