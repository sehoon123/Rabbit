from __future__ import annotations

import json

from fastapi import Depends, FastAPI, Request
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


def _seed_and_claim(client: TestClient, *, key: str = "heartbeat-claim"):
    project = client.post(
        "/projects",
        headers={"Idempotency-Key": f"{key}-project"},
        json={"title": "heartbeat", "origin": "start", "goal": "finish"},
    )
    project_id = project.json()["project"]["id"]
    with db.get_conn() as conn:
        step_id = next_step_id(conn, project_id)
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at) "
            "VALUES (?, ?, 'inspect', 'decider', ?)",
            (step_id, project_id, utcnow()),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, 'origin')",
            (step_id, project_id),
        )
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": key},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200, claim.text
    return project_id, step_id, claim


def _headers(claim, key: str) -> dict[str, str]:
    return {
        "Idempotency-Key": key,
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }


def test_heartbeat_openapi_uses_exact_required_identity_headers() -> None:
    for path in (
        "/projects/{project_id}/steps/{step_id}/heartbeat",
        "/projects/{project_id}/intents/{intent_id}/heartbeat",
    ):
        parameters = app.openapi()["paths"][path]["post"]["parameters"]
        names = {parameter["name"] for parameter in parameters if parameter["in"] == "header"}
        assert {
            "Idempotency-Key",
            "X-Rabbit-Execution-Id",
            "X-Rabbit-Project-Epoch",
            "X-Rabbit-Generation",
        } <= names
        assert "X-Rabbit-Step-Generation" not in names


def test_heartbeat_requires_all_well_formed_identity_and_idempotency_headers(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client)
    path = f"/projects/{project_id}/steps/{step_id}/heartbeat"

    missing = client.post(path, json={"worker": "executor"})
    malformed_id = client.post(
        path,
        headers=_headers(claim, "malformed-id") | {"X-Rabbit-Execution-Id": "not-a-uuid"},
        json={"worker": "executor"},
    )
    malformed_generation = client.post(
        path,
        headers=_headers(claim, "malformed-generation") | {"X-Rabbit-Generation": "one"},
        json={"worker": "executor"},
    )

    assert (missing.status_code, malformed_id.status_code, malformed_generation.status_code) == (
        422,
        422,
        422,
    )


def test_heartbeat_rejects_non_host_actor_before_transition(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="heartbeat-host-only")

    def session_actor(request: Request) -> None:
        request.state.actor_id = "user:test"
        request.state.auth_kind = "session"

    from cairn.server.routers import steps

    test_app = FastAPI()
    test_app.include_router(steps.router, dependencies=[Depends(session_actor)])
    response = TestClient(test_app).post(
        f"/projects/{project_id}/steps/{step_id}/heartbeat",
        headers=_headers(claim, "session-heartbeat"),
        json={"worker": "executor"},
    )

    assert response.status_code == 403
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, started_at FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    assert tuple(execution) == ("claimed", None)


def test_heartbeat_starts_once_extends_once_and_replays_stored_receipt(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client)
    path = f"/projects/{project_id}/steps/{step_id}/heartbeat"
    headers = _headers(claim, "heartbeat-replay")

    first = client.post(path, headers=headers, json={"worker": "executor"})
    with db.get_conn() as conn:
        first_execution = conn.execute(
            "SELECT status, started_at, lease_expires_at FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        first_step = conn.execute(
            "SELECT last_heartbeat_at FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        revisions = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()

    replay = client.post(path, headers=headers, json={"worker": "executor"})
    body_conflict = client.post(path, headers=headers, json={"worker": "other"})
    wrong_tuple = client.post(
        path,
        headers=headers | {"Idempotency-Key": "wrong-tuple", "X-Rabbit-Generation": "99"},
        json={"worker": "executor"},
    )
    with db.get_conn() as conn:
        replay_execution = conn.execute(
            "SELECT status, started_at, lease_expires_at FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        replay_step = conn.execute(
            "SELECT last_heartbeat_at FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        replay_revisions = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()

    assert first.status_code == replay.status_code == 200
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == first.json()
    assert tuple(first_execution) == tuple(replay_execution)
    assert tuple(first_step) == tuple(replay_step)
    assert first_execution["status"] == "running"
    assert first_execution["started_at"] is not None
    assert first.headers["X-Rabbit-Lease-Expires-At"] == first_execution["lease_expires_at"]
    # Heartbeat authority is a receipt chain held by the execution; it does not
    # consume Project event capacity, and replay appends no receipt member.
    assert tuple(revisions) == tuple(replay_revisions) == (0, 0, 1)
    assert body_conflict.status_code == wrong_tuple.status_code == 409


def test_pre_anchor_execute_claim_can_upgrade_on_first_heartbeat(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="pre-anchor-active")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? "
            "AND execution_id = ? AND type = 'execution.claimed'",
            (json.dumps({"step_id": step_id, "worker": "executor"}, separators=(",", ":")),
             project_id, execution_id),
        )
        conn.execute(
            "UPDATE projects SET authority_commitment_cutover_event_seq = ("
            "SELECT event_seq FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'execution.claimed') WHERE id = ?",
            (project_id, execution_id, project_id),
        )
    renewed = client.post(
        f"/projects/{project_id}/steps/{step_id}/heartbeat",
        headers=_headers(claim, "pre-anchor-upgrade"),
        json={"worker": "executor"},
    )
    assert renewed.status_code == 200, renewed.text
    with db.get_conn() as conn:
        storage = conn.execute(
            "SELECT input_snapshot_json FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()[0]
    assert '"heartbeat_chain"' in storage


def test_post_cutover_claim_without_authority_blocks_heartbeat(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="damaged-anchor")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? "
            "AND execution_id = ? AND type = 'execution.claimed'",
            (json.dumps({"step_id": step_id, "worker": "executor"}, separators=(",", ":")),
             project_id, execution_id),
        )
    rejected = client.post(
        f"/projects/{project_id}/steps/{step_id}/heartbeat",
        headers=_headers(claim, "damaged-anchor-heartbeat"),
        json={"worker": "executor"},
    )
    assert rejected.status_code == 409
    assert rejected.json()["detail"] == "Execute heartbeat authority chain is invalid"


def test_heartbeat_receipt_failure_rolls_back_domain_transition(client, monkeypatch) -> None:
    from cairn.server.routers import steps

    project_id, step_id, claim = _seed_and_claim(client)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        before_execution = conn.execute(
            "SELECT status, started_at, lease_expires_at FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        before_step = conn.execute(
            "SELECT last_heartbeat_at FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("injected heartbeat receipt failure")

    monkeypatch.setattr(steps, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected heartbeat receipt failure"):
        client.post(
            f"/projects/{project_id}/steps/{step_id}/heartbeat",
            headers=_headers(claim, "heartbeat-rollback"),
            json={"worker": "executor"},
        )

    with db.get_conn() as conn:
        after_execution = conn.execute(
            "SELECT status, started_at, lease_expires_at FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        after_step = conn.execute(
            "SELECT last_heartbeat_at FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        heartbeat_receipts = conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE path LIKE '%/heartbeat'"
        ).fetchone()[0]

    assert tuple(after_execution) == tuple(before_execution)
    assert tuple(after_step) == tuple(before_step)
    assert heartbeat_receipts == 0


def test_heartbeat_receipt_trigger_cannot_mutate_state_or_add_phantom_event(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="heartbeat-trigger")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        before_project = tuple(conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,),
        ).fetchone())
        before_execution = tuple(conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,),
        ).fetchone())
        before_step = tuple(conn.execute(
            "SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id),
        ).fetchone())
        before_events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
        ).fetchone()[0]
        conn.execute(
            "CREATE TRIGGER distort_execute_heartbeat AFTER INSERT ON receipts "
            "WHEN NEW.path LIKE '%/heartbeat' BEGIN "
            "UPDATE executions SET lease_expires_at = '2099-01-01T00:00:00Z' "
            "WHERE execution_id = NEW.execution_id; "
            "UPDATE projects SET event_seq = event_seq + 1 WHERE id = NEW.project_id; "
            "INSERT INTO events(project_id,event_seq,type,execution_id,actor_id,created_at,payload_json) "
            "VALUES(NEW.project_id,(SELECT event_seq FROM projects WHERE id=NEW.project_id),"
            "'goal.created',NULL,'trigger',NEW.created_at,'{}'); END"
        )
    rejected = client.post(
        f"/projects/{project_id}/steps/{step_id}/heartbeat",
        headers=_headers(claim, "heartbeat-trigger-member"),
        json={"worker": "executor"},
    )
    assert rejected.status_code == 409, rejected.text
    with db.get_conn() as conn:
        assert tuple(conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()) == before_project
        assert tuple(conn.execute("SELECT * FROM executions WHERE execution_id = ?", (execution_id,)).fetchone()) == before_execution
        assert tuple(conn.execute("SELECT * FROM steps WHERE project_id = ? AND id = ?", (project_id, step_id)).fetchone()) == before_step
        assert conn.execute("SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)).fetchone()[0] == before_events
        assert conn.execute(
            "SELECT 1 FROM receipts WHERE submission_key = 'heartbeat-trigger-member'"
        ).fetchone() is None


def test_stale_and_expired_heartbeat_conflicts_do_not_disclose_or_change_successor(client) -> None:
    project_id, step_id, first = _seed_and_claim(client, key="stale-first")
    first_execution_id = first.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'expired', lease_expires_at = ?, finished_at = ?, "
            "revoked_at = ?, reason = 'lease_expired' WHERE execution_id = ?",
            ("2000-01-01T00:00:00Z", utcnow(), utcnow(), first_execution_id),
        )
        conn.execute(
            "UPDATE steps SET active_execution_id = NULL, worker = NULL "
            "WHERE project_id = ? AND id = ? AND active_execution_id = ?",
            (project_id, step_id, first_execution_id),
        )
    successor = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "stale-successor"},
        json={"worker": "executor"},
    )
    successor_id = successor.headers["X-Rabbit-Execution-Id"]

    responses = [
        client.post(
            f"/projects/{project_id}/{route}/{step_id}/heartbeat",
            headers=_headers(first, f"stale-{route}"),
            json={"worker": "executor"},
        )
        for route in ("steps", "intents")
    ]
    with db.get_conn() as conn:
        current = conn.execute(
            "SELECT generation, active_execution_id, last_heartbeat_at FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        successor_execution = conn.execute(
            "SELECT status, started_at FROM executions WHERE execution_id = ?",
            (successor_id,),
        ).fetchone()

    assert [response.status_code for response in responses] == [409, 409]
    assert all(successor_id not in response.text for response in responses)
    assert tuple(current[:2]) == (2, successor_id)
    assert tuple(successor_execution) == ("claimed", None)


def test_intent_heartbeat_alias_requires_same_headers_and_uses_same_transition(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="alias-claim")
    path = f"/projects/{project_id}/intents/{step_id}/heartbeat"

    missing = client.post(path, json={"worker": "executor"})
    accepted = client.post(
        path,
        headers=_headers(claim, "alias-heartbeat"),
        json={"worker": "executor"},
    )

    assert missing.status_code == 422
    assert accepted.status_code == 200
    assert accepted.headers["X-Rabbit-Execution-Id"] == claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, started_at FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    assert execution["status"] == "running"
    assert execution["started_at"] is not None
