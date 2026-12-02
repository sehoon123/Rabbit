from __future__ import annotations

from fastapi.testclient import TestClient
import json
import time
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


def _seed_and_claim(client: TestClient, *, key: str = "release-claim"):
    project = client.post(
        "/projects",
        headers={"Idempotency-Key": f"{key}-project"},
        json={"title": "release", "origin": "start", "goal": "finish"},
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


def test_release_requires_identity_and_terminalizes_exact_execution(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client)
    path = f"/projects/{project_id}/steps/{step_id}/release"

    alias_path = f"/projects/{project_id}/intents/{step_id}/release"
    assert client.post(path, json={"worker": "executor"}).status_code == 422
    assert client.post(alias_path, json={"worker": "executor"}).status_code == 422
    assert client.post(
        path,
        headers=_headers(claim, "bad-release") | {"X-Rabbit-Generation": "bad"},
        json={"worker": "executor"},
    ).status_code == 422
    assert client.post(
        alias_path,
        headers=_headers(claim, "zero-release") | {"X-Rabbit-Generation": "0"},
        json={"worker": "executor"},
    ).status_code == 422

    released = client.post(
        path,
        headers=_headers(claim, "release-once"),
        json={"worker": "executor"},
    )
    assert released.status_code == 200, released.text
    assert released.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert released.headers["X-Rabbit-Event-Seq"] == "2"

    execution_id = claim.headers["X-Rabbit-Execution-Id"]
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
        event = conn.execute(
            "SELECT type, execution_id FROM events WHERE project_id = ? ORDER BY event_seq DESC LIMIT 1",
            (project_id,),
        ).fetchone()
        receipt_count = conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE path = ?", (path,)
        ).fetchone()[0]

    assert execution["status"] == "cancelled"
    assert execution["finished_at"] and execution["revoked_at"]
    assert execution["reason"] == "dispatcher_release"
    assert execution["cleanup_confirmed"] == 0
    assert tuple(step) == (2, None, None, None, 1)
    assert tuple(event) == ("execution.cancelled", execution_id)
    assert receipt_count == 1
    assert client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "blocked-successor"},
        json={"worker": "executor"},
    ).status_code == 409


def test_release_same_key_replays_original_and_new_key_conflicts(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="release-replay-claim")
    path = f"/projects/{project_id}/steps/{step_id}/release"
    headers = _headers(claim, "release-replay")

    first = client.post(path, headers=headers, json={"worker": "executor"})
    replay = client.post(path, headers=headers, json={"worker": "executor"})
    stale_new_key = client.post(
        path,
        headers=headers | {"Idempotency-Key": "release-new-key"},
        json={"worker": "executor"},
    )

    assert first.status_code == replay.status_code == 200
    assert replay.json() == first.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    for name in (
        "X-Rabbit-Execution-Id",
        "X-Rabbit-Project-Epoch",
        "X-Rabbit-Generation",
        "X-Rabbit-Lease-Expires-At",
        "X-Rabbit-Knowledge-Revision",
        "X-Rabbit-Planning-Revision",
        "X-Rabbit-Event-Seq",
    ):
        assert replay.headers[name] == first.headers[name]
    assert stale_new_key.status_code == 409
    assert "active_execution" not in stale_new_key.text


def test_release_after_heartbeat_replays_with_chain_tip_lease(client) -> None:
    project_id, step_id, claim = _seed_and_claim(
        client, key="release-heartbeat-claim",
    )
    time.sleep(1.05)
    heartbeat = client.post(
        f"/projects/{project_id}/steps/{step_id}/heartbeat",
        headers=_headers(claim, "release-heartbeat"),
        json={"worker": "executor"},
    )
    assert heartbeat.status_code == 200, heartbeat.text
    assert (
        heartbeat.headers["X-Rabbit-Lease-Expires-At"]
        != claim.headers["X-Rabbit-Lease-Expires-At"]
    )

    path = f"/projects/{project_id}/steps/{step_id}/release"
    headers = _headers(claim, "release-after-heartbeat")
    first = client.post(path, headers=headers, json={"worker": "executor"})
    replay = client.post(path, headers=headers, json={"worker": "executor"})

    assert first.status_code == replay.status_code == 200
    assert first.headers["X-Rabbit-Lease-Expires-At"] == (
        heartbeat.headers["X-Rabbit-Lease-Expires-At"]
    )
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == first.json()


def test_release_rejects_unanchored_post_cutover_claim(client) -> None:
    project_id, step_id, claim = _seed_and_claim(
        client, key="release-unanchored-claim",
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND execution_id = ? AND type = 'execution.claimed'",
            (project_id, execution_id),
        ).fetchone()
        payload = json.loads(event["payload_json"])
        payload.pop("authority_sha256")
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(payload, separators=(",", ":"), sort_keys=True),
                project_id,
                event["event_seq"],
            ),
        )

    released = client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers=_headers(claim, "release-unanchored"),
        json={"worker": "executor"},
    )
    assert released.status_code == 409
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        receipt_count = conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE execution_id = ? "
            "AND path LIKE '%/release'",
            (execution_id,),
        ).fetchone()[0]
    assert execution["status"] == "claimed"
    assert receipt_count == 0


def test_release_replay_rejects_duplicate_receipt_members(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="release-duplicate-claim")
    path = f"/projects/{project_id}/steps/{step_id}/release"
    headers = _headers(claim, "release-duplicate")
    first = client.post(path, headers=headers, json={"worker": "executor"})
    assert first.status_code == 200, first.text

    with db.get_conn() as conn:
        stored = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE execution_id = ? AND path = ?",
            (claim.headers["X-Rabbit-Execution-Id"], path),
        ).fetchone()
        metadata = json.loads(stored["response_meta_json"])
        duplicate = (
            '{"planning_revision":999,'
            + json.dumps(metadata, separators=(",", ":"), sort_keys=True)[1:]
        )
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? "
            "WHERE execution_id = ? AND path = ?",
            (duplicate, claim.headers["X-Rabbit-Execution-Id"], path),
        )

    replay = client.post(path, headers=headers, json={"worker": "executor"})
    assert replay.status_code == 409, replay.text
    assert replay.json()["detail"] == "Execute release receipt is invalid"


def test_stale_release_cannot_clear_manually_seeded_successor(client) -> None:
    project_id, step_id, first = _seed_and_claim(client, key="stale-release-claim")
    first_id = first.headers["X-Rabbit-Execution-Id"]
    successor_id = "00000000-0000-4000-8000-000000000099"
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'expired', finished_at = ?, revoked_at = ?, "
            "reason = 'test_replaced' WHERE execution_id = ?",
            (now, now, first_id),
        )
        conn.execute(
            "INSERT INTO executions "
            "(execution_id, project_id, kind, step_id, worker, owner_actor, project_epoch, "
            "generation, status, lease_expires_at, cleanup_confirmed) "
            "VALUES (?, ?, 'execute', ?, 'executor', 'service:dispatcher', 0, 2, "
            "'claimed', '2099-01-01T00:00:00Z', 0)",
            (successor_id, project_id, step_id),
        )
        conn.execute(
            "UPDATE steps SET generation = 2, active_execution_id = ?, worker = 'executor' "
            "WHERE project_id = ? AND id = ?",
            (successor_id, project_id, step_id),
        )

    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers=_headers(first, "stale-release"),
        json={"worker": "executor"},
    )

    assert response.status_code == 409
    assert successor_id not in response.text
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        successor = conn.execute(
            "SELECT status, revoked_at FROM executions WHERE execution_id = ?",
            (successor_id,),
        ).fetchone()
    assert tuple(step) == (2, successor_id, "executor", 0)
    assert tuple(successor) == ("claimed", None)


def test_intent_release_alias_uses_same_transition(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="alias-release-claim")
    response = client.post(
        f"/projects/{project_id}/intents/{step_id}/release",
        headers=_headers(claim, "alias-release"),
        json={"worker": "executor"},
    )

    assert response.status_code == 200
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        step = conn.execute(
            "SELECT active_execution_id, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert execution["status"] == "cancelled"
    assert tuple(step) == (None, 1)


def test_release_receipt_failure_rolls_back_every_transition(client, monkeypatch) -> None:
    from cairn.server.routers import steps

    project_id, step_id, claim = _seed_and_claim(client, key="release-rollback-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    original_record_receipt = steps.record_receipt

    def fail_receipt(*args, **kwargs):
        original_record_receipt(*args, **kwargs)
        raise RuntimeError("injected release receipt failure")

    monkeypatch.setattr(steps, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected release receipt failure"):
        client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            headers=_headers(claim, "release-rollback"),
            json={"worker": "executor"},
        )

    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, finished_at, revoked_at, reason FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        project = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        release_events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE type = 'execution.cancelled'"
        ).fetchone()[0]
        release_receipts = conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE path LIKE '%/release'"
        ).fetchone()[0]

    assert tuple(execution) == ("claimed", None, None, None)
    assert tuple(step) == (1, execution_id, "executor", 0)
    assert project["event_seq"] == 1
    assert release_events == 0
    assert release_receipts == 0
