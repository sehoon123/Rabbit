from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import threading

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from cairn.server import db
from cairn.server.app import app
from cairn.server.commands import AUTHORITY_RECEIPT_JSON_CODEC
from cairn.server.services import next_step_id, utcnow
from conftest import TEST_INTERNAL_TOKEN, configure_authenticated_test_client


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


def _seed_step(client: TestClient) -> tuple[str, str]:
    project = client.post(
        "/projects",
        headers={"Idempotency-Key": "execution-fixture-project"},
        json={"title": "execution", "origin": "start", "goal": "finish"},
    )
    assert project.status_code == 201, project.text
    project_id = project.json()["project"]["id"]
    with db.get_conn() as conn:
        step_id = next_step_id(conn, project_id)
        conn.execute(
            "INSERT INTO steps "
            "(id, project_id, description, creator, created_at) VALUES (?, ?, ?, ?, ?)",
            (step_id, project_id, "inspect", "decider", utcnow()),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, 'origin')",
            (step_id, project_id),
        )
    return project_id, step_id


def _claim(
    client: TestClient, project_id: str, step_id: str, key: str, worker: str = "executor", *,
    expected_project_epoch: int | None = None,
):
    headers = {"Idempotency-Key": key}
    if expected_project_epoch is not None:
        headers["X-Rabbit-Expected-Project-Epoch"] = str(expected_project_epoch)
    return client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers=headers,
        json={"worker": worker},
    )


def _heartbeat_headers(claim, key: str) -> dict[str, str]:
    return {
        "Idempotency-Key": key,
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }


def test_execute_claim_openapi_declares_required_idempotency_header() -> None:
    operation = app.openapi()["paths"]["/projects/{project_id}/steps/{step_id}/claim"]["post"]
    header = next(
        item for item in operation["parameters"] if item["name"] == "Idempotency-Key"
    )

    assert header["in"] == "header"
    assert header["required"] is True
    assert header["schema"]["minLength"] == 1
    assert header["schema"]["maxLength"] == 128
    epoch = next(
        item for item in operation["parameters"] if item["name"] == "X-Rabbit-Expected-Project-Epoch"
    )
    assert epoch["in"] == "header" and epoch["required"] is False
    assert all(
        parameter["name"] != "X-Rabbit-Receipt-Only"
        for parameter in operation["parameters"]
    )
    assert (
        "/projects/{project_id}/steps/{step_id}/claim/receipt"
        not in app.openapi()["paths"]
    )


def test_execute_claim_rejects_non_host_actor(client: TestClient) -> None:
    project_id, step_id = _seed_step(client)

    def session_actor(request: Request) -> None:
        request.state.actor_id = "user:test"
        request.state.auth_kind = "session"

    test_app = FastAPI()
    from cairn.server.routers import steps
    test_app.include_router(steps.router, dependencies=[Depends(session_actor)])

    response = TestClient(test_app).post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "session-claim"},
        json={"worker": "executor"},
    )

    assert response.status_code == 403
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM executions").fetchone()[0] == 0


def test_execute_claim_rejects_unknown_identity_fields(client: TestClient) -> None:
    project_id, step_id = _seed_step(client)

    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "claim-unknown-fields"},
        json={"worker": "executor", "execution_id": "caller-value", "generation": 99},
    )

    assert response.status_code == 422
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, active_execution_id, worker FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        assert conn.execute("SELECT COUNT(*) FROM executions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE scope_key = ?", (f"project:{project_id}",)
        ).fetchone()[0] == 0
    assert tuple(step) == (0, None, None)


@pytest.mark.parametrize("expected_epoch", [None, 0], ids=["legacy-unfenced", "fenced"])
def test_execute_claim_issues_identity_and_replays_original_claim(
    client: TestClient, expected_epoch: int | None,
) -> None:
    project_id, step_id = _seed_step(client)

    assert client.post(
        f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "executor"}
    ).status_code == 422
    first = _claim(client, project_id, step_id, "claim-replay", expected_project_epoch=expected_epoch)
    original_body = first.json()
    original_headers = {
        name: first.headers[name]
        for name in (
            "X-Rabbit-Execution-Id",
            "X-Rabbit-Project-Epoch",
            "X-Rabbit-Generation",
            "X-Rabbit-Lease-Expires-At",
            "X-Rabbit-Knowledge-Revision",
            "X-Rabbit-Planning-Revision",
            "X-Rabbit-Event-Seq",
        )
    }
    heartbeat = client.post(
        f"/projects/{project_id}/steps/{step_id}/heartbeat",
        headers=_heartbeat_headers(first, "heartbeat-after-claim"),
        json={"worker": "executor"},
    )
    replay = _claim(client, project_id, step_id, "claim-replay", expected_project_epoch=expected_epoch)
    conflict = _claim(
        client, project_id, step_id, "claim-replay", worker="other",
        expected_project_epoch=expected_epoch,
    )
    if expected_epoch is not None:
        for different_epoch in (None, expected_epoch + 1):
            epoch_conflict = _claim(
                client, project_id, step_id, "claim-replay", expected_project_epoch=different_epoch,
            )
            assert epoch_conflict.status_code == 409
            assert epoch_conflict.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"

    assert heartbeat.status_code == 200
    assert first.status_code == replay.status_code == 200
    assert replay.json() == original_body
    assert {name: replay.headers[name] for name in original_headers} == original_headers
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert first.headers["X-Rabbit-Execution-Id"] == replay.headers["X-Rabbit-Execution-Id"]
    assert first.headers["X-Rabbit-Project-Epoch"] == "0"
    assert first.headers["X-Rabbit-Generation"] == "1"
    assert first.headers["X-Rabbit-Event-Seq"] == "1"
    assert conflict.status_code == 409

    execution_id = first.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, active_execution_id, worker FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        execution = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        event = conn.execute(
            "SELECT * FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()
        receipt = conn.execute(
            "SELECT * FROM receipts WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    assert tuple(step) == (1, execution_id, "executor")
    assert (execution["status"], execution["owner_actor"], execution["generation"]) == (
        "running", "service:dispatcher", 1
    )
    assert execution["started_at"] is not None
    assert event["type"] == "execution.claimed"
    claim_payload = json.loads(event["payload_json"])
    assert claim_payload["step_id"] == step_id
    assert claim_payload["worker"] == "executor"
    assert len(claim_payload["authority_sha256"]) == 64
    assert receipt["request_hash"] and receipt["execution_id"] == execution_id


def test_execute_claim_receipt_only_never_creates_on_a_miss(
    client: TestClient,
) -> None:
    project_id, step_id = _seed_step(client)
    path = f"/projects/{project_id}/steps/{step_id}/claim"
    receipt_path = f"{path}/receipt"
    key = "claim-receipt-only"

    with db.get_conn() as conn:
        before = (
            tuple(conn.execute(
                "SELECT generation, active_execution_id, worker FROM steps "
                "WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            ).fetchone()),
            conn.execute("SELECT COUNT(*) FROM executions").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM events").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0],
        )

    missing = client.post(
        receipt_path,
        headers={"Idempotency-Key": key},
        json={"worker": "executor"},
    )
    assert missing.status_code == 409
    assert missing.json()["detail"]["code"] == "CLAIM_RECEIPT_NOT_FOUND"

    with db.get_conn() as conn:
        after = (
            tuple(conn.execute(
                "SELECT generation, active_execution_id, worker FROM steps "
                "WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            ).fetchone()),
            conn.execute("SELECT COUNT(*) FROM executions").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM events").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0],
        )
    assert after == before

    claimed = _claim(client, project_id, step_id, key)
    replay = client.post(
        receipt_path,
        headers={"Idempotency-Key": key},
        json={"worker": "executor"},
    )
    assert claimed.status_code == replay.status_code == 200
    assert replay.json() == claimed.json()
    assert replay.headers["X-Rabbit-Execution-Id"] == claimed.headers[
        "X-Rabbit-Execution-Id"
    ]
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


@pytest.mark.parametrize("damage", ["metadata", "invalid_storage"])
def test_execute_claim_receipt_replay_rejects_damaged_committed_authority(
    client: TestClient,
    damage: str,
) -> None:
    project_id, step_id = _seed_step(client)
    key = f"claim-receipt-damaged-{damage}"
    claimed = _claim(client, project_id, step_id, key)
    assert claimed.status_code == 200
    execution_id = claimed.headers["X-Rabbit-Execution-Id"]

    with db.get_conn() as conn:
        if damage == "metadata":
            row = conn.execute(
                "SELECT response_meta_json FROM receipts WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            metadata = json.loads(row["response_meta_json"])
            metadata["lease_expires_at"] = "2099-01-01T00:00:00Z"
            conn.execute(
                "UPDATE receipts SET response_meta_json = ? WHERE execution_id = ?",
                (json.dumps(metadata, separators=(",", ":")), execution_id),
            )
        else:
            conn.execute(
                "UPDATE receipts SET response_meta_json = CAST(x'80' AS TEXT) "
                "WHERE execution_id = ?",
                (execution_id,),
            )

    replay = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim/receipt",
        headers={"Idempotency-Key": key},
        json={"worker": "executor"},
    )
    assert replay.status_code == 409


@pytest.mark.parametrize("receipt_only", [False, True])
def test_execute_claim_replay_binds_the_loaded_receipt_to_claim_authority(
    client: TestClient,
    receipt_only: bool,
) -> None:
    project_id, step_id = _seed_step(client)
    original_key = f"claim-original-{receipt_only}"
    copied_key = f"claim-copy-{receipt_only}"
    claimed = _claim(client, project_id, step_id, original_key)
    execution_id = claimed.headers["X-Rabbit-Execution-Id"]

    with db.get_conn() as conn:
        original = conn.execute(
            "SELECT * FROM receipts WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        metadata = json.loads(original["response_meta_json"])
        metadata["lease_expires_at"] = "2099-01-01T00:00:00Z"
        conn.execute(
            "INSERT INTO receipts "
            "(scope_key, project_id, actor_id, submission_key, request_hash, method, "
            "path, execution_id, status_code, response_body_json, response_meta_json, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                original["scope_key"], original["project_id"], original["actor_id"],
                copied_key, original["request_hash"], original["method"],
                "/copied-non-claim-receipt", original["execution_id"],
                original["status_code"], original["response_body_json"],
                json.dumps(metadata, separators=(",", ":")), original["created_at"],
            ),
        )

    suffix = "/receipt" if receipt_only else ""
    replay = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim{suffix}",
        headers={"Idempotency-Key": copied_key},
        json={"worker": "executor"},
    )
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Execute authority chain is invalid"


def test_execute_claim_refuses_unreplayable_oversized_receipt_atomically(
    client: TestClient,
) -> None:
    project_id, step_id = _seed_step(client)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET description = ? WHERE project_id = ? AND id = ?",
            ("x" * AUTHORITY_RECEIPT_JSON_CODEC.maximum_bytes, project_id, step_id),
        )

    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "claim-oversized-receipt"},
        json={"worker": "executor"},
    )
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "CLAIM_RECEIPT_TOO_LARGE"

    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, active_execution_id, worker FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        project = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
        counts = tuple(
            conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("executions", "events", "receipts")
        )
    assert tuple(step) == (0, None, None)
    assert project["event_seq"] == 0
    assert counts == (0, 0, 1)


def test_execute_claim_replay_refuses_terminal_execution(client: TestClient) -> None:
    project_id, step_id = _seed_step(client)
    first = _claim(client, project_id, step_id, "claim-terminal")
    execution_id = first.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'cancelled', revoked_at = ?, finished_at = ? "
            "WHERE execution_id = ?",
            (utcnow(), utcnow(), execution_id),
        )
        conn.execute(
            "UPDATE steps SET active_execution_id = NULL, worker = NULL WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        )

    replay = _claim(client, project_id, step_id, "claim-terminal")

    assert replay.status_code == 409
    assert "no longer active" in replay.json()["detail"]


def test_execute_claim_rolls_back_identity_event_and_generation_when_receipt_fails(
    client: TestClient, monkeypatch
) -> None:
    from cairn.server.routers import steps

    project_id, step_id = _seed_step(client)

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("injected claim receipt failure")

    monkeypatch.setattr(steps, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected claim receipt failure"):
        _claim(client, project_id, step_id, "claim-rollback")

    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, active_execution_id, worker FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        project = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        assert conn.execute("SELECT COUNT(*) FROM executions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE scope_key = ?", (f"project:{project_id}",)
        ).fetchone()[0] == 0
    assert tuple(step) == (0, None, None)
    assert project["event_seq"] == 0


def test_concurrent_execute_claims_create_one_execution(client: TestClient) -> None:
    project_id, step_id = _seed_step(client)
    barrier = threading.Barrier(2)

    def submit(key: str):
        contender = TestClient(
            client.app,
            headers={"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN},
        )
        try:
            barrier.wait(timeout=5)
            return _claim(contender, project_id, step_id, key)
        finally:
            contender.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = [
            future.result(timeout=10)
            for future in [pool.submit(submit, "claim-a"), pool.submit(submit, "claim-b")]
        ]

    assert sorted(response.status_code for response in responses) == [200, 409]
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM executions").fetchone()[0] == 1
        step = conn.execute(
            "SELECT generation, active_execution_id FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert step["generation"] == 1
    assert step["active_execution_id"] is not None
