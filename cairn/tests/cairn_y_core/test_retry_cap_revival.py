"""A step stopped at the retry cap must stay open and be revivable by the operator."""
from conftest import configure_authenticated_test_client
from fastapi.testclient import TestClient
from cairn.server import db
from cairn.server.app import app


def _step(client):
    pid = client.post("/projects", json={"title": "p", "origin": "o", "goal": "g"}).json()["project"]["id"]
    sid = client.post(f"/projects/{pid}/steps", json={
        "from": ["origin"], "description": "w", "creator": "planner"}).json()["id"]
    return pid, sid


def _fail_once(client, pid, sid, worker, reason="invalid_output"):
    claim = client.post(f"/projects/{pid}/steps/{sid}/claim", json={"worker": worker})
    assert claim.status_code == 200, claim.text
    released = client.post(
        f"/projects/{pid}/steps/{sid}/release",
        json={"worker": worker, "failure_reason": reason},
        headers={
            "X-Rabbit-Execution-Id": claim.headers["x-rabbit-execution-id"],
            "X-Rabbit-Project-Epoch": "0",
            "X-Rabbit-Generation": claim.headers["x-rabbit-generation"],
            "Idempotency-Key": f"k-{worker}",
        },
    )
    assert released.status_code == 200, released.text
    return released.json()


def test_capped_step_stays_open_and_is_not_abandoned(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cap.db")
    with TestClient(app, headers=configure_authenticated_test_client(monkeypatch)) as client:
        pid, sid = _step(client)
        last = None
        for index in range(3):
            last = _fail_once(client, pid, sid, f"W{index}")
        assert last["failure_count"] == 3
        assert last["abandoned"] is False
        assert last["concluded_at"] is None


def test_operator_reset_revives_automatic_retry(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "revive.db")
    with TestClient(app, headers=configure_authenticated_test_client(monkeypatch)) as client:
        pid, sid = _step(client)
        for index in range(3):
            _fail_once(client, pid, sid, f"W{index}")

        reset = client.patch(f"/projects/{pid}/steps/{sid}", json={"failure_count": 0})
        assert reset.status_code == 200
        assert reset.json()["failure_count"] == 0
        # the stale reason must not survive the reset
        assert reset.json()["failure_reason"] is None
        # and the step is claimable again
        claim = client.post(f"/projects/{pid}/steps/{sid}/claim", json={"worker": "REVIVED"})
        assert claim.status_code == 200
