from __future__ import annotations

import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from cairn.server import db
from cairn.server.app import app
from cairn.server.routers import auth


@pytest.fixture
def authenticated_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "auth-password.db")
    auth._SESSIONS.clear()
    auth._ensure_users_table()
    salt = "current-salt"
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO web_users(id,username,password_hash,password_salt,created_at) "
            "VALUES(?,?,?,?,?)",
            (
                "user-1",
                "operator",
                auth._hash_password("current-password", salt),
                salt,
                auth._utcnow(),
            ),
        )
    token = "session-token"
    auth._SESSIONS[token] = {
        "user": {"id": "user-1", "username": "operator"},
        "at": time.time(),
    }
    with TestClient(app) as client:
        client.cookies.set("rabbit_session", token)
        yield client
    auth._SESSIONS.clear()


def test_change_password_verifies_current_password(authenticated_client: TestClient):
    rejected = authenticated_client.post(
        "/api/auth/password",
        json={"current_password": "wrong-password", "new_password": "new-password"},
    )

    assert rejected.status_code == 400
    with db.get_conn() as conn:
        unchanged = conn.execute(
            "SELECT password_hash,password_salt FROM web_users WHERE id='user-1'"
        ).fetchone()
    assert auth._hash_password("current-password", unchanged["password_salt"]) == unchanged["password_hash"]

    accepted = authenticated_client.post(
        "/api/auth/password",
        json={"current_password": "current-password", "new_password": "new-password"},
    )

    assert accepted.status_code == 200
    with db.get_conn() as conn:
        changed = conn.execute(
            "SELECT password_hash,password_salt FROM web_users WHERE id='user-1'"
        ).fetchone()
    assert auth._hash_password("new-password", changed["password_salt"]) == changed["password_hash"]


def test_current_user_response_matches_frontend_identity_shape(authenticated_client: TestClient):
    response = authenticated_client.get("/api/auth/me")

    assert response.status_code == 200
    assert response.json() == {"id": "user-1", "username": "operator"}


def test_web_api_requires_auth_when_internal_token_is_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "auth-web-api.db")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "secret-internal-token")
    auth._SESSIONS.clear()

    with TestClient(app) as client:
        assert client.get("/api/workers/config").status_code == 401
        assert client.put("/api/workers/config", json={"workers": []}).status_code == 401
        assert client.get("/api/vulnerabilities").status_code == 401
        assert client.get("/api/scheduler/state").status_code == 401

        authed = client.get(
            "/api/workers/config",
            headers={"X-Cairn-Internal-Token": "secret-internal-token"},
        )
        assert authed.status_code == 200


def test_pi_driver_container_mode_stages_models_json_without_argv_secret():
    import json
    from cairn.dispatcher.config import WorkerConfig
    from cairn.dispatcher.workers.adapters.pi import PiDriver

    worker = WorkerConfig.model_validate({
        "name": "worker-1",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_MODEL": "deepseek-flash",
            "PI_BASE_URL": "https://api.example.invalid/v1",
            "PI_PROVIDER_API": "openai-completions",
            "PI_API_KEY": "sk-super-secret-do-not-expose",
        },
    })
    invocation = PiDriver(local=False).build_execute(worker, "run step", None, project_id="proj_test", execution_id="exec_test")

    assert all("sk-super-secret-do-not-expose" not in arg for arg in invocation.argv)
    assert invocation.files is not None
    assert "/tmp/rabbit-pi/worker-1/models.json" in invocation.files
    parsed = json.loads(invocation.files["/tmp/rabbit-pi/worker-1/models.json"])
    assert parsed["providers"]["cairn"]["apiKey"] == "sk-super-secret-do-not-expose"
