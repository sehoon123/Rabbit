from __future__ import annotations

from fastapi.testclient import TestClient
import pytest

from cairn.server.app import app
from cairn.server.routers import web_api
from conftest import configure_authenticated_test_client


@pytest.fixture(autouse=True)
def clear_scheduler_state():
    web_api._scheduler_state.clear()
    yield
    web_api._scheduler_state.clear()


def test_scheduler_state_post_is_exposed_to_web_client(monkeypatch) -> None:
    now = [1000.0]
    monkeypatch.setattr(web_api.time, "time", lambda: now[0])
    headers = configure_authenticated_test_client(monkeypatch)
    state = {
        "reported_at": "2026-01-01T00:00:00Z",
        "decide_queue": [
            {"project_id": "project-1", "reason": "no_worker", "wait_seconds": 12.5},
        ],
        "decide_running": [
            {"project_id": "project-2", "worker": "decide-worker"},
        ],
        "worker_capacity": {"total": 4, "busy": 2},
    }

    with TestClient(app, headers=headers) as client:
        posted = client.post("/scheduler/state", json=state)
        current = client.get("/api/scheduler/state")

    assert posted.status_code == 200
    assert posted.json() == {"ok": True}
    assert current.status_code == 200
    assert current.json() == {**state, "stale": False, "age_seconds": 0.0}


def test_scheduler_state_becomes_stale_after_thirty_seconds(monkeypatch) -> None:
    now = [2000.0]
    monkeypatch.setattr(web_api.time, "time", lambda: now[0])
    web_api.post_scheduler_state({
        "reported_at": "2026-01-01T00:00:00Z",
        "decide_queue": [],
        "decide_running": [],
    })

    now[0] += 30.1
    state = web_api.get_scheduler_state()

    assert state["stale"] is True
    assert state["age_seconds"] == 30.1
    assert "_received_at" not in state


def test_scheduler_state_defaults_to_stale_empty_queue() -> None:
    assert web_api.get_scheduler_state() == {
        "reported_at": None,
        "stale": True,
        "decide_queue": [],
        "decide_running": [],
    }
