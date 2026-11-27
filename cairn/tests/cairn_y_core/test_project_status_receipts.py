from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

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


def _project(client: TestClient, key: str = "status-project") -> tuple[str, dict]:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": key},
        json={"title": "status", "origin": "start", "goal": "finish"},
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"], response.json()


def _status(
    client: TestClient,
    project_id: str,
    status: str,
    key: str,
    epoch: int,
):
    return client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": key,
            "X-Rabbit-Expected-Project-Epoch": str(epoch),
        },
        json={"status": status},
    )


def _step(project_id: str) -> str:
    with db.get_conn() as conn:
        step_id = next_step_id(conn, project_id)
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at) "
            "VALUES (?, ?, 'inspect', 'decider', ?)",
            (step_id, project_id, utcnow()),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) "
            "VALUES (?, ?, 'origin')",
            (step_id, project_id),
        )
    return step_id


def _receipt_count(project_id: str) -> int:
    with db.get_conn() as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE scope_key = ?",
            (f"project:{project_id}",),
        ).fetchone()[0]


def test_status_openapi_requires_bounded_headers_and_validation_does_not_mutate(
    client: TestClient,
) -> None:
    operation = app.openapi()["paths"]["/projects/{project_id}/status"]["put"]
    parameters = {item["name"]: item for item in operation["parameters"]}
    key = parameters["Idempotency-Key"]
    epoch = parameters["X-Rabbit-Expected-Project-Epoch"]
    assert key["required"] is True
    assert key["schema"]["minLength"] == 1
    assert key["schema"]["maxLength"] == 128
    assert epoch["required"] is True
    assert epoch["schema"]["minimum"] == 0

    project_id, _ = _project(client)
    responses = [
        client.put(f"/projects/{project_id}/status", json={"status": "stopped"}),
        client.put(
            f"/projects/{project_id}/status",
            headers={"Idempotency-Key": "missing-epoch"},
            json={"status": "stopped"},
        ),
        client.put(
            f"/projects/{project_id}/status",
            headers={
                "Idempotency-Key": "",
                "X-Rabbit-Expected-Project-Epoch": "0",
            },
            json={"status": "stopped"},
        ),
        client.put(
            f"/projects/{project_id}/status",
            headers={
                "Idempotency-Key": "negative-epoch",
                "X-Rabbit-Expected-Project-Epoch": "-1",
            },
            json={"status": "stopped"},
        ),
    ]
    assert [response.status_code for response in responses] == [422, 422, 422, 422]
    detail = client.get(f"/projects/{project_id}").json()["project"]
    assert (detail["status"], detail["project_epoch"]) == ("active", 0)
    assert _receipt_count(project_id) == 0


def test_status_requires_actor_even_when_open_mode_allows_the_request(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "open.db")
    monkeypatch.delenv("CAIRN_INTERNAL_TOKEN", raising=False)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, status, created_at, protocol_mode) "
            "VALUES ('proj_open', 'open', 'active', ?, 'strict_v1')",
            (utcnow(),),
        )
    with TestClient(app) as open_client:
        response = _status(open_client, "proj_open", "stopped", "anonymous-stop", 0)
    assert response.status_code == 401
    assert _receipt_count("proj_open") == 0


def test_create_list_detail_and_status_expose_project_epoch(client: TestClient) -> None:
    project_id, created = _project(client)
    assert created["project"]["project_epoch"] == 0
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["project_epoch"] == 0
    assert client.get(f"/projects/{project_id}").json()["project"]["project_epoch"] == 0

    stopped = _status(client, project_id, "stopped", "expose-stop", 0)
    assert stopped.status_code == 200
    assert stopped.json()["project_epoch"] == 1
    assert stopped.headers["X-Rabbit-Project-Epoch"] == "1"


def test_exact_noop_records_replayable_receipt_without_event_or_epoch(client: TestClient) -> None:
    project_id, _ = _project(client)
    first = _status(client, project_id, "active", "active-noop", 0)
    replay = _status(client, project_id, "active", "active-noop", 0)

    assert first.status_code == replay.status_code == 200
    assert first.json()["project_epoch"] == 0
    assert first.headers["X-Rabbit-Event-Seq"] == "0"
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0]
    assert tuple(project) == ("active", 0, 0)
    assert event_count == 0
    assert _receipt_count(project_id) == 1


def test_stale_epoch_is_rejected_even_for_same_status_without_receipt(client: TestClient) -> None:
    project_id, _ = _project(client)
    assert _status(client, project_id, "stopped", "initial-stop", 0).status_code == 200
    stale = _status(client, project_id, "stopped", "stale-noop", 0)

    assert stale.status_code == 409
    assert stale.json()["detail"] == {
        "code": "PROJECT_EPOCH_CONFLICT",
        "message": "Project status changed; refresh and retry",
    }
    assert _receipt_count(project_id) == 1


def test_stop_fences_execution_and_commits_events_receipt_and_headers(client: TestClient) -> None:
    project_id, _ = _project(client)
    step_id = _step(project_id)
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "status-stop-claim"},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200, claim.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    stopped = _status(client, project_id, "stopped", "status-stop", 0)
    assert stopped.status_code == 200, stopped.text
    assert stopped.json()["project_epoch"] == 1
    assert {
        name: stopped.headers[name]
        for name in (
            "X-Rabbit-Project-Epoch",
            "X-Rabbit-Knowledge-Revision",
            "X-Rabbit-Planning-Revision",
            "X-Rabbit-Event-Seq",
            "X-Rabbit-Receipt-Replayed",
        )
    } == {
        "X-Rabbit-Project-Epoch": "1",
        "X-Rabbit-Knowledge-Revision": "0",
        "X-Rabbit-Planning-Revision": "0",
        "X-Rabbit-Event-Seq": "3",
        "X-Rabbit-Receipt-Replayed": "false",
    }
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, reconciliation_required "
            "FROM steps WHERE id = ? AND project_id = ?",
            (step_id, project_id),
        ).fetchone()
        events = conn.execute(
            "SELECT type FROM events WHERE project_id = ? ORDER BY event_seq", (project_id,)
        ).fetchall()
    assert tuple(project) == ("stopped", 1, 3)
    assert tuple(execution) == ("cancelled", "project_stopped")
    assert tuple(step) == (2, None, None, 1)
    assert [event["type"] for event in events] == [
        "execution.claimed",
        "execution.cancelled",
        "project.stopped",
    ]
    assert _receipt_count(project_id) == 2  # claim and status share the project scope


def test_clean_resume_and_historical_stop_replay_do_not_mutate_current_state(client: TestClient) -> None:
    project_id, _ = _project(client)
    stopped = _status(client, project_id, "stopped", "history-stop", 0)
    resumed = _status(client, project_id, "active", "history-resume", 1)
    assert stopped.status_code == resumed.status_code == 200
    assert resumed.json()["project_epoch"] == 2

    replay = _status(client, project_id, "stopped", "history-stop", 0)
    assert replay.status_code == 200
    assert replay.json() == stopped.json()
    for name in (
        "X-Rabbit-Project-Epoch",
        "X-Rabbit-Knowledge-Revision",
        "X-Rabbit-Planning-Revision",
        "X-Rabbit-Event-Seq",
    ):
        assert replay.headers[name] == stopped.headers[name]
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    current = client.get(f"/projects/{project_id}").json()["project"]
    assert (current["status"], current["project_epoch"]) == ("active", 2)
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0] == 2


def test_same_key_changed_target_or_epoch_conflicts_before_state_cas(client: TestClient) -> None:
    project_id, _ = _project(client)
    assert _status(client, project_id, "active", "conflict-key", 0).status_code == 200

    target = _status(client, project_id, "stopped", "conflict-key", 0)
    epoch = _status(client, project_id, "active", "conflict-key", 1)
    for response in (target, epoch):
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
    assert client.get(f"/projects/{project_id}").json()["project"]["status"] == "active"
    assert _receipt_count(project_id) == 1


def test_different_key_stale_epoch_has_no_receipt(client: TestClient) -> None:
    project_id, _ = _project(client)
    assert _status(client, project_id, "stopped", "different-stop", 0).status_code == 200
    assert _status(client, project_id, "active", "different-stale", 0).status_code == 409
    assert _receipt_count(project_id) == 1


def test_concurrent_same_key_performs_one_transition(client: TestClient) -> None:
    project_id, _ = _project(client)

    def submit():
        return _status(client, project_id, "stopped", "concurrent-stop", 0)

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = [future.result(timeout=10) for future in (pool.submit(submit), pool.submit(submit))]

    assert [response.status_code for response in responses] == [200, 200]
    assert {response.headers["X-Rabbit-Receipt-Replayed"] for response in responses} == {
        "false",
        "true",
    }
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        assert tuple(project) == ("stopped", 1, 1)
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE project_id = ? AND scope_key = ?",
            (project_id, f"project:{project_id}"),
        ).fetchone()[0] == 1


def test_receipt_failure_rolls_back_stop_and_resume(client: TestClient, monkeypatch) -> None:
    from cairn.server.routers import projects

    project_id, _ = _project(client)

    original_record_receipt = projects.record_receipt

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("injected status receipt failure")

    monkeypatch.setattr(projects, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected status receipt failure"):
        _status(client, project_id, "stopped", "rollback-stop", 0)
    current = client.get(f"/projects/{project_id}").json()["project"]
    assert (current["status"], current["project_epoch"]) == ("active", 0)
    assert _receipt_count(project_id) == 0

    monkeypatch.setattr(projects, "record_receipt", original_record_receipt)
    assert _status(client, project_id, "stopped", "prepare-resume", 0).status_code == 200
    monkeypatch.setattr(projects, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected status receipt failure"):
        _status(client, project_id, "active", "rollback-resume", 1)
    current = client.get(f"/projects/{project_id}").json()["project"]
    assert (current["status"], current["project_epoch"]) == ("stopped", 1)
    with db.get_conn() as conn:
        assert [
            row["type"]
            for row in conn.execute(
                "SELECT type FROM events WHERE project_id = ? ORDER BY event_seq", (project_id,)
            ).fetchall()
        ] == ["project.stopped"]


def test_legacy_noop_and_completed_commands_are_blocked_without_receipts(client: TestClient) -> None:
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO projects (id, title, status, created_at, protocol_mode) "
            "VALUES (?, 'blocked', ?, ?, ?)",
            [
                ("proj_legacy_status", "stopped", utcnow(), "legacy"),
                ("proj_completed_status", "completed", utcnow(), "strict_v1"),
            ],
        )

    legacy = _status(client, "proj_legacy_status", "stopped", "legacy-noop", 0)
    completed = _status(client, "proj_completed_status", "active", "completed-active", 0)
    assert legacy.status_code == completed.status_code == 409
    assert "explicit strict_v1 upgrade" in legacy.json()["detail"]
    assert "Completed projects" in completed.json()["detail"]
    assert _receipt_count("proj_legacy_status") == 0
    assert _receipt_count("proj_completed_status") == 0


def test_completion_and_reopen_increment_epoch_and_close_status_aba(client: TestClient) -> None:
    project_id, detail = _project(client)
    goal_id = detail["goals"][0]["id"]
    completed = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "done", "worker": "decider"},
    )
    assert completed.status_code == 200, completed.text
    assert client.get(f"/projects/{project_id}").json()["project"]["project_epoch"] == 1

    reopened = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "more work", "creator": "human"},
    )
    assert reopened.status_code == 200, reopened.text
    assert reopened.json()["project"]["project_epoch"] == 2

    stale = _status(client, project_id, "stopped", "pre-completion-stop", 0)
    assert stale.status_code == 409
    assert stale.json()["detail"]["code"] == "PROJECT_EPOCH_CONFLICT"
    assert _receipt_count(project_id) == 0
