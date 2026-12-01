from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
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


def _status_with_policy(
    client: TestClient,
    project_id: str,
    status: str,
    key: str,
    epoch: int,
    policy: str,
):
    return client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": key,
            "X-Rabbit-Expected-Project-Epoch": str(epoch),
        },
        json={"status": status, "interruption_policy": policy},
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


def test_stop_policy_is_explicit_in_event_while_omission_stays_compatible(
    client: TestClient,
) -> None:
    manual_project, _ = _project(client, "manual-policy-project")
    opted_project, _ = _project(client, "opted-policy-project")

    manual = _status(client, manual_project, "stopped", "manual-stop", 0)
    opted = _status_with_policy(
        client,
        opted_project,
        "stopped",
        "policy-stop",
        0,
        "operator_retry_on_resume",
    )
    assert manual.status_code == opted.status_code == 200
    with db.get_conn() as conn:
        manual_payload = json.loads(conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND type = 'project.stopped'",
            (manual_project,),
        ).fetchone()[0])
        opted_payload = json.loads(conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND type = 'project.stopped'",
            (opted_project,),
        ).fetchone()[0])
    assert manual_payload == {"previous_status": "active"}
    assert opted_payload["previous_status"] == "active"
    assert opted_payload["interruption_policy"] == "operator_retry_on_resume"
    assert opted_payload["stopped_epoch"] == 1
    assert len(opted_payload["status_request_hash"]) == 64

    active_policy = _status_with_policy(
        client, "missing", "active", "active-policy", 0, "operator_retry_on_resume",
    )
    unknown_policy = _status_with_policy(
        client, "missing", "stopped", "unknown-policy", 0, "unknown",
    )
    assert active_policy.status_code == unknown_policy.status_code == 422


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


def test_receipt_failure_rolls_back_claimed_step_stop(client: TestClient, monkeypatch) -> None:
    from cairn.server.routers import projects

    project_id, _ = _project(client)
    step_id = _step(project_id)
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "rollback-stop-claim"},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200, claim.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    def snapshot():
        with db.get_conn() as conn:
            return {
                "project": tuple(conn.execute(
                    "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                    (project_id,),
                ).fetchone()),
                "execution": tuple(conn.execute(
                    "SELECT status, finished_at, revoked_at, reason FROM executions "
                    "WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()),
                "step": tuple(conn.execute(
                    "SELECT generation, active_execution_id, worker, reconciliation_required "
                    "FROM steps WHERE id = ? AND project_id = ?",
                    (step_id, project_id),
                ).fetchone()),
                "event_count": conn.execute(
                    "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
                ).fetchone()[0],
            }

    before = snapshot()
    assert before == {
        "project": ("active", 0, 1),
        "execution": ("claimed", None, None, None),
        "step": (1, execution_id, "executor", 0),
        "event_count": 1,
    }

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("injected status receipt failure")

    monkeypatch.setattr(projects, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected status receipt failure"):
        _status(client, project_id, "stopped", "rollback-stop", 0)

    assert snapshot() == before
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE scope_key = ? AND submission_key = ?",
            (f"project:{project_id}", "rollback-stop"),
        ).fetchone()[0] == 0


def test_receipt_failure_rolls_back_clean_resume(client: TestClient, monkeypatch) -> None:
    from cairn.server.routers import projects

    project_id, _ = _project(client)
    assert _status(client, project_id, "stopped", "prepare-resume", 0).status_code == 200

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("injected status receipt failure")

    monkeypatch.setattr(projects, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected status receipt failure"):
        _status(client, project_id, "active", "rollback-resume", 1)

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        events = conn.execute(
            "SELECT type FROM events WHERE project_id = ? ORDER BY event_seq", (project_id,)
        ).fetchall()
        resume_receipts = conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE scope_key = ? AND submission_key = ?",
            (f"project:{project_id}", "rollback-resume"),
        ).fetchone()[0]
    assert tuple(project) == ("stopped", 1, 1)
    assert [row["type"] for row in events] == ["project.stopped"]
    assert resume_receipts == 0


def test_status_route_scopes_same_textual_key_by_actor_project_and_command(
    client: TestClient,
) -> None:
    from cairn.server.routers import hints, projects

    first_project, _ = _project(client, "scope-first-project")
    second_project, _ = _project(client, "scope-second-project")

    def actor_client(actor_id: str) -> TestClient:
        def set_actor(request: Request) -> None:
            request.state.actor_id = actor_id
            request.state.auth_kind = "session"

        actor_app = FastAPI()
        dependency = [Depends(set_actor)]
        actor_app.include_router(projects.router, dependencies=dependency)
        actor_app.include_router(hints.router, dependencies=dependency)
        return TestClient(actor_app)

    with actor_client("user:scope-a") as actor_a, actor_client("user:scope-b") as actor_b:
        actor_a_first = _status(actor_a, first_project, "active", "same-text-key", 0)
        actor_b_first = _status(actor_b, first_project, "active", "same-text-key", 0)
        actor_a_second = _status(actor_a, second_project, "active", "same-text-key", 0)
        assert [response.status_code for response in (
            actor_a_first, actor_b_first, actor_a_second
        )] == [200, 200, 200]
        assert [response.headers["X-Rabbit-Receipt-Replayed"] for response in (
            actor_a_first, actor_b_first, actor_a_second
        )] == ["false", "false", "false"]
        assert _status(
            actor_a, first_project, "active", "same-text-key", 0
        ).headers["X-Rabbit-Receipt-Replayed"] == "true"

        hint = actor_a.post(
            f"/projects/{first_project}/hints",
            headers={"Idempotency-Key": "cross-route-key"},
            json={"content": "private hint body", "creator": "human"},
        )
        assert hint.status_code == 201, hint.text
        collision = _status(actor_a, first_project, "active", "cross-route-key", 0)
        assert collision.status_code == 409
        assert collision.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
        assert hint.json()["id"] not in collision.text
        assert "private hint body" not in collision.text

    with db.get_conn() as conn:
        scoped = conn.execute(
            "SELECT actor_id, project_id, submission_key FROM receipts "
            "WHERE submission_key = 'same-text-key' ORDER BY actor_id, project_id"
        ).fetchall()
        collision_receipt = conn.execute(
            "SELECT method, path, response_body_json FROM receipts "
            "WHERE scope_key = ? AND actor_id = 'user:scope-a' "
            "AND submission_key = 'cross-route-key'",
            (f"project:{first_project}",),
        ).fetchone()
    assert [tuple(row) for row in scoped] == [
        ("user:scope-a", first_project, "same-text-key"),
        ("user:scope-a", second_project, "same-text-key"),
        ("user:scope-b", first_project, "same-text-key"),
    ]
    assert (collision_receipt["method"], collision_receipt["path"]) == (
        "POST", f"/projects/{first_project}/hints"
    )
    assert "private hint body" in collision_receipt["response_body_json"]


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
