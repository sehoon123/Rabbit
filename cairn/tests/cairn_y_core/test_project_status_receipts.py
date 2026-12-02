from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from cairn.server import db
from cairn.server.app import app
from cairn.server.commands import AUTHORITY_RECEIPT_JSON_CODEC
from cairn.server.routers import projects as projects_router
from cairn.server.services import next_step_id, project_meta_from_row, utcnow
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


def _set_title_for_status_receipt_size(project_id: str, target_bytes: int) -> None:
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
        body = project_meta_from_row(project).model_copy(update={
            "title": "",
            "status": "stopped",
            "project_epoch": project["project_epoch"] + 1,
        }).model_dump(mode="json")
        fixed_bytes = len(json.dumps(
            body,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8"))
        title_bytes = target_bytes - fixed_bytes
        assert title_bytes > 0
        title = "é" * (title_bytes // 2) + ("x" if title_bytes % 2 else "")
        assert len(title.encode("utf-8")) == title_bytes
        conn.execute(
            "UPDATE projects SET title = ? WHERE id = ?", (title, project_id),
        )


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


@pytest.mark.parametrize("extra_byte", [0, 1], ids=["at-limit", "over-limit"])
def test_status_transition_writer_matches_authority_receipt_byte_bound(
    client: TestClient,
    extra_byte: int,
) -> None:
    project_id, _ = _project(client, f"status-receipt-bound-{extra_byte}")
    target_bytes = AUTHORITY_RECEIPT_JSON_CODEC.maximum_bytes + extra_byte
    _set_title_for_status_receipt_size(project_id, target_bytes)

    with db.get_conn() as conn:
        before = tuple(conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    stop_key = f"status-receipt-bound-stop-{extra_byte}"
    stopped = _status(client, project_id, "stopped", stop_key, 0)

    if extra_byte == 0:
        assert stopped.status_code == 200, stopped.text
        with db.get_conn() as conn:
            stored_bytes = conn.execute(
                "SELECT length(CAST(response_body_json AS BLOB)) FROM receipts "
                "WHERE scope_key = ? AND submission_key = ?",
                (f"project:{project_id}", stop_key),
            ).fetchone()[0]
        assert stored_bytes == AUTHORITY_RECEIPT_JSON_CODEC.maximum_bytes
        lifecycle = client.get(f"/projects/{project_id}/lifecycle")
        assert lifecycle.status_code == 200, lifecycle.text
        assert lifecycle.json()["can_resume"] is True
        resumed = _status(
            client, project_id, "active", "status-receipt-bound-resume", 1,
        )
        assert resumed.status_code == 200, resumed.text
        return

    assert stopped.status_code == 409
    assert stopped.json()["detail"]["code"] == "STATUS_RECEIPT_TOO_LARGE"
    with db.get_conn() as conn:
        after = tuple(conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
        event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
        ).fetchone()[0]
    assert after == before == ("active", 0, 0)
    assert event_count == 0
    assert _receipt_count(project_id) == 0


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


def test_transition_receipt_cannot_be_downgraded_to_eventless_noop(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "transition-noop-downgrade")
    key = "transition-noop-downgrade-stop"
    stopped = _status_with_policy(
        client,
        project_id,
        "stopped",
        key,
        0,
        "operator_retry_on_resume",
    )
    assert stopped.status_code == 200, stopped.text

    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        response_body = json.loads(receipt["response_body_json"])
        response_meta = json.loads(receipt["response_meta_json"])
        response_body["project_epoch"] = 0
        response_meta["project_epoch"] = 0
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = ?",
            (
                json.dumps(response_body, separators=(",", ":"), sort_keys=True),
                json.dumps(response_meta, separators=(",", ":"), sort_keys=True),
                project_id,
                key,
            ),
        )
        before = tuple(conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())

    replay = _status_with_policy(
        client,
        project_id,
        "stopped",
        key,
        0,
        "operator_retry_on_resume",
    )
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"
    with db.get_conn() as conn:
        after = tuple(conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    assert after == before
    assert before[:2] == ("stopped", 1)


def test_copied_transition_receipt_cannot_replay_as_eventless_noop(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "copied-transition-noop")
    original_key = "copied-transition-original"
    copied_key = "copied-transition-replay"
    stopped = _status_with_policy(
        client,
        project_id,
        "stopped",
        original_key,
        0,
        "operator_retry_on_resume",
    )
    assert stopped.status_code == 200, stopped.text

    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT * FROM receipts WHERE project_id = ? AND submission_key = ?",
            (project_id, original_key),
        ).fetchone()
        response_body = json.loads(receipt["response_body_json"])
        response_meta = json.loads(receipt["response_meta_json"])
        response_body["project_epoch"] = 0
        response_meta["project_epoch"] = 0
        conn.execute(
            "INSERT INTO receipts "
            "(scope_key, project_id, actor_id, submission_key, request_hash, method, "
            "path, execution_id, status_code, response_body_json, response_meta_json, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                receipt["scope_key"], receipt["project_id"], receipt["actor_id"],
                copied_key, receipt["request_hash"], receipt["method"], receipt["path"],
                receipt["execution_id"], receipt["status_code"],
                json.dumps(response_body, separators=(",", ":"), sort_keys=True),
                json.dumps(response_meta, separators=(",", ":"), sort_keys=True),
                receipt["created_at"],
            ),
        )
        before = tuple(conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())

    replay = _status_with_policy(
        client,
        project_id,
        "stopped",
        copied_key,
        0,
        "operator_retry_on_resume",
    )
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"
    with db.get_conn() as conn:
        after = tuple(conn.execute(
            "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    assert after == before == ("stopped", 1, 1)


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
    assert manual_payload["previous_status"] == "active"
    assert manual_payload["transition_kind"] == "manual"
    assert manual_payload["stopped_epoch"] == 1
    assert len(manual_payload["status_request_hash"]) == 64
    assert len(manual_payload["status_submission_key_sha256"]) == 64
    assert len(manual_payload["status_receipt_sha256"]) == 64
    assert opted_payload["previous_status"] == "active"
    assert opted_payload["transition_kind"] == "operator_retry_on_resume"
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


def test_policy_stop_replay_rejects_manual_downgrade_and_event_damage(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "policy-stop-downgrade-project")
    first = _status_with_policy(
        client,
        project_id,
        "stopped",
        "policy-stop-downgrade",
        0,
        "operator_retry_on_resume",
    )
    assert first.status_code == 200, first.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? "
            "AND type = 'project.stopped'",
            (json.dumps({"previous_status": "active"}), project_id),
        )
    replay = _status_with_policy(
        client,
        project_id,
        "stopped",
        "policy-stop-downgrade",
        0,
        "operator_retry_on_resume",
    )
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"


@pytest.mark.parametrize("damage", ["stopped_epoch", "execution_id", "created_at"])
def test_manual_stop_replay_rejects_exact_event_damage(
    client: TestClient,
    damage: str,
) -> None:
    project_id, _ = _project(client, f"manual-stop-damage-{damage}")
    execution_id = None
    if damage == "execution_id":
        step_id = _step(project_id)
        claim = client.post(
            f"/projects/{project_id}/steps/{step_id}/claim",
            headers={"Idempotency-Key": "status-envelope-claim"},
            json={"worker": "executor"},
        )
        assert claim.status_code == 200, claim.text
        execution_id = claim.headers["X-Rabbit-Execution-Id"]
    first = _status(client, project_id, "stopped", f"manual-stop-{damage}", 0)
    assert first.status_code == 200, first.text
    with db.get_conn() as conn:
        if damage == "stopped_epoch":
            event = conn.execute(
                "SELECT payload_json FROM events WHERE project_id = ? "
                "AND type = 'project.stopped'",
                (project_id,),
            ).fetchone()
            payload = json.loads(event["payload_json"])
            payload["stopped_epoch"] = 0
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? "
                "AND type = 'project.stopped'",
                (json.dumps(payload, sort_keys=True), project_id),
            )
        elif damage == "execution_id":
            conn.execute(
                "UPDATE events SET execution_id = ? "
                "WHERE project_id = ? AND type = 'project.stopped'",
                (execution_id, project_id),
            )
        else:
            conn.execute(
                "UPDATE events SET created_at = '2000-01-01T00:00:00Z' "
                "WHERE project_id = ? AND type = 'project.stopped'",
                (project_id,),
            )
    replay = _status(
        client, project_id, "stopped", f"manual-stop-{damage}", 0,
    )
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"


def test_wrong_shaped_stop_transition_kind_is_bounded_invalid_history(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "wrong-shaped-stop-kind")
    key = "wrong-shaped-stop-kind"
    stopped = _status(client, project_id, "stopped", key, 0)
    assert stopped.status_code == 200, stopped.text
    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND type = 'project.stopped'",
            (project_id,),
        ).fetchone()
        payload = json.loads(event["payload_json"])
        payload["transition_kind"] = []
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(payload, separators=(",", ":"), sort_keys=True),
                project_id,
                event["event_seq"],
            ),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is False
    assert "legacy_protocol" in lifecycle.json()["resume_blockers"]
    replay = _status(client, project_id, "stopped", key, 0)
    resume = _status(client, project_id, "active", "wrong-shaped-resume", 1)
    assert replay.status_code == resume.status_code == 409


@pytest.mark.parametrize(
    "damage",
    ["event", "event_invalid_utf8", "event_oversized", "event_non_text", "receipt"],
)
def test_malformed_stop_timestamp_is_fail_closed_without_breaking_lifecycle(
    client: TestClient,
    damage: str,
) -> None:
    project_id, _ = _project(client, f"malformed-stop-time-{damage}")
    key = f"malformed-stop-time-{damage}"
    stopped = _status(client, project_id, "stopped", key, 0)
    assert stopped.status_code == 200, stopped.text
    with db.get_conn() as conn:
        if damage == "event":
            conn.execute(
                "UPDATE events SET created_at = 'not-a-timestamp' "
                "WHERE project_id = ? AND type = 'project.stopped'",
                (project_id,),
            )
        elif damage == "event_invalid_utf8":
            conn.execute(
                "UPDATE events SET created_at = CAST(x'80' AS TEXT) "
                "WHERE project_id = ? AND type = 'project.stopped'",
                (project_id,),
            )
        elif damage == "event_oversized":
            conn.execute(
                "UPDATE events SET created_at = ? "
                "WHERE project_id = ? AND type = 'project.stopped'",
                ("x" * 21, project_id),
            )
        elif damage == "event_non_text":
            conn.execute(
                "UPDATE events SET created_at = 1 "
                "WHERE project_id = ? AND type = 'project.stopped'",
                (project_id,),
            )
        else:
            conn.execute(
                "UPDATE receipts SET created_at = 'not-a-timestamp' "
                "WHERE project_id = ? AND submission_key = ?",
                (project_id, key),
            )
        before = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is False
    assert "legacy_protocol" in lifecycle.json()["resume_blockers"]
    replay = _status(client, project_id, "stopped", key, 0)
    resume = _status(
        client, project_id, "active", f"malformed-stop-resume-{damage}", 1,
    )
    assert replay.status_code == resume.status_code == 409

    with db.get_conn() as conn:
        after = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
        )
    assert after == before


def test_resume_replay_fails_closed_on_invalid_utf8_prior_stop_timestamp(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "resume-replay-invalid-stop-time")
    assert _status(
        client, project_id, "stopped", "resume-replay-invalid-stop-time-stop", 0,
    ).status_code == 200
    resume_key = "resume-replay-invalid-stop-time-resume"
    resumed = _status(client, project_id, "active", resume_key, 1)
    assert resumed.status_code == 200, resumed.text

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET created_at = CAST(x'80' AS TEXT) "
            "WHERE project_id = ? AND type = 'project.stopped'",
            (project_id,),
        )
        before = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
        )

    replay = _status(client, project_id, "active", resume_key, 1)
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"

    with db.get_conn() as conn:
        after = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
        )
    assert after == before


def test_status_event_payload_recursion_is_bounded(monkeypatch) -> None:
    def recurse(*_args, **_kwargs):
        raise RecursionError("stored event is too deep")

    monkeypatch.setattr(projects_router.json, "loads", recurse)
    assert projects_router._strict_event_payload({"payload_json": "{}"}) is None


def test_deeply_nested_status_event_payload_is_bounded_invalid_history(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "deep-status-payload")
    key = "deep-status-payload-stop"
    stopped = _status(client, project_id, "stopped", key, 0)
    assert stopped.status_code == 200, stopped.text
    nested = '{"value":' + "[" * 2000 + "0" + "]" * 2000 + "}"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? "
            "AND type = 'project.stopped'",
            (nested, project_id),
        )

    replay = _status(client, project_id, "stopped", key, 0)
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is False


def test_policy_resume_replay_rejects_changed_event_timestamp(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "policy-resume-timestamp-project")
    assert _status_with_policy(
        client,
        project_id,
        "stopped",
        "policy-resume-timestamp-stop",
        0,
        "operator_retry_on_resume",
    ).status_code == 200
    resumed = _status(
        client, project_id, "active", "policy-resume-timestamp", 1,
    )
    assert resumed.status_code == 200, resumed.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET created_at = '2000-01-01T00:00:00Z' "
            "WHERE project_id = ? AND type = 'project.resumed'",
            (project_id,),
        )
    replay = _status(
        client, project_id, "active", "policy-resume-timestamp", 1,
    )
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"


def test_policy_resume_replay_rejects_manual_downgrade_and_retry_count_damage(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "policy-resume-downgrade-project")
    stopped = _status_with_policy(
        client,
        project_id,
        "stopped",
        "policy-resume-stop",
        0,
        "operator_retry_on_resume",
    )
    assert stopped.status_code == 200, stopped.text
    resumed = _status(client, project_id, "active", "policy-resume", 1)
    assert resumed.status_code == 200, resumed.text
    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? "
            "AND type = 'project.resumed'",
            (project_id,),
        ).fetchone()
        payload = json.loads(event["payload_json"])
        payload["auto_retry_count"] = 1
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? "
            "AND type = 'project.resumed'",
            (json.dumps(payload, sort_keys=True), project_id),
        )
    damaged_count = _status(client, project_id, "active", "policy-resume", 1)
    assert damaged_count.status_code == 409

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? "
            "AND type = 'project.resumed'",
            (json.dumps({"previous_status": "stopped"}), project_id),
        )
    downgraded = _status(client, project_id, "active", "policy-resume", 1)
    assert downgraded.status_code == 409
    assert downgraded.json()["detail"] == "Project status receipt is invalid"


@pytest.mark.parametrize("damage", ["missing", "retyped"])
def test_migrated_active_history_cannot_substitute_old_stop_for_damaged_new_stop(
    client: TestClient,
    damage: str,
) -> None:
    project_id, _ = _project(client, f"migrated-active-damaged-stop-{damage}")
    old_stop = _status(client, project_id, "stopped", f"old-stop-{damage}", 0)
    old_resume = _status(client, project_id, "active", f"old-resume-{damage}", 1)
    assert old_stop.status_code == old_resume.status_code == 200
    with db.get_conn() as conn:
        for event_type, previous_status in (
            ("project.stopped", "active"),
            ("project.resumed", "stopped"),
        ):
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? AND type = ?",
                (json.dumps({"previous_status": previous_status}), project_id, event_type),
            )
        conn.execute(
            "UPDATE projects SET authority_commitment_cutover_event_seq = event_seq, "
            "authority_commitment_cutover_status = status, "
            "authority_commitment_cutover_project_epoch = project_epoch WHERE id = ?",
            (project_id,),
        )

    new_stop = _status_with_policy(
        client,
        project_id,
        "stopped",
        f"new-stop-{damage}",
        2,
        "operator_retry_on_resume",
    )
    assert new_stop.status_code == 200, new_stop.text
    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT event_seq FROM events WHERE project_id = ? "
            "AND type = 'project.stopped' ORDER BY event_seq DESC LIMIT 1",
            (project_id,),
        ).fetchone()
        if damage == "missing":
            conn.execute(
                "DELETE FROM events WHERE project_id = ? AND event_seq = ?",
                (project_id, event["event_seq"]),
            )
        else:
            conn.execute(
                "UPDATE events SET type = 'test.unrelated' "
                "WHERE project_id = ? AND event_seq = ?",
                (project_id, event["event_seq"]),
            )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is False
    assert "legacy_protocol" in lifecycle.json()["resume_blockers"]
    resumed = _status(client, project_id, "active", f"blocked-resume-{damage}", 3)
    assert resumed.status_code == 409
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
    assert tuple(project) == ("stopped", 3)


def test_migrated_stop_marker_rejects_unexplained_epoch_advance(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "legacy-stop-epoch-advance")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET status = 'stopped', project_epoch = 2, "
            "authority_commitment_cutover_status = 'stopped', "
            "authority_commitment_cutover_project_epoch = 1 "
            "WHERE id = ? AND event_seq = 0",
            (project_id,),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is False
    assert "legacy_protocol" in lifecycle.json()["resume_blockers"]
    resumed = _status(
        client, project_id, "active", "legacy-stop-epoch-advance-resume", 2,
    )
    assert resumed.status_code == 409


def test_migrated_empty_manual_stop_can_resume_and_replay(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "legacy-empty-stop-state")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET status = 'stopped', project_epoch = 1, "
            "authority_commitment_cutover_status = 'stopped', "
            "authority_commitment_cutover_project_epoch = 1 "
            "WHERE id = ? AND event_seq = 0 "
            "AND authority_commitment_cutover_event_seq = 0",
            (project_id,),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is True
    resumed = _status(
        client, project_id, "active", "legacy-empty-stop-resume", 1,
    )
    replay = _status(
        client, project_id, "active", "legacy-empty-stop-resume", 1,
    )
    assert resumed.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


def test_migrated_manual_stop_without_event_can_resume_and_replay(
    client: TestClient,
) -> None:
    project_id, _ = _project(client, "legacy-missing-stop-event")
    stopped = _status(
        client, project_id, "stopped", "legacy-missing-stop-event", 0,
    )
    assert stopped.status_code == 200, stopped.text
    with db.get_conn() as conn:
        stop_event_seq = int(stopped.headers["X-Rabbit-Event-Seq"])
        conn.execute(
            "UPDATE projects SET authority_commitment_cutover_event_seq = ?, "
            "authority_commitment_cutover_status = 'stopped', "
            "authority_commitment_cutover_project_epoch = project_epoch WHERE id = ?",
            (stop_event_seq, project_id),
        )
        conn.execute(
            "DELETE FROM events WHERE project_id = ? AND event_seq = ?",
            (project_id, stop_event_seq),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is True
    resumed = _status(
        client, project_id, "active", "legacy-missing-stop-resume", 1,
    )
    replay = _status(
        client, project_id, "active", "legacy-missing-stop-resume", 1,
    )
    assert resumed.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


@pytest.mark.parametrize("policy", [False, True])
def test_pre_cutover_status_transition_shapes_remain_replayable(
    client: TestClient,
    policy: bool,
) -> None:
    project_id, _ = _project(client, f"legacy-status-shape-{policy}")
    stop_key = f"legacy-status-stop-{policy}"
    if policy:
        stopped = _status_with_policy(
            client,
            project_id,
            "stopped",
            stop_key,
            0,
            "operator_retry_on_resume",
        )
    else:
        stopped = _status(client, project_id, "stopped", stop_key, 0)
    resumed = _status(client, project_id, "active", f"legacy-status-resume-{policy}", 1)
    assert stopped.status_code == resumed.status_code == 200

    with db.get_conn() as conn:
        events = conn.execute(
            "SELECT event_seq, type, payload_json FROM events WHERE project_id = ? "
            "AND type IN ('project.stopped', 'project.resumed') ORDER BY event_seq",
            (project_id,),
        ).fetchall()
        assert len(events) == 2
        for event in events:
            payload = json.loads(event["payload_json"])
            if policy:
                payload.pop("transition_kind")
                if event["type"] == "project.resumed":
                    payload.pop("interruption_policy")
                    payload.pop("retry_authority_sha256")
            else:
                payload = {
                    "previous_status": (
                        "active" if event["type"] == "project.stopped" else "stopped"
                    )
                }
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? "
                "AND event_seq = ?",
                (json.dumps(payload, sort_keys=True), project_id, event["event_seq"]),
            )
        conn.execute(
            "UPDATE projects SET authority_commitment_cutover_event_seq = event_seq, "
            "authority_commitment_cutover_status = status, "
            "authority_commitment_cutover_project_epoch = project_epoch WHERE id = ?",
            (project_id,),
        )

    if policy:
        stop_replay = _status_with_policy(
            client,
            project_id,
            "stopped",
            stop_key,
            0,
            "operator_retry_on_resume",
        )
    else:
        stop_replay = _status(client, project_id, "stopped", stop_key, 0)
    resume_replay = _status(
        client,
        project_id,
        "active",
        f"legacy-status-resume-{policy}",
        1,
    )
    assert stop_replay.status_code == resume_replay.status_code == 200
    assert stop_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert resume_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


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
