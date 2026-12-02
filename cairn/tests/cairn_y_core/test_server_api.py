from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import json
import threading

from fastapi.testclient import TestClient
import pytest
import yaml

from cairn.dispatcher.protocol.client import (
    ApiResult,
    ExecuteIdentity,
    validate_execute_execution_state_response,
    validate_scheduling_project_response,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.server import commands, db
from cairn.server.app import app
from conftest import TEST_INTERNAL_TOKEN, configure_authenticated_test_client, confirm_test_execution_cleanup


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


def _create_project(client: TestClient) -> str:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": "server-api-create-project"},
        json={
            "title": "test",
            "origin": "starting point",
            "goal": "finish",
            "hints": [{"content": "initial clue", "creator": "human"}],
        },
    )
    assert response.status_code == 201
    assert response.json()["project"]["bootstrap_enabled"] is True
    return response.json()["project"]["id"]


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


def _get_goal_id(client: TestClient, project_id: str) -> str:
    detail = client.get(f"/projects/{project_id}").json()
    return detail["goals"][0]["id"]


def test_scheduling_detail_pages_all_server_admitted_steps_with_event_fence(
    client: TestClient,
) -> None:
    project_id = _create_project(client)
    created_at = "2026-01-01T00:00:00Z"
    with db.get_conn() as conn:
        for index in range(1, 67):
            step_id = f"s{index:03d}"
            conn.execute(
                "INSERT INTO steps "
                "(id, project_id, description, priority, creator, created_at) "
                "VALUES (?, ?, ?, ?, 'decider', ?)",
                (step_id, project_id, step_id, 66 - index, created_at),
            )
            conn.execute(
                "INSERT INTO step_sources (step_id, project_id, fact_id) "
                "VALUES (?, ?, 'origin')",
                (step_id, project_id),
            )
        conn.execute(
            "UPDATE steps SET active_execution_id = ? "
            "WHERE project_id = ? AND id = 's032'",
            ("00000000-0000-4000-8000-000000000032", project_id),
        )

    first = client.get(f"/projects/{project_id}")
    assert first.status_code == 200, first.text
    assert first.headers["X-Rabbit-Scheduling-Step-Page-Offset"] == "0"
    snapshot = first.headers["X-Rabbit-Scheduling-Step-Snapshot-Event-Seq"]
    assert snapshot == "0"
    assert first.headers["X-Rabbit-Scheduling-Step-Next-Offset"] == "64"
    first_page = validate_scheduling_project_response(
        first.json(), first.headers, project_id=project_id,
    )
    assert list(first_page.authoritative_ordinary_step_generations) == [
        f"s{index:03d}" for index in range(1, 66) if index != 32
    ]
    assert first_page.next_ordinary_step_offset == 64

    second = client.get(
        f"/projects/{project_id}",
        params={
            "scheduling_step_offset": "64",
            "scheduling_step_event_seq": snapshot,
        },
    )
    assert second.status_code == 200, second.text
    assert second.json() == first.json()
    assert "X-Rabbit-Scheduling-Step-Next-Offset" not in second.headers
    second_page = validate_scheduling_project_response(
        second.json(),
        second.headers,
        project_id=project_id,
        expected_page_offset=64,
        expected_snapshot_event_seq=0,
    )
    assert second_page.authoritative_ordinary_step_generations == {"s066": 0}

    stale = client.get(
        f"/projects/{project_id}",
        params={
            "scheduling_step_offset": "64",
            "scheduling_step_event_seq": "1",
        },
    )
    missing_fence = client.get(
        f"/projects/{project_id}", params={"scheduling_step_offset": "64"},
    )
    end_offset = client.get(
        f"/projects/{project_id}",
        params={
            "scheduling_step_offset": "128",
            "scheduling_step_event_seq": snapshot,
        },
    )
    noncanonical = client.get(
        f"/projects/{project_id}", params={"scheduling_step_offset": "064"},
    )
    misaligned = client.get(
        f"/projects/{project_id}",
        params={
            "scheduling_step_offset": "1",
            "scheduling_step_event_seq": snapshot,
        },
    )
    assert stale.status_code == end_offset.status_code == 409
    assert missing_fence.status_code == noncanonical.status_code == 422
    assert misaligned.status_code == 422


def test_new_project_persists_strict_protocol_with_zero_revisions(client: TestClient) -> None:
    project_id = _create_project(client)

    with db.get_conn() as conn:
        row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()

    assert row["protocol_mode"] == "strict_v1"
    assert (
        row["project_epoch"],
        row["decide_generation"],
        row["knowledge_revision"],
        row["planning_revision"],
        row["acknowledged_knowledge_revision"],
        row["event_seq"],
        row["acknowledged_decision_event_seq"],
    ) == (0, 0, 0, 0, 0, 0, 0)


def test_project_creation_openapi_declares_required_idempotency_header() -> None:
    operation = app.openapi()["paths"]["/projects"]["post"]
    header = next(
        item for item in operation["parameters"] if item["name"] == "Idempotency-Key"
    )

    assert header["in"] == "header"
    assert header["required"] is True
    assert header["schema"]["minLength"] == 1
    assert header["schema"]["maxLength"] == 128


def test_project_creation_requires_idempotency_key(client: TestClient) -> None:
    response = client.post(
        "/projects",
        json={"title": "missing key", "origin": "start", "goal": "finish"},
    )

    assert response.status_code == 422
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 0


def test_project_creation_replays_original_committed_response(client: TestClient) -> None:
    payload = {"title": "idempotent", "origin": "start", "goal": "finish"}
    headers = {"Idempotency-Key": "project-create-replay"}

    first = client.post("/projects", headers=headers, json=payload)
    replay = client.post("/projects", headers=headers, json=payload)

    assert first.status_code == replay.status_code == 201
    assert replay.json() == first.json()
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    for name in (
        "X-Rabbit-Knowledge-Revision",
        "X-Rabbit-Planning-Revision",
        "X-Rabbit-Event-Seq",
    ):
        assert first.headers[name] == replay.headers[name] == "0"
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM facts").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM goals").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1
        assert conn.execute("SELECT value FROM counters WHERE name = 'project'").fetchone()[0] == 1
        receipt = conn.execute("SELECT * FROM receipts").fetchone()
    assert (receipt["scope_key"], receipt["actor_id"], receipt["project_id"]) == (
        "project-create", "service:dispatcher", first.json()["project"]["id"]
    )


def test_project_creation_receipt_remains_unbounded_by_apply_codec(
    client: TestClient,
) -> None:
    title = "x" * (commands.APPLY_RECEIPT_JSON_CODEC.maximum_bytes + 1)
    payload = {"title": title, "origin": "start", "goal": "finish"}
    headers = {"Idempotency-Key": "project-create-over-apply-receipt-cap"}

    first = client.post("/projects", headers=headers, json=payload)
    replay = client.post("/projects", headers=headers, json=payload)

    assert first.status_code == replay.status_code == 201
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == first.content
    with db.get_conn() as conn:
        receipt_size = conn.execute(
            "SELECT length(CAST(response_body_json AS BLOB)) FROM receipts "
            "WHERE submission_key = ?",
            (headers["Idempotency-Key"],),
        ).fetchone()[0]
    assert receipt_size > commands.APPLY_RECEIPT_JSON_CODEC.maximum_bytes


def test_project_creation_rejects_key_reuse_with_different_body(client: TestClient) -> None:
    headers = {"Idempotency-Key": "project-create-conflict"}
    first = client.post(
        "/projects",
        headers=headers,
        json={"title": "first", "origin": "start", "goal": "finish"},
    )
    conflict = client.post(
        "/projects",
        headers=headers,
        json={"title": "second", "origin": "start", "goal": "finish"},
    )

    assert first.status_code == 201
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1


def test_deleted_project_keeps_creation_key_tombstone(
    client: TestClient, tmp_path
) -> None:
    key = {"Idempotency-Key": "project-create-delete-tombstone"}
    payload = {"title": "deleted", "origin": "start", "goal": "finish"}
    created = client.post("/projects", headers=key, json=payload)
    project_id = created.json()["project"]["id"]

    context_path = tmp_path / "context" / "projects" / f"{project_id}.project-context.yaml"
    assert context_path.exists()
    deleted = client.delete(f"/projects/{project_id}")
    context_path.unlink()
    replay = client.post("/projects", headers=key, json=payload)
    conflict = client.post(
        "/projects",
        headers=key,
        json={"title": "different", "origin": "start", "goal": "finish"},
    )

    assert created.status_code == replay.status_code == 201
    assert deleted.status_code == 204
    assert replay.json() == created.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert conflict.status_code == 409
    assert not context_path.exists()
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 0
        assert conn.execute("SELECT value FROM counters WHERE name = 'project'").fetchone()[0] == 1
        receipt = conn.execute(
            "SELECT project_id, response_body_json FROM receipts WHERE submission_key = ?",
            (key["Idempotency-Key"],),
        ).fetchone()
    assert receipt["project_id"] is None
    assert project_id in receipt["response_body_json"]


def test_project_creation_rolls_back_domain_rows_when_receipt_fails(
    client: TestClient, monkeypatch, tmp_path
) -> None:
    from cairn.server.routers import projects

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("injected receipt failure")

    monkeypatch.setattr(projects, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected receipt failure"):
        client.post(
            "/projects",
            headers={"Idempotency-Key": "project-create-rollback"},
            json={"title": "rollback", "origin": "start", "goal": "finish"},
        )

    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM facts").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM goals").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 0
        assert conn.execute("SELECT value FROM counters WHERE name = 'project'").fetchone()[0] == 0
    assert list((tmp_path / "context" / "projects").glob("*.yaml")) == []


def test_concurrent_project_creation_with_same_key_commits_once(client: TestClient) -> None:
    payload = {"title": "concurrent", "origin": "start", "goal": "finish"}
    barrier = threading.Barrier(2)

    def submit():
        contender = TestClient(
            client.app,
            headers={"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN},
        )
        try:
            barrier.wait(timeout=5)
            return contender.post(
                "/projects",
                headers={"Idempotency-Key": "project-create-concurrent"},
                json=payload,
            )
        finally:
            contender.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = [future.result(timeout=10) for future in [pool.submit(submit), pool.submit(submit)]]

    assert [response.status_code for response in responses] == [201, 201]
    assert responses[0].json() == responses[1].json()
    assert {response.headers["X-Rabbit-Receipt-Replayed"] for response in responses} == {
        "false", "true"
    }
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM projects").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1


def test_migrated_legacy_projects_reject_normal_mutation_and_resume_paths(client: TestClient) -> None:
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO projects (id, title, status, bootstrap_enabled, created_at, protocol_mode) "
            "VALUES (?, ?, ?, 1, '2026-01-01T00:00:00Z', 'legacy')",
            [
                ("proj_legacy", "legacy stopped", "stopped"),
                ("proj_legacy_done", "legacy completed", "completed"),
            ],
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES ('origin', ?, 'legacy origin')",
            [("proj_legacy",), ("proj_legacy_done",)],
        )

    assert client.get("/projects/proj_legacy").status_code == 200
    requests = [
        ("PUT", "/projects/proj_legacy/title", {"title": "changed"}),
        ("PUT", "/projects/proj_legacy/status", {"status": "active"}),
        ("DELETE", "/projects/proj_legacy", None),
        ("POST", "/projects/proj_legacy/hints", {"content": "new", "creator": "human"}),
        ("POST", "/projects/proj_legacy/goals", {"description": "new", "creator": "human"}),
        ("POST", "/projects/proj_legacy/steps", {
            "from": ["origin"], "description": "new", "creator": "decider"
        }),
        ("POST", "/projects/proj_legacy/intents", {
            "from": ["origin"], "description": "new", "creator": "reasoner"
        }),
        ("POST", "/projects/proj_legacy/findings", {
            "title": "new", "description": "new", "fact_id": "origin"
        }),
        ("POST", "/projects/proj_legacy/decide/claim", {
            "worker": "decider", "trigger": "manual"
        }),
        ("POST", "/projects/proj_legacy/reason/claim", {
            "worker": "decider", "trigger": "manual"
        }),
        ("POST", "/projects/proj_legacy_done/reopen", {
            "description": "retry", "creator": "human"
        }),
    ]
    for method, path, payload in requests:
        response = client.request(
            method,
            path,
            headers={
                "Idempotency-Key": "legacy-quarantine-probe",
                "X-Rabbit-Expected-Project-Epoch": "0",
            },
            json=payload,
        )
        assert response.status_code == 409, (method, path, response.text)
        assert "explicit strict_v1 upgrade" in response.json()["detail"]

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT status FROM projects WHERE id = 'proj_legacy'"
        ).fetchone()["status"] == "stopped"
        assert conn.execute("SELECT COUNT(*) FROM steps WHERE project_id = 'proj_legacy'").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM findings WHERE project_id = 'proj_legacy'").fetchone()[0] == 0


def test_project_workflow_create_conclude_complete_and_reopen(client: TestClient) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)

    # Create a step
    response = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "investigate", "creator": "decider", "goal_id": goal_id},
    )
    assert response.status_code == 201
    assert response.json()["id"] == "s001"

    # Claim, then heartbeat the server-issued execution identity.
    claim = client.post(
        f"/projects/{project_id}/steps/s001/claim",
        headers={"Idempotency-Key": "server-api-execute-claim"},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200
    response = client.post(
        f"/projects/{project_id}/steps/s001/heartbeat",
        headers={
            "Idempotency-Key": "server-api-execute-heartbeat",
            "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        },
        json={"worker": "executor"},
    )
    assert response.status_code == 200
    assert response.json()["worker"] == "executor"

    # Conclude step → produces fact
    response = client.post(
        f"/projects/{project_id}/steps/s001/conclude",
        headers={
            "Idempotency-Key": "server-api-execute-conclude",
            "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        },
        json={"worker": "executor", "description": "new fact"},
    )
    assert response.status_code == 200
    assert response.json()["fact"]["id"] == "f001"
    assert response.json()["fact"]["description"] == "new fact"

    # Complete goal
    response = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["f001"], "description": "solved", "worker": "decider"},
    )
    assert response.status_code == 200
    assert response.json()["status"] == "completed"

    # Project should be completed
    detail = client.get(f"/projects/{project_id}").json()
    assert detail["project"]["status"] == "completed"

    confirm_test_execution_cleanup(client, project_id, claim)
    response = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "human correction", "creator": "human"},
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["project"]["status"] == "active"
    assert payload["fact"]["id"] == "f002"
    assert payload["fact"]["description"] == "human correction"


def test_complete_reopen_does_not_treat_fenced_execute_as_running_or_queued(
    client: TestClient,
) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)
    created = client.post(
        f"/projects/{project_id}/steps",
        json={
            "from": ["origin"],
            "description": "still running",
            "creator": "decider",
            "goal_id": goal_id,
        },
    )
    assert created.status_code == 201, created.text
    step_id = created.json()["id"]
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "complete-reopen-claim"},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200, claim.text

    completed = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "done", "worker": "decider"},
    )
    assert completed.status_code == 200, completed.text
    confirm_test_execution_cleanup(client, project_id, claim)
    reopened = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "more work", "creator": "human"},
    )
    assert reopened.status_code == 200, reopened.text

    summary = next(
        item for item in client.get("/projects").json()
        if item["id"] == project_id
    )
    assert summary["working_step_count"] == 0
    assert summary["working_intent_count"] == 0
    assert summary["unclaimed_step_count"] == 0
    assert summary["unclaimed_intent_count"] == 0
    detail = client.get(f"/projects/{project_id}")
    assert detail.status_code == 200, detail.text
    assert detail.headers["X-Rabbit-Scheduling-Unclaimed-Step-Count"] == "0"
    assert detail.headers["X-Rabbit-Scheduling-Step-Generations-Format"] == "claimable-v2"
    scheduling = validate_scheduling_project_response(
        detail.json(), detail.headers, project_id=project_id,
    )
    assert scheduling.unclaimed_step_count == 0
    assert scheduling.authoritative_ordinary_step_generations == {}
    assert step_id in scheduling.reconciliation_required_step_ids
    assert scheduling.decision_trigger == "initial"
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["progress_state"] == "ready"
    assert lifecycle.json()["autonomous_work_available"] is True
    assert any(
        execution["execution_id"] == claim.headers["X-Rabbit-Execution-Id"]
        for execution in lifecycle.json()["executions"]
    )
    stale_claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "complete-reopen-stale-step"},
        json={"worker": "executor"},
    )
    assert stale_claim.status_code == 409


def test_hint_creation_is_atomic_idempotent_and_advances_knowledge(client: TestClient) -> None:
    project_id = _create_project(client)
    path = f"/projects/{project_id}/hints"
    payload = {"content": "operator evidence", "creator": "human"}
    headers = {"Idempotency-Key": "hint-create-replay"}

    assert client.post(path, json=payload).status_code == 422
    first = client.post(path, headers=headers, json=payload)
    replay = client.post(path, headers=headers, json=payload)
    conflict = client.post(
        path,
        headers=headers,
        json={"content": "different evidence", "creator": "human"},
    )

    assert first.status_code == replay.status_code == 201
    assert replay.json() == first.json()
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert first.headers["X-Rabbit-Knowledge-Revision"] == "1"
    assert first.headers["X-Rabbit-Planning-Revision"] == "0"
    assert first.headers["X-Rabbit-Event-Seq"] == "1"
    assert conflict.status_code == 409
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        event = conn.execute(
            "SELECT type, actor_id, payload_json FROM events WHERE project_id = ?",
            (project_id,),
        ).fetchone()
        assert conn.execute(
            "SELECT COUNT(*) FROM hints WHERE project_id = ?", (project_id,)
        ).fetchone()[0] == 2
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE project_id = ? AND scope_key = ?",
            (project_id, f"project:{project_id}"),
        ).fetchone()[0] == 1
    assert tuple(project) == (1, 0, 1)
    assert (event["type"], event["actor_id"]) == ("hint.created", "service:dispatcher")
    assert event["payload_json"] == f'{{"hint_id":"{first.json()["id"]}"}}'


def test_hint_creation_rolls_back_revision_event_and_counter_on_receipt_failure(
    client: TestClient, monkeypatch
) -> None:
    from cairn.server.routers import hints

    project_id = _create_project(client)

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("injected hint receipt failure")

    monkeypatch.setattr(hints, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="injected hint receipt failure"):
        client.post(
            f"/projects/{project_id}/hints",
            headers={"Idempotency-Key": "hint-create-rollback"},
            json={"content": "rollback", "creator": "human"},
        )

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        assert conn.execute(
            "SELECT COUNT(*) FROM hints WHERE project_id = ?", (project_id,)
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE project_id = ? AND scope_key = ?",
            (project_id, f"project:{project_id}"),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT value FROM scoped_counters WHERE project_id = ? AND kind = 'hint'",
            (project_id,),
        ).fetchone()[0] == 1
    assert tuple(project) == (0, 0, 0)


def test_stopping_project_releases_claims_and_decide_but_keeps_hints_writable(client: TestClient) -> None:
    project_id = _create_project(client)
    client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "work", "creator": "worker-a", "worker": "worker-a"},
    )
    client.post(
        f"/projects/{project_id}/decide/claim",
        json={"worker": "worker-b", "trigger": "facts:2->3"},
    )

    response = _status(client, project_id, "stopped", "server-api-stop", 0)
    assert response.status_code == 200
    assert response.json()["decide"] is None

    detail = client.get(f"/projects/{project_id}").json()
    assert detail["steps"][0]["worker"] is None
    assert client.post(
        f"/projects/{project_id}/hints",
        headers={"Idempotency-Key": "stopped-project-hint"},
        json={"content": "manual note", "creator": "human"},
    ).status_code == 201
    assert client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "blocked", "creator": "decider", "worker": None},
    ).status_code == 403


def test_step_creation_rejects_empty_from_and_description(client: TestClient) -> None:
    project_id = _create_project(client)
    assert client.post(
        f"/projects/{project_id}/steps",
        json={"from": [], "description": "test", "creator": "decider"},
    ).status_code == 422
    assert client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "", "creator": "decider"},
    ).status_code == 422


def test_settings_and_export_are_backed_by_the_same_database(client: TestClient) -> None:
    project_id = _create_project(client)
    response = client.get("/settings")
    assert response.status_code == 200
    assert response.json()["step_timeout"] == 15

    export = client.get(f"/projects/{project_id}/export?format=yaml")
    assert export.status_code == 200
    assert "origin" in export.text
    assert "finish" in export.text


def test_expired_pointer_free_worker_and_decide_leases_are_cleaned_up(client: TestClient) -> None:
    project_id = _create_project(client)
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "work", "creator": "worker-a", "worker": "worker-a"},
    ).json()
    client.post(
        f"/projects/{project_id}/decide/claim",
        json={"worker": "worker-b", "trigger": "initial"},
    )
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET last_heartbeat_at = '2000-01-01T00:00:00Z' "
            "WHERE project_id = ? AND id = ?",
            (project_id, step["id"]),
        )
        conn.execute(
            "UPDATE projects SET decide_last_heartbeat_at = '2000-01-01T00:00:00Z' "
            "WHERE id = ?",
            (project_id,),
        )

    detail = client.get(f"/projects/{project_id}").json()
    assert detail["steps"][0]["worker"] is None
    assert detail["project"]["decide"] is None


def test_strict_execute_expiry_generation_fence_reaches_terminal_recovery(
    client: TestClient, tmp_path,
) -> None:
    project_id = _create_project(client)
    step_id = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "work", "creator": "decider"},
    ).json()["id"]
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "strict-expiry-generation-fence"},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    execution_generation = int(claim.headers["X-Rabbit-Generation"])
    second_step_id = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "still running", "creator": "decider"},
    ).json()["id"]
    second_claim = client.post(
        f"/projects/{project_id}/steps/{second_step_id}/claim",
        headers={"Idempotency-Key": "strict-expiry-second-claim"},
        json={"worker": "executor"},
    )
    assert second_claim.status_code == 200
    assert second_claim.headers["X-Rabbit-Project-Epoch"] == claim.headers["X-Rabbit-Project-Epoch"]
    assert second_claim.headers["X-Rabbit-Generation"] == claim.headers["X-Rabbit-Generation"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )

    response = client.get(f"/projects/{project_id}")
    assert response.status_code == 200
    assert response.headers["X-Rabbit-Scheduling-Reconciliation-Required-Count"] == "1"
    assert response.headers["X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids"] == '["s001"]'
    assert response.headers["X-Rabbit-Scheduling-Step-Generations"] == (
        f'{{"s001":{execution_generation + 1}}}'
    )
    assert response.headers["X-Rabbit-Scheduling-Step-Generations-Format"] == "claimable-v2"
    scheduling = validate_scheduling_project_response(
        response.json(), response.headers, project_id=project_id,
    )
    assert scheduling.step_generations == {step_id: execution_generation + 1}

    store = StepRecoveryStore(tmp_path / "strict-expiry-recovery")
    record = {
        "project_id": project_id,
        "step_id": step_id,
        "status": "summary_pending",
        "instance": [
            scheduling.project.project.created_at,
            scheduling.project.steps[0].created_at,
        ],
        "execution_id": execution_id,
        "project_epoch": int(claim.headers["X-Rabbit-Project-Epoch"]),
        "generation": execution_generation,
        "lease_expires_at": claim.headers["X-Rabbit-Lease-Expires-At"],
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "runtime-terminal-key",
        "commit_key": "commit-key",
        "cleanup_confirmed": False,
        "cleanup_observation": {
            "process_count": 1,
            "confirmed_count": 1,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": "windows-job-object-v1",
        },
    }
    first_identity = ExecuteIdentity.from_headers(claim.headers)
    first_state_response = client.get(
        f"/projects/{project_id}/executions/{execution_id}/state",
        headers=first_identity.request_headers(),
    )
    assert first_state_response.status_code == 200, first_state_response.text
    first_state = validate_execute_execution_state_response(
        first_state_response.json(),
        first_state_response.headers,
        project_id=project_id,
        step_id=step_id,
        identity=first_identity,
    )
    assert first_state.status == "expired"
    assert first_state.historical_non_runnable

    second_identity = ExecuteIdentity.from_headers(second_claim.headers)
    second_state_response = client.get(
        f"/projects/{project_id}/executions/{second_identity.execution_id}/state",
        headers=second_identity.request_headers(),
    )
    assert second_state_response.status_code == 200, second_state_response.text
    second_state = validate_execute_execution_state_response(
        second_state_response.json(),
        second_state_response.headers,
        project_id=project_id,
        step_id=second_step_id,
        identity=second_identity,
    )
    assert second_state.status in {"claimed", "running"}
    assert second_state.current
    with pytest.raises(ValueError, match="does not match request"):
        validate_execute_execution_state_response(
            second_state_response.json(),
            second_state_response.headers,
            project_id=project_id,
            step_id=step_id,
            identity=second_identity,
        )

    states = {
        first_identity.execution_id: first_state,
        second_identity.execution_id: second_state,
    }
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.step_recovery = store
    loop.container_manager = SimpleNamespace(linux_supervisor_store=None)
    loop.client = SimpleNamespace(
        get_execute_execution_state=lambda _project_id, _step_id, identity: ApiResult(
            200, states[identity.execution_id],
        ),
    )

    wrong_record = {
        **record,
        "execution_id": second_identity.execution_id,
        "project_epoch": second_identity.project_epoch,
        "generation": second_identity.generation,
        "lease_expires_at": second_identity.lease_expires_at,
    }
    store.save(wrong_record)
    wrong = loop._prepare_execute_cleanup_recovery(
        scheduling.project, scheduling.project.steps[0], wrong_record, scheduling,
    )
    assert wrong["status"] == "summary_pending"
    assert "runtime_event" not in wrong

    store.save(record)
    prepared = loop._prepare_execute_cleanup_recovery(
        scheduling.project, scheduling.project.steps[0], record, scheduling,
    )

    assert prepared["status"] == "runtime_event_pending"
    assert prepared["runtime_event"]["payload"]["outcome"] == "lost"
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
    assert tuple(execution) == ("expired", "lease_expired")


def test_project_list_includes_summary_counts(client: TestClient) -> None:
    project_id = _create_project(client)
    summaries = client.get("/projects").json()
    assert len(summaries) == 1
    s = summaries[0]
    assert s["id"] == project_id
    assert s["fact_count"] == 1  # only origin
    assert s["goal_count"] == 1
    assert s["step_count"] == 0
    assert s["finding_count"] == 0
    assert s["hint_count"] == 1


def test_project_summary_counts_only_current_execute_authority_as_working(
    client: TestClient,
) -> None:
    project_id = _create_project(client)
    display_only = client.post(
        f"/projects/{project_id}/steps",
        json={
            "from": ["origin"],
            "description": "display-only worker",
            "creator": "operator",
            "worker": "executor",
        },
    )
    assert display_only.status_code == 201, display_only.text

    waiting = client.get("/projects").json()[0]
    assert waiting["working_step_count"] == 0
    assert waiting["working_intent_count"] == 0
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET decide_generation = 1, "
            "acknowledged_knowledge_revision = knowledge_revision, "
            "acknowledged_decision_event_seq = event_seq WHERE id = ?",
            (project_id,),
        )
    attention = client.get(f"/projects/{project_id}/lifecycle")
    assert attention.status_code == 200, attention.text
    assert attention.json()["progress_state"] == "attention_required"
    assert attention.json()["autonomous_work_available"] is False

    claimable = client.post(
        f"/projects/{project_id}/steps",
        json={
            "from": ["origin"],
            "description": "claimed work",
            "creator": "operator",
        },
    )
    assert claimable.status_code == 201, claimable.text
    claimed = client.post(
        f"/projects/{project_id}/steps/{claimable.json()['id']}/claim",
        headers={"Idempotency-Key": "summary-current-execute"},
        json={"worker": "executor"},
    )
    assert claimed.status_code == 200, claimed.text

    running = client.get("/projects").json()[0]
    assert running["working_step_count"] == 1
    assert running["working_intent_count"] == 1


def test_project_detail_includes_goals(client: TestClient) -> None:
    project_id = _create_project(client)
    detail = client.get(f"/projects/{project_id}").json()
    assert len(detail["goals"]) == 1
    assert detail["goals"][0]["description"] == "finish"
    assert detail["goals"][0]["status"] == "active"
    assert len(detail["facts"]) == 1  # origin only, no goal fact
    assert detail["facts"][0]["id"] == "origin"


def test_create_sub_goal(client: TestClient) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)
    response = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "sub task", "parent_goal_id": goal_id, "creator": "decider"},
    )
    assert response.status_code == 201
    assert response.json()["parent_goal_id"] == goal_id


def test_finding_create_and_list(client: TestClient) -> None:
    project_id = _create_project(client)
    response = client.post(
        f"/projects/{project_id}/findings",
        json={"title": "SQLi in login", "description": "Found SQL injection", "severity": "high"},
    )
    assert response.status_code == 201
    assert response.json()["severity"] == "high"

    findings = client.get(f"/projects/{project_id}/findings").json()
    assert len(findings) == 1
    assert findings[0]["title"] == "SQLi in login"


def test_goal_completion_rejects_unknown_source_fact(client: TestClient) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)
    response = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["missing"], "description": "invalid", "worker": "decider"},
    )
    assert response.status_code == 404


def test_finding_rejects_unknown_fact_reference(client: TestClient) -> None:
    project_id = _create_project(client)
    response = client.post(
        f"/projects/{project_id}/findings",
        json={
            "title": "orphan finding",
            "description": "invalid reference",
            "severity": "info",
            "fact_id": "missing",
        },
    )
    assert response.status_code == 404


def test_goal_completion_keeps_fact_evidence_without_synthetic_step(client: TestClient) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)

    response = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "origin proves completion", "worker": "decider"},
    )
    assert response.status_code == 200
    assert response.json()["from"] == ["origin"]
    assert response.json()["completion_description"] == "origin proves completion"
    assert response.json()["completed_by"] == "decider"

    detail = client.get(f"/projects/{project_id}").json()
    assert detail["steps"] == []
    assert detail["goals"][0]["from"] == ["origin"]
    assert client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "duplicate", "worker": "decider"},
    ).status_code == 403  # project is already terminal


def test_project_completes_only_after_root_and_sub_goals_are_satisfied(client: TestClient) -> None:
    project_id = _create_project(client)
    root_goal_id = _get_goal_id(client, project_id)
    sub_goal = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "phase", "parent_goal_id": root_goal_id, "creator": "decider"},
    ).json()

    response = client.post(
        f"/projects/{project_id}/goals/{root_goal_id}/complete",
        json={"from": ["origin"], "description": "root met", "worker": "decider"},
    )
    assert response.status_code == 200
    assert client.get(f"/projects/{project_id}").json()["project"]["status"] == "active"

    response = client.post(
        f"/projects/{project_id}/goals/{sub_goal['id']}/complete",
        json={"from": ["origin"], "description": "phase met", "worker": "decider"},
    )
    assert response.status_code == 200
    assert client.get(f"/projects/{project_id}").json()["project"]["status"] == "completed"


def test_sub_goal_deletion_preserves_referenced_graph_state(client: TestClient) -> None:
    project_id = _create_project(client)
    root_goal_id = _get_goal_id(client, project_id)
    sub_goal_id = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "temporary", "parent_goal_id": root_goal_id, "creator": "decider"},
    ).json()["id"]

    assert client.delete(f"/projects/{project_id}/goals/{root_goal_id}").status_code == 409
    assert client.delete(f"/projects/{project_id}/goals/{sub_goal_id}").status_code == 204

    linked_goal_id = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "linked", "parent_goal_id": root_goal_id, "creator": "decider"},
    ).json()["id"]
    client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "work", "goal_id": linked_goal_id, "creator": "decider"},
    )
    assert client.delete(f"/projects/{project_id}/goals/{linked_goal_id}").status_code == 409


def test_goal_patch_cannot_bypass_evidence_completion(client: TestClient) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)
    response = client.patch(
        f"/projects/{project_id}/goals/{goal_id}",
        json={"status": "completed"},
    )
    assert response.status_code == 422


def test_duplicate_fact_sources_are_rejected_before_database_write(client: TestClient) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)

    assert client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin", "origin"], "description": "duplicate", "creator": "decider"},
    ).status_code == 422
    assert client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin", "origin"], "description": "duplicate", "worker": "decider"},
    ).status_code == 422

    detail = client.get(f"/projects/{project_id}").json()
    assert detail["steps"] == []
    assert detail["goals"][0]["status"] == "active"


def test_claimed_step_cannot_be_mutated_by_decide(client: TestClient) -> None:
    project_id = _create_project(client)
    step = client.post(
        f"/projects/{project_id}/steps",
        json={
            "from": ["origin"],
            "description": "running work",
            "creator": "decider",
            "worker": "executor",
        },
    ).json()

    response = client.patch(
        f"/projects/{project_id}/steps/{step['id']}",
        json={"abandoned": True},
    )
    assert response.status_code == 409
    assert client.get(f"/projects/{project_id}").json()["steps"][0]["abandoned"] is False


def test_completed_goal_cannot_receive_new_sub_goal(client: TestClient) -> None:
    project_id = _create_project(client)
    root_goal_id = _get_goal_id(client, project_id)
    client.post(
        f"/projects/{project_id}/goals",
        json={"description": "keep project active", "parent_goal_id": root_goal_id, "creator": "decider"},
    )
    client.post(
        f"/projects/{project_id}/goals/{root_goal_id}/complete",
        json={"from": ["origin"], "description": "root met", "worker": "decider"},
    )

    response = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "invalid child", "parent_goal_id": root_goal_id, "creator": "decider"},
    )
    assert response.status_code == 409


def test_legacy_complete_endpoint_records_goal_evidence_without_synthetic_step(client: TestClient) -> None:
    project_id = _create_project(client)

    response = client.post(
        f"/projects/{project_id}/complete",
        json={"from": ["origin"], "description": "legacy evidence", "worker": "decider"},
    )
    assert response.status_code == 200
    assert response.json()["status"] == "completed"
    assert response.json()["from"] == ["origin"]
    assert client.get(f"/projects/{project_id}").json()["steps"] == []


def test_reopen_feedback_step_has_fact_sources(client: TestClient) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)
    client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "initial completion", "worker": "decider"},
    )

    response = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "new external evidence", "creator": "human"},
    )
    assert response.status_code == 200
    assert response.json()["step"]["from"] == ["origin"]
    assert response.json()["step"]["to"] == response.json()["fact"]["id"]


def test_finding_legacy_json_is_safely_normalized_in_detail_list_and_export(client: TestClient) -> None:
    project_id = _create_project(client)
    finding_id = client.post(
        f"/projects/{project_id}/findings",
        json={"title": "legacy", "description": "legacy payload", "data": {"valid": True}},
    ).json()["id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET data_json = ? WHERE id = ? AND project_id = ?",
            ("not-json", finding_id, project_id),
        )

    assert client.get(f"/projects/{project_id}").json()["findings"][0]["data"] == {}
    assert client.get(f"/projects/{project_id}/findings").json()[0]["data"] == {}
    exported = yaml.safe_load(client.get(f"/projects/{project_id}/export?format=yaml").text)
    assert exported["findings"][0]["data"] == {}


def test_goal_export_contains_evidence_and_timeline_follows_fact_production(client: TestClient) -> None:
    project_id = _create_project(client)
    goal_id = _get_goal_id(client, project_id)
    step_id = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "produce proof", "creator": "decider"},
    ).json()["id"]
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "timeline-claim"},
        json={"worker": "executor"},
    )
    fact_id = client.post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers={
            "Idempotency-Key": "timeline-conclude",
            "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        },
        json={"worker": "executor", "description": "proof"},
    ).json()["fact"]["id"]
    client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": [fact_id], "description": "proof satisfies goal", "worker": "decider"},
    )

    exported = yaml.safe_load(client.get(f"/projects/{project_id}/export?format=yaml").text)
    assert exported["goals"][0]["from"] == [fact_id]
    timeline = client.get(f"/projects/{project_id}/export?format=timeline").text
    assert timeline.index(f"STEP CONCLUDED {step_id}") < timeline.index(f"GOAL COMPLETED {goal_id}")
    assert f"from: {fact_id}" in timeline
