from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
import hashlib
import json
import logging

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
from pydantic import TypeAdapter
import pytest

from cairn.dispatcher.protocol.client import (
    ApiResult,
    SchedulingProjectDetail,
    validate_scheduling_project_response,
)
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.server import automation, db
from cairn.server.app import app
from cairn.server.automation import expire_decision_executions
from cairn.server.models import ProjectDetail, ProjectSummary
from cairn.server.routers import automation as automation_router
from cairn.server.services import utcnow
from conftest import configure_authenticated_test_client, make_config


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


def _create_project(client: TestClient, *, title: str = "决策 café") -> str:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": f"create-{hashlib.sha256(title.encode()).hexdigest()[:16]}"},
        json={
            "title": title,
            "origin": "起点 café",
            "goal": "完成 Δ",
            "hints": [{"content": "先检查 ñ", "creator": "operator"}],
        },
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"]


def _claim(client: TestClient, project_id: str, key: str = "decision-claim", **body):
    return client.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": key},
        json={"worker": "planner", "trigger": "graph_changed"} | body,
    )


def _identity_headers(response, *, key: str | None = None) -> dict[str, str]:
    headers = {
        "X-Rabbit-Execution-Id": response.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": response.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": response.headers["X-Rabbit-Generation"],
    }
    if key is not None:
        headers["Idempotency-Key"] = key
    return headers


def _snapshot(client: TestClient, project_id: str, claim):
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    return client.get(
        f"/projects/{project_id}/decisions/{execution_id}/snapshot",
        headers=_identity_headers(claim),
    )


def _basis(claim) -> dict[str, object]:
    return {
        "snapshot_sha256": claim.headers["X-Rabbit-Snapshot-SHA256"],
        "knowledge_revision": int(claim.headers["X-Rabbit-Knowledge-Revision"]),
        "planning_revision": int(claim.headers["X-Rabbit-Planning-Revision"]),
        "event_seq": int(claim.headers["X-Rabbit-Event-Seq"]),
    }


def _apply(client: TestClient, project_id: str, claim, body: dict, key: str = "plan-apply"):
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    return client.post(
        f"/projects/{project_id}/decisions/{execution_id}/apply",
        headers=_identity_headers(claim, key=key),
        json={"basis": _basis(claim)} | body,
    )


class _SchedulerHttpClient:
    def __init__(self, http: TestClient):
        self.http = http
        self.claimed_step_ids: list[str] = []
        self._summaries = TypeAdapter(list[ProjectSummary])

    def list_projects(self) -> list[ProjectSummary]:
        response = self.http.get("/projects")
        assert response.status_code == 200, response.text
        return self._summaries.validate_python(response.json())

    def get_project(self, project_id: str) -> ProjectDetail:
        response = self.http.get(f"/projects/{project_id}")
        assert response.status_code == 200, response.text
        return ProjectDetail.model_validate(response.json())

    def get_project_for_scheduling(self, project_id: str) -> SchedulingProjectDetail:
        response = self.http.get(f"/projects/{project_id}")
        assert response.status_code == 200, response.text
        return validate_scheduling_project_response(
            response.json(), response.headers, project_id=project_id,
        )

    def export_project(self, project_id: str) -> str:
        response = self.http.get(f"/projects/{project_id}/export?format=yaml")
        assert response.status_code == 200, response.text
        return response.text

    def claim_step(
        self, project_id: str, step_id: str, worker: str, idempotency_key: str,
    ) -> ApiResult:
        self.claimed_step_ids.append(step_id)
        response = self.http.post(
            f"/projects/{project_id}/steps/{step_id}/claim",
            headers={"Idempotency-Key": idempotency_key},
            json={"worker": worker},
        )
        return ApiResult(
            response.status_code,
            response.json() if response.content else None,
            response.text,
            response.headers,
        )


class _CaptureExecutor:
    def __init__(self):
        self.calls: list[tuple[tuple, dict]] = []

    def submit(self, *args, **kwargs) -> Future:
        self.calls.append((args, kwargs))
        return Future()


def _scheduler_poll(
    http: TestClient,
    summaries: list[ProjectSummary] | None = None,
) -> tuple[DispatcherLoop, _SchedulerHttpClient, _CaptureExecutor]:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    scheduler_client = _SchedulerHttpClient(http)
    executor = _CaptureExecutor()
    loop.client = scheduler_client
    loop.executor = executor
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    loop.futures = {}
    loop.runtime_project_ids = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.decision_recovery = None
    loop.step_recovery = None
    loop._log_state = {}
    loop._cleanup_pending = set()
    loop._inactive_cleanup_done = {}
    loop.project_cursor = 0
    summaries = summaries if summaries is not None else scheduler_client.list_projects()
    loop._refresh_runtime_projects(summaries)
    loop._dispatch_available(summaries)
    return loop, scheduler_client, executor


def test_exact_decision_state_reports_current_then_terminal_without_owning_state(client) -> None:
    project_id = _create_project(client, title="state authority")
    claim = _claim(client, project_id, key="state-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/state"

    current = client.get(path, headers=_identity_headers(claim))
    assert current.status_code == 200, current.text
    assert current.json() == {
        "project_id": project_id,
        "execution_id": execution_id,
        "owner_actor": "service:dispatcher",
        "project_epoch": int(claim.headers["X-Rabbit-Project-Epoch"]),
        "generation": int(claim.headers["X-Rabbit-Generation"]),
        "status": "claimed",
        "reason": None,
        "lease_expires_at": claim.headers["X-Rabbit-Lease-Expires-At"],
        "current": True,
        "project_status": "active",
    }

    released = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/release",
        headers=_identity_headers(claim, key="state-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    terminal = client.get(path, headers=_identity_headers(claim))
    assert terminal.status_code == 200
    assert terminal.json()["status"] == "cancelled"
    assert terminal.json()["current"] is False


def test_exact_decision_state_atomically_materializes_elapsed_lease(client) -> None:
    project_id = _create_project(client, title="state expiry")
    claim = _claim(client, project_id, key="state-expiry-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )

    state = client.get(
        f"/projects/{project_id}/decisions/{execution_id}/state",
        headers=_identity_headers(claim),
    )

    assert state.status_code == 200, state.text
    assert state.json()["status"] == "expired"
    assert state.json()["current"] is False
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        project = conn.execute(
            "SELECT decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'decision.expired'",
            (project_id, execution_id),
        ).fetchone()[0]
    assert tuple(execution) == ("expired", "lease_expired")
    assert project["decide_worker"] is None
    assert events == 1


def test_exact_decision_state_uses_one_clock_sample_at_lease_boundary(
    client, monkeypatch,
) -> None:
    project_id = _create_project(client, title="state one clock")
    claim = _claim(client, project_id, key="state-one-clock-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    lease = "2030-01-01T00:00:01Z"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = ? WHERE execution_id = ?",
            (lease, execution_id),
        )

    clock_values = iter(["2030-01-01T00:00:00Z", "2030-01-01T00:00:02Z"])
    clock_calls = 0
    expiry_samples = []

    def clock():
        nonlocal clock_calls
        clock_calls += 1
        return next(clock_values)

    def observe_expiry(conn, project_id=None, *, execution_id=None, now=None):
        expiry_samples.append(now)
        return 0

    monkeypatch.setattr(automation, "utcnow", clock)
    monkeypatch.setattr(automation, "expire_decision_executions", observe_expiry)

    state = client.get(
        f"/projects/{project_id}/decisions/{execution_id}/state",
        headers=_identity_headers(claim),
    )

    assert state.status_code == 200, state.text
    assert state.json()["status"] == "claimed"
    assert state.json()["current"] is True
    assert clock_calls == 1
    assert expiry_samples == ["2030-01-01T00:00:00Z"]


def test_claim_persists_exact_non_ascii_snapshot_hash_identity_and_claim_event(client) -> None:
    project_id = _create_project(client)
    claim = _claim(client, project_id)

    assert claim.status_code == 200, claim.text
    required = {
        "X-Rabbit-Execution-Id",
        "X-Rabbit-Project-Epoch",
        "X-Rabbit-Generation",
        "X-Rabbit-Lease-Expires-At",
        "X-Rabbit-Knowledge-Revision",
        "X-Rabbit-Planning-Revision",
        "X-Rabbit-Event-Seq",
        "X-Rabbit-Snapshot-SHA256",
        "X-Rabbit-Receipt-Replayed",
    }
    assert {name.lower() for name in required} <= set(claim.headers)
    assert claim.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert claim.json()["id"] == project_id
    assert claim.json()["decide"]["worker"] == "planner"

    snapshot = _snapshot(client, project_id, claim)
    assert snapshot.status_code == 200, snapshot.text
    assert snapshot.headers["content-type"] == "application/json"
    assert b"\xe5\x86\xb3\xe7\xad\x96" in snapshot.content
    assert b"cafe" not in snapshot.content
    assert hashlib.sha256(snapshot.content).hexdigest() == claim.headers[
        "X-Rabbit-Snapshot-SHA256"
    ]
    parsed = json.loads(snapshot.content)
    assert parsed["project"]["decide"] is None
    assert parsed["project"]["title"] == "决策 café"

    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        event = conn.execute(
            "SELECT * FROM events WHERE project_id = ? AND type = 'decision.claimed'",
            (project_id,),
        ).fetchone()
        project = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
    assert execution["kind"] == "decide"
    assert execution["owner_actor"] == "service:dispatcher"
    assert execution["status"] == "claimed"
    assert execution["input_snapshot_json"].encode() == snapshot.content
    assert execution["input_snapshot_sha256"] == hashlib.sha256(snapshot.content).hexdigest()
    assert tuple(
        execution[name]
        for name in (
            "project_epoch",
            "generation",
            "input_knowledge_revision",
            "input_planning_revision",
            "input_event_seq",
        )
    ) == (0, 1, 0, 0, 1)
    assert execution["lease_expires_at"] == claim.headers["X-Rabbit-Lease-Expires-At"]
    assert event["event_seq"] == execution["input_event_seq"] == project["event_seq"] == 1
    assert json.loads(event["payload_json"])["input_event_seq"] == 1


def test_snapshot_is_immutable_and_claim_replay_survives_graph_and_terminal_changes(client) -> None:
    project_id = _create_project(client, title="immutable")
    claim = _claim(client, project_id, "stable-claim")
    original_snapshot = _snapshot(client, project_id, claim).content
    original_body = claim.json()
    original_headers = {
        name: claim.headers[name]
        for name in (
            "X-Rabbit-Execution-Id",
            "X-Rabbit-Project-Epoch",
            "X-Rabbit-Generation",
            "X-Rabbit-Lease-Expires-At",
            "X-Rabbit-Knowledge-Revision",
            "X-Rabbit-Planning-Revision",
            "X-Rabbit-Event-Seq",
            "X-Rabbit-Snapshot-SHA256",
        )
    }
    heartbeat = client.post(
        f"/projects/{project_id}/decisions/{claim.headers['X-Rabbit-Execution-Id']}/heartbeat",
        headers=_identity_headers(claim, key="stable-heartbeat"),
        json={"worker": "planner"},
    )
    assert heartbeat.status_code == 200

    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f-later', ?, 'later fact', 'observation', ?)",
            (project_id, utcnow()),
        )
        conn.execute(
            "UPDATE projects SET knowledge_revision = knowledge_revision + 1, "
            "status = 'stopped', project_epoch = project_epoch + 1 WHERE id = ?",
            (project_id,),
        )
        conn.execute(
            "UPDATE executions SET status = 'cancelled', finished_at = ?, revoked_at = ? "
            "WHERE execution_id = ?",
            (utcnow(), utcnow(), claim.headers["X-Rabbit-Execution-Id"]),
        )

    snapshot = _snapshot(client, project_id, claim)
    replay = _claim(client, project_id, "stable-claim")
    assert snapshot.status_code == 200
    assert snapshot.content == original_snapshot
    assert b"later fact" not in snapshot.content
    assert replay.status_code == 200, replay.text
    assert replay.json() == original_body
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert {name: replay.headers[name] for name in original_headers} == original_headers


def test_claim_key_conflict_active_conflict_and_concurrent_claim_have_one_winner(client) -> None:
    project_id = _create_project(client, title="conflicts")
    first = _claim(client, project_id, "one-key")
    changed = _claim(client, project_id, "one-key", trigger="different")
    active = _claim(client, project_id, "other-key")
    assert first.status_code == 200
    assert changed.status_code == active.status_code == 409
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND kind = 'decide'",
            (project_id,),
        ).fetchone()[0] == 1

    second_project = _create_project(client, title="concurrent")
    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(
            pool.map(
                lambda key: _claim(client, second_project, key),
                ("concurrent-a", "concurrent-b"),
            )
        )
    assert sorted(response.status_code for response in responses) == [200, 409]
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? "
            "AND kind = 'decide' AND status IN ('claimed', 'running')",
            (second_project,),
        ).fetchone()[0] == 1


def test_snapshot_rejects_wrong_identity_project_and_actor(client) -> None:
    project_id = _create_project(client, title="snapshot-fence")
    other_project = _create_project(client, title="snapshot-other")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/snapshot"
    headers = _identity_headers(claim)

    wrong_epoch = client.get(path, headers=headers | {"X-Rabbit-Project-Epoch": "1"})
    wrong_generation = client.get(path, headers=headers | {"X-Rabbit-Generation": "2"})
    wrong_header = client.get(
        path,
        headers=headers | {"X-Rabbit-Execution-Id": "00000000-0000-4000-8000-000000000001"},
    )
    wrong_project = client.get(
        f"/projects/{other_project}/decisions/{execution_id}/snapshot", headers=headers
    )
    assert {response.status_code for response in (
        wrong_epoch, wrong_generation, wrong_header, wrong_project
    )} == {409}

    def other_actor(request: Request) -> None:
        request.state.auth_kind = "internal"
        request.state.actor_id = "service:other-host"

    actor_app = FastAPI()
    actor_app.include_router(automation_router.router, dependencies=[Depends(other_actor)])
    wrong_actor = TestClient(actor_app).get(path, headers=headers)
    assert wrong_actor.status_code == 409


def test_automation_requires_internal_host_authority(client) -> None:
    project_id = _create_project(client, title="host-only")

    def session_actor(request: Request) -> None:
        request.state.auth_kind = "session"
        request.state.actor_id = "user:test"

    actor_app = FastAPI()
    actor_app.include_router(automation_router.router, dependencies=[Depends(session_actor)])
    response = TestClient(actor_app).post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "session-claim"},
        json={"worker": "planner", "trigger": "initial"},
    )
    assert response.status_code == 403


def test_heartbeat_replay_does_not_extend_twice(client) -> None:
    project_id = _create_project(client, title="heartbeat")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"
    headers = _identity_headers(claim, key="heartbeat-key")

    first = client.post(path, headers=headers, json={"worker": "planner"})
    with db.get_conn() as conn:
        first_row = conn.execute(
            "SELECT status, started_at, lease_expires_at FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
    replay = client.post(path, headers=headers, json={"worker": "planner"})
    with db.get_conn() as conn:
        replay_row = conn.execute(
            "SELECT status, started_at, lease_expires_at FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
    assert first.status_code == replay.status_code == 200
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert tuple(first_row) == tuple(replay_row)
    assert first_row["status"] == "running"
    assert first.headers["X-Rabbit-Lease-Expires-At"] == first_row["lease_expires_at"]


def test_release_replay_terminalizes_and_records_event_once(client) -> None:
    project_id = _create_project(client, title="release")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    headers = _identity_headers(claim, key="release-key")

    first = client.post(path, headers=headers, json={"worker": "planner"})
    replay = client.post(path, headers=headers, json={"worker": "planner"})
    assert first.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == first.json()
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        project = conn.execute(
            "SELECT decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? AND type = 'decision.released'",
            (execution_id,),
        ).fetchone()[0]
    assert tuple(execution) == ("cancelled", "dispatcher_release")
    assert project["decide_worker"] is None
    assert event_count == 1
    assert first.headers["X-Rabbit-Event-Seq"] == claim.headers["X-Rabbit-Event-Seq"]


def test_expiry_fences_execution_without_clearing_successor_display(client) -> None:
    project_id = _create_project(client, title="expiry")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )
        conn.execute(
            "UPDATE projects SET decide_generation = 2, decide_worker = 'successor', "
            "decide_trigger = 'later', decide_started_at = ?, decide_last_heartbeat_at = ? "
            "WHERE id = ?",
            (utcnow(), utcnow(), project_id),
        )
        assert expire_decision_executions(conn, project_id) == 1
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        project = conn.execute(
            "SELECT decide_generation, decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? AND type = 'decision.expired'",
            (execution_id,),
        ).fetchone()[0]
    assert tuple(execution) == ("expired", "lease_expired")
    assert tuple(project) == (2, "successor")
    assert events == 1


@pytest.mark.parametrize("failure_point", ["event", "receipt"])
def test_claim_injected_failure_rolls_back_all_claim_state(client, monkeypatch, failure_point) -> None:
    project_id = _create_project(client, title=f"rollback-{failure_point}")
    if failure_point == "event":
        def fail_event(*args, **kwargs):
            raise RuntimeError("injected event failure")
        monkeypatch.setattr(automation, "_record_decision_event", fail_event)
    else:
        def fail_receipt(*args, **kwargs):
            raise RuntimeError("injected receipt failure")
        monkeypatch.setattr(automation, "record_receipt", fail_receipt)

    with pytest.raises(RuntimeError, match=f"injected {failure_point} failure"):
        _claim(client, project_id, f"rollback-{failure_point}")

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT decide_generation, decide_worker, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND kind = 'decide'",
            (project_id,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'decision.claimed'",
            (project_id,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE project_id = ? AND path LIKE '%/decisions/claim'",
            (project_id,),
        ).fetchone()[0] == 0
    assert tuple(project) == (0, None, 0)


def test_compatibility_routes_remain_available_but_cannot_overlap_automation(client) -> None:
    compatibility_project = _create_project(client, title="compatibility")
    legacy = client.post(
        f"/projects/{compatibility_project}/decide/claim",
        json={"worker": "legacy", "trigger": "initial"},
    )
    alias_release = client.post(
        f"/projects/{compatibility_project}/reason/release", json={"worker": "legacy"}
    )
    assert legacy.status_code == alias_release.status_code == 200

    project_id = _create_project(client, title="no-overlap")
    claim = _claim(client, project_id)
    for route in ("decide/claim", "reason/claim"):
        response = client.post(
            f"/projects/{project_id}/{route}",
            json={"worker": "planner", "trigger": "same-worker"},
        )
        assert response.status_code == 409
    assert claim.status_code == 200


def test_r1_migration_checksum_is_unchanged() -> None:
    assert db.R1_SCHEMA_VERSION == 1
    assert db.R1_MIGRATION_CHECKSUM == (
        "da05d92a4f2c35b101f71ee0696029f884ccc6fe5b99372580f7a45fbd672f6a"
    )


def test_openapi_declares_automation_identity_and_idempotency_headers(client) -> None:
    schema = app.openapi()["paths"]
    claim_parameters = schema["/projects/{project_id}/decisions/claim"]["post"]["parameters"]
    assert {item["name"] for item in claim_parameters} >= {"Idempotency-Key"}

    project_id = _create_project(client, title="header-bounds")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    for suffix, method in (
        ("snapshot", "get"),
        ("heartbeat", "post"),
        ("apply", "post"),
        ("release", "post"),
    ):
        operation = schema[
            f"/projects/{{project_id}}/decisions/{{execution_id}}/{suffix}"
        ][method]
        parameters = {
            item["name"]: item for item in operation["parameters"] if item["in"] == "header"
        }
        assert {
            "X-Rabbit-Execution-Id",
            "X-Rabbit-Project-Epoch",
            "X-Rabbit-Generation",
        } <= set(parameters)
        assert parameters["X-Rabbit-Project-Epoch"]["schema"]["maximum"] == 2**63 - 1
        assert parameters["X-Rabbit-Generation"]["schema"]["maximum"] == 2**63 - 1
        if method == "post":
            assert "Idempotency-Key" in parameters
        assert "X-Rabbit-Lease-Expires-At" not in parameters

        path = f"/projects/{project_id}/decisions/{execution_id}/{suffix}"
        for header_name in ("X-Rabbit-Project-Epoch", "X-Rabbit-Generation"):
            headers = _identity_headers(claim, key=f"bound-{suffix}-{header_name}") | {
                header_name: str(2**63)
            }
            response = client.request(
                method.upper(),
                path,
                headers=headers,
                json={"worker": "planner"} if method == "post" else None,
            )
            assert response.status_code == 422


def test_project_detail_snapshot_order_is_total_under_reversed_scans(client) -> None:
    project_id = _create_project(client, title="canonical-order")
    with db.get_conn() as conn:
        created_at = conn.execute(
            "SELECT created_at FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, ?, ?, 'observation', ?)",
            [("f010", project_id, "ten", created_at), ("f002", project_id, "two", created_at)],
        )
        conn.executemany(
            "INSERT INTO steps (id, project_id, description, priority, creator, created_at) "
            "VALUES (?, ?, ?, 7, 'planner', ?)",
            [("s010", project_id, "ten", created_at), ("s002", project_id, "two", created_at)],
        )
        conn.executemany(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, ?)",
            [("s002", project_id, "f010"), ("s002", project_id, "origin")],
        )
        conn.execute(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at) "
            "VALUES ('g010', ?, 'tied', 'active', 0, ?)",
            (project_id, created_at),
        )
        conn.executemany(
            "INSERT INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, ?)",
            [("g010", project_id, "f010"), ("g010", project_id, "origin")],
        )
        conn.executemany(
            "INSERT INTO findings (id, project_id, title, description, created_at) "
            "VALUES (?, ?, ?, 'same', ?)",
            [("v010", project_id, "ten", created_at), ("v002", project_id, "two", created_at)],
        )
        conn.executemany(
            "INSERT INTO hints (id, project_id, content, creator, created_at) VALUES (?, ?, ?, 'op', ?)",
            [("h010", project_id, "ten", created_at), ("h002", project_id, "two", created_at)],
        )
        project = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        conn.execute("PRAGMA reverse_unordered_selects = OFF")
        forward, forward_hash, detail = automation.build_decision_snapshot(conn, project)
        conn.execute("PRAGMA reverse_unordered_selects = ON")
        reversed_bytes, reversed_hash, reversed_detail = automation.build_decision_snapshot(conn, project)

    assert forward == reversed_bytes
    assert forward_hash == reversed_hash == hashlib.sha256(forward).hexdigest()
    assert detail == reversed_detail
    assert [fact.id for fact in detail.facts] == ["origin", "f002", "f010"]
    assert [step.id for step in detail.steps] == ["s002", "s010"]
    assert [goal.id for goal in detail.goals] == ["g001", "g010"]
    assert [finding.id for finding in detail.findings] == ["v002", "v010"]
    assert [hint.id for hint in detail.hints] == ["h001", "h002", "h010"]
    assert detail.steps[0].from_ == ["f010", "origin"]
    assert detail.goals[1].from_ == ["f010", "origin"]

    ordinary = client.get(f"/projects/{project_id}")
    claim = _claim(client, project_id, "ordered-claim")
    snapshot = _snapshot(client, project_id, claim)
    assert ordinary.status_code == claim.status_code == snapshot.status_code == 200
    assert snapshot.content == automation.canonical_json_bytes(ordinary.json())


def test_claim_event_commits_request_key_lease_and_inputs_and_historical_lease(client, monkeypatch) -> None:
    times = iter(
        [
            ("2026-01-01T00:00:00Z", "2026-01-01T00:00:15Z"),
            ("2026-01-01T00:00:05Z", "2026-01-01T00:00:20Z"),
        ]
    )
    monkeypatch.setattr(automation, "_now_and_expiry", lambda _timeout: next(times))
    project_id = _create_project(client, title="claim-commitment")
    key = "secret-submission-key"
    claim = _claim(client, project_id, key)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    heartbeat = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/heartbeat",
        headers=_identity_headers(claim, key="later-heartbeat"),
        json={"worker": "planner"},
    )
    replay = _claim(client, project_id, key)
    assert heartbeat.status_code == replay.status_code == 200
    assert heartbeat.headers["X-Rabbit-Lease-Expires-At"] == "2026-01-01T00:00:20Z"
    assert replay.headers["X-Rabbit-Lease-Expires-At"] == "2026-01-01T00:00:15Z"

    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT payload_json FROM events WHERE execution_id = ? AND type = 'decision.claimed'",
            (execution_id,),
        ).fetchone()
        receipt = conn.execute(
            "SELECT request_hash FROM receipts WHERE submission_key = ?", (key,)
        ).fetchone()
    payload = json.loads(event["payload_json"])
    assert payload == {
        "request_hash": receipt["request_hash"],
        "submission_key_sha256": hashlib.sha256(key.encode()).hexdigest(),
        "lease_expires_at": "2026-01-01T00:00:15Z",
        "worker": "planner",
        "trigger": "graph_changed",
        "input_knowledge_revision": 0,
        "input_planning_revision": 0,
        "input_event_seq": 1,
        "snapshot_sha256": claim.headers["X-Rabbit-Snapshot-SHA256"],
    }
    assert key not in event["payload_json"]


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("method", "PUT"),
        ("path", "/wrong"),
        ("response_meta_json", json.dumps({
            "execution_id": "00000000-0000-4000-8000-000000000001",
            "project_epoch": 0,
            "generation": 1,
            "lease_expires_at": "2026-01-01T00:00:15Z",
            "knowledge_revision": 0,
            "planning_revision": 0,
            "event_seq": 1,
            "snapshot_sha256": "0" * 64,
        })),
        ("response_meta_json", "not-json"),
    ],
)
def test_heartbeat_replay_rejects_corrupt_envelope_or_swapped_metadata(client, column, value) -> None:
    project_id = _create_project(client, title=f"corrupt-{column}-{hashlib.sha256(str(value).encode()).hexdigest()[:8]}")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"
    headers = _identity_headers(claim, key="corrupt-heartbeat")
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            f"UPDATE receipts SET {column} = ? WHERE project_id = ? AND submission_key = 'corrupt-heartbeat'",
            (value, project_id),
        )
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 409


@pytest.mark.parametrize("corruption", ["id", "epoch", "status", "display", "lease"])
def test_claim_replay_rejects_corrupt_body_or_original_lease(client, corruption) -> None:
    project_id = _create_project(client, title=f"claim-corrupt-{corruption}")
    claim = _claim(client, project_id, "claim-corrupt")
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = 'claim-corrupt'",
            (project_id,),
        ).fetchone()
        body = json.loads(receipt["response_body_json"])
        metadata = json.loads(receipt["response_meta_json"])
        if corruption == "id":
            body["id"] = "proj_other"
        elif corruption == "epoch":
            body["project_epoch"] = 99
        elif corruption == "status":
            body["status"] = "completed"
        elif corruption == "display":
            body["decide"]["worker"] = "other"
        else:
            metadata["lease_expires_at"] = "not-a-timestamp"
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = 'claim-corrupt'",
            (json.dumps(body), json.dumps(metadata), project_id),
        )
    assert _claim(client, project_id, "claim-corrupt").status_code == 409


def test_claim_replay_rejects_receipt_rebinding_to_successor_execution(client) -> None:
    project_id = _create_project(client, title="claim-rebinding")
    first = _claim(client, project_id, "first-claim")
    first_execution = first.headers["X-Rabbit-Execution-Id"]
    assert client.post(
        f"/projects/{project_id}/decisions/{first_execution}/release",
        headers=_identity_headers(first, key="first-release"),
        json={"worker": "planner"},
    ).status_code == 200
    second = _claim(client, project_id, "second-claim")
    second_execution = second.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        second_receipt = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = 'second-claim'",
            (project_id,),
        ).fetchone()
        conn.execute(
            "UPDATE receipts SET execution_id = ?, response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = 'first-claim'",
            (
                second_execution,
                second_receipt["response_body_json"],
                second_receipt["response_meta_json"],
                project_id,
            ),
        )
    assert _claim(client, project_id, "first-claim").status_code == 409


def test_release_replay_rejects_well_formed_wrong_original_lease(client) -> None:
    project_id = _create_project(client, title="release-corrupt-lease")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    headers = _identity_headers(claim, key="release-lease")
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 200
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE project_id = ? "
            "AND submission_key = 'release-lease'",
            (project_id,),
        ).fetchone()
        metadata = json.loads(receipt["response_meta_json"])
        metadata["lease_expires_at"] = "2099-01-01T00:00:00Z"
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? "
            "AND submission_key = 'release-lease'",
            (json.dumps(metadata), project_id),
        )
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 409


def test_release_replay_rejects_different_cancel_reason(client) -> None:
    project_id = _create_project(client, title="release-corrupt-reason")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    headers = _identity_headers(claim, key="release-reason")
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET reason = 'project_stopped' WHERE execution_id = ?",
            (execution_id,),
        )
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 409


@pytest.mark.parametrize("completion_route", ["goal", "compatibility"])
def test_completion_terminalizes_decision_and_allows_immediate_reclaim_after_reopen(
    client, completion_route
) -> None:
    project_id = _create_project(client, title=f"complete-{completion_route}")
    old_claim = _claim(client, project_id, "old-claim")
    old_execution = old_claim.headers["X-Rabbit-Execution-Id"]
    old_snapshot = _snapshot(client, project_id, old_claim).content
    if completion_route == "goal":
        goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
        completed = client.post(
            f"/projects/{project_id}/goals/{goal_id}/complete",
            json={"from": ["origin"], "description": "done", "worker": "planner"},
        )
    else:
        completed = client.post(
            f"/projects/{project_id}/complete",
            json={"from": ["origin"], "description": "done", "worker": "planner"},
        )
    assert completed.status_code == 200, completed.text
    reopened = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "more", "creator": "operator"},
    )
    assert reopened.status_code == 200, reopened.text
    successor = _claim(client, project_id, "successor-claim")
    assert successor.status_code == 200, successor.text
    assert successor.headers["X-Rabbit-Execution-Id"] != old_execution

    old_heartbeat = client.post(
        f"/projects/{project_id}/decisions/{old_execution}/heartbeat",
        headers=_identity_headers(old_claim, key="old-heartbeat"),
        json={"worker": "planner"},
    )
    old_release = client.post(
        f"/projects/{project_id}/decisions/{old_execution}/release",
        headers=_identity_headers(old_claim, key="old-release"),
        json={"worker": "planner"},
    )
    assert old_heartbeat.status_code == old_release.status_code == 409
    assert _claim(client, project_id, "old-claim").status_code == 200
    assert _snapshot(client, project_id, old_claim).content == old_snapshot
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (old_execution,)
        ).fetchone()
        events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? AND type = 'decision.cancelled' "
            "AND payload_json = ?",
            (old_execution, '{"reason":"project_completed"}'),
        ).fetchone()[0]
    assert tuple(execution) == ("cancelled", "project_completed")
    assert events == 1


def test_real_stop_stale_release_and_successor_claim_preserve_successor(client) -> None:
    project_id = _create_project(client, title="stop-successor")
    old_claim = _claim(client, project_id, "stop-old")
    old_execution = old_claim.headers["X-Rabbit-Execution-Id"]
    stopped = client.put(
        f"/projects/{project_id}/status",
        headers={"Idempotency-Key": "actual-stop", "X-Rabbit-Expected-Project-Epoch": "0"},
        json={"status": "stopped"},
    )
    assert stopped.status_code == 200
    cleanup = client.post(
        f"/projects/{project_id}/executions/{old_execution}/events",
        headers=_identity_headers(old_claim, key="observed-cleanup"),
        json={
            "runtime_seq": 1,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": "host-supervisor",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "observed stopped",
            },
        },
    )
    assert cleanup.status_code == 200, cleanup.text
    resumed = client.put(
        f"/projects/{project_id}/status",
        headers={"Idempotency-Key": "actual-resume", "X-Rabbit-Expected-Project-Epoch": "1"},
        json={"status": "active"},
    )
    assert resumed.status_code == 200, resumed.text
    successor = _claim(client, project_id, "stop-successor")
    assert successor.status_code == 200, successor.text
    stale_release = client.post(
        f"/projects/{project_id}/decisions/{old_execution}/release",
        headers=_identity_headers(old_claim, key="stale-old-release"),
        json={"worker": "planner"},
    )
    assert stale_release.status_code == 409
    current = client.get(f"/projects/{project_id}").json()["project"]["decide"]
    assert current["worker"] == "planner"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (successor.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == "claimed"


def test_apply_mixed_delta_is_one_atomic_planning_commit_and_exact_replay(client) -> None:
    project_id = _create_project(client, title="mixed-plan")
    detail = client.get(f"/projects/{project_id}").json()
    root_goal = detail["goals"][0]["id"]
    first = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "first", "goal_id": root_goal, "priority": 1, "creator": "operator"},
    ).json()
    second = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "second", "goal_id": root_goal, "priority": 2, "creator": "operator"},
    ).json()
    disposable = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "disposable", "parent_goal_id": root_goal, "priority": 0, "creator": "operator"},
    ).json()
    with db.get_conn() as conn:
        goal_event_count_before_apply = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type IN ('goal.created', 'goal.updated')",
            (project_id,),
        ).fetchone()[0]
    claim = _claim(client, project_id, "mixed-claim")
    input_p = int(claim.headers["X-Rabbit-Planning-Revision"])
    response = _apply(
        client,
        project_id,
        claim,
        {
            "steps": [{
                "client_key": "new-step",
                "from": ["origin"],
                "description": "new work",
                "goal_id": root_goal,
                "priority": 7,
            }],
            "step_updates": [
                {"id": first["id"], "priority": 9},
                {"id": second["id"], "action": "abandon"},
            ],
            "sub_goals": [
                {
                    "action": "create",
                    "client_key": "new-goal",
                    "description": "new condition",
                    "parent_goal_id": root_goal,
                    "priority": 3,
                },
                {"action": "delete", "id": disposable["id"]},
            ],
        },
        "mixed-apply",
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["outcome"] == "planned"
    assert body["planning_revision"] == input_p + 1
    assert body["created_steps"] == {"new-step": body["created_steps"]["new-step"]}
    assert body["created_goals"] == {"new-goal": body["created_goals"]["new-goal"]}
    assert body["acknowledged_knowledge_revision"] == int(claim.headers["X-Rabbit-Knowledge-Revision"])
    assert body["acknowledged_decision_event_seq"] == int(claim.headers["X-Rabbit-Event-Seq"])

    replay = _apply(client, project_id, claim, {
        "steps": [{"client_key": "new-step", "from": ["origin"], "description": "new work", "goal_id": root_goal, "priority": 7}],
        "step_updates": [{"id": first["id"], "priority": 9}, {"id": second["id"], "action": "abandon"}],
        "sub_goals": [
            {"action": "create", "client_key": "new-goal", "description": "new condition", "parent_goal_id": root_goal, "priority": 3},
            {"action": "delete", "id": disposable["id"]},
        ],
    }, "mixed-apply")
    assert replay.status_code == 200
    assert replay.json() == body
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    with db.get_conn() as conn:
        first_row = conn.execute("SELECT priority FROM steps WHERE id = ? AND project_id = ?", (first["id"], project_id)).fetchone()
        second_row = conn.execute("SELECT abandoned FROM steps WHERE id = ? AND project_id = ?", (second["id"], project_id)).fetchone()
        execution = conn.execute("SELECT status, outcome, reason FROM executions WHERE execution_id = ?", (body["execution_id"],)).fetchone()
        applied = conn.execute("SELECT COUNT(*) FROM events WHERE execution_id = ? AND type = 'decision.applied'", (body["execution_id"],)).fetchone()[0]
        goal_event_count_after_apply = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type IN ('goal.created', 'goal.updated')",
            (project_id,),
        ).fetchone()[0]
        receipts = conn.execute("SELECT COUNT(*) FROM receipts WHERE execution_id = ? AND path LIKE '%/apply'", (body["execution_id"],)).fetchone()[0]
        counters = dict(conn.execute("SELECT kind, value FROM scoped_counters WHERE project_id = ?", (project_id,)).fetchall())
        assert conn.execute("SELECT 1 FROM goals WHERE id = ? AND project_id = ?", (disposable["id"], project_id)).fetchone() is None
    assert first_row["priority"] == 9
    assert second_row["abandoned"] == 1
    assert tuple(execution) == ("succeeded", "planned", "decision.applied")
    assert applied == receipts == 1
    assert goal_event_count_after_apply == goal_event_count_before_apply
    assert counters["step"] == 3 and counters["goal"] == 3
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["decision_event_pending"] is False


@pytest.mark.parametrize("failure_point", ["event", "receipt"])
def test_apply_failure_after_counter_and_writes_rolls_back_everything(client, monkeypatch, failure_point) -> None:
    project_id = _create_project(client, title=f"apply-rollback-{failure_point}")
    claim = _claim(client, project_id)
    before = {}
    with db.get_conn() as conn:
        before["project"] = tuple(conn.execute(
            "SELECT planning_revision, event_seq, acknowledged_knowledge_revision, acknowledged_decision_event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
        before["step_counter"] = conn.execute(
            "SELECT value FROM scoped_counters WHERE project_id = ? AND kind = 'step'", (project_id,)
        ).fetchone()

    def fail(*args, **kwargs):
        raise RuntimeError(f"injected apply {failure_point} failure")

    monkeypatch.setattr(
        automation,
        "_record_decision_event" if failure_point == "event" else "record_receipt",
        fail,
    )
    with pytest.raises(RuntimeError, match=f"injected apply {failure_point} failure"):
        _apply(client, project_id, claim, {
            "steps": [{"client_key": "rolled-back", "from": ["origin"], "description": "rollback", "priority": 0}]
        })

    with db.get_conn() as conn:
        after_project = tuple(conn.execute(
            "SELECT planning_revision, event_seq, acknowledged_knowledge_revision, acknowledged_decision_event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
        after_counter = conn.execute(
            "SELECT value FROM scoped_counters WHERE project_id = ? AND kind = 'step'", (project_id,)
        ).fetchone()
        execution = conn.execute("SELECT status, outcome, reason FROM executions WHERE execution_id = ?", (claim.headers["X-Rabbit-Execution-Id"],)).fetchone()
        step = conn.execute("SELECT 1 FROM steps WHERE project_id = ?", (project_id,)).fetchone()
        receipt = conn.execute("SELECT 1 FROM receipts WHERE project_id = ? AND path LIKE '%/apply'", (project_id,)).fetchone()
    assert after_project == before["project"]
    assert after_counter == before["step_counter"]
    assert tuple(execution) == ("claimed", None, None)
    assert step is receipt is None


@pytest.mark.parametrize("advance", ["knowledge", "event"])
def test_apply_accepts_knowledge_or_event_advance_and_acknowledges_only_input(client, advance) -> None:
    project_id = _create_project(client, title=f"advance-{advance}")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "existing", "priority": 0, "creator": "operator"},
    ).json()
    claim = _claim(client, project_id)
    input_k = int(claim.headers["X-Rabbit-Knowledge-Revision"])
    input_e = int(claim.headers["X-Rabbit-Event-Seq"])
    with db.get_conn() as conn:
        if advance == "knowledge":
            conn.execute(
                "INSERT INTO facts (id, project_id, description, kind, created_at) VALUES ('f-later', ?, 'later', 'observation', ?)",
                (project_id, utcnow()),
            )
            conn.execute("UPDATE projects SET knowledge_revision = knowledge_revision + 1 WHERE id = ?", (project_id,))
        else:
            current_e = conn.execute("SELECT event_seq FROM projects WHERE id = ?", (project_id,)).fetchone()[0] + 1
            conn.execute("UPDATE projects SET event_seq = ? WHERE id = ?", (current_e, project_id))
            conn.execute(
                "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, payload_json) VALUES (?, ?, 'step.finished', 'test', ?, '{}')",
                (project_id, current_e, utcnow()),
            )
    response = _apply(client, project_id, claim, {"step_updates": [{"id": step["id"], "priority": 1}]})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["acknowledged_knowledge_revision"] == input_k
    assert body["acknowledged_decision_event_seq"] == input_e
    if advance == "knowledge":
        assert body["knowledge_revision"] == input_k + 1
    else:
        summary = client.get("/projects").json()[0]
        assert summary["decision_event_pending"] is True
    assert client.get("/projects").json()[0]["event_seq"] == body["event_seq"]


def test_apply_rejects_later_snapshot_refs_and_stale_planning_or_epoch_without_partial_write(client) -> None:
    project_id = _create_project(client, title="snapshot-only")
    claim = _claim(client, project_id, "snapshot-only-claim")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) VALUES ('f-later', ?, 'later', 'observation', ?)",
            (project_id, utcnow()),
        )
        conn.execute(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at) "
            "VALUES ('g-later', ?, 'later goal', 'active', 0, ?)",
            (project_id, utcnow()),
        )
        conn.execute(
            "INSERT INTO steps (id, project_id, description, priority, creator, created_at) "
            "VALUES ('s-later', ?, 'later step', 0, 'test', ?)",
            (project_id, utcnow()),
        )
        conn.execute("UPDATE projects SET knowledge_revision = knowledge_revision + 1 WHERE id = ?", (project_id,))
    later_fact = _apply(client, project_id, claim, {
        "steps": [{"client_key": "later", "from": ["f-later"], "description": "not allowed", "priority": 0}]
    }, "later-fact")
    later_goal = _apply(client, project_id, claim, {
        "steps": [{"client_key": "later", "from": ["origin"], "description": "not allowed", "goal_id": "g-later", "priority": 0}]
    }, "later-goal")
    later_step = _apply(client, project_id, claim, {
        "step_updates": [{"id": "s-later", "priority": 1}]
    }, "later-step")
    assert {later_fact.status_code, later_goal.status_code, later_step.status_code} == {409}

    changed = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "operator changed P", "priority": 0, "creator": "operator"},
    )
    assert changed.status_code == 201
    stale_p = _apply(client, project_id, claim, {"no_op": {"kind": "terminal_limitation", "code": "blocked", "description": "cannot continue"}}, "stale-p")
    assert stale_p.status_code == 409
    with db.get_conn() as conn:
        execution = conn.execute("SELECT status FROM executions WHERE execution_id = ?", (claim.headers["X-Rabbit-Execution-Id"],)).fetchone()[0]
        receipt_count = conn.execute("SELECT COUNT(*) FROM receipts WHERE project_id = ? AND path LIKE '%/apply'", (project_id,)).fetchone()[0]
    assert execution == "claimed" and receipt_count == 0

    epoch_project = _create_project(client, title="stale-epoch")
    epoch_claim = _claim(client, epoch_project)
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET project_epoch = project_epoch + 1 WHERE id = ?", (epoch_project,))
    stale_epoch = _apply(client, epoch_project, epoch_claim, {"no_op": {"kind": "terminal_limitation", "code": "blocked", "description": "cannot continue"}})
    assert stale_epoch.status_code == 409

    identity_project = _create_project(client, title="stale-identity")
    identity_claim = _claim(client, identity_project)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET decide_generation = decide_generation + 1, decide_worker = 'successor' WHERE id = ?",
            (identity_project,),
        )
    stale_identity = _apply(client, identity_project, identity_claim, {
        "no_op": {"kind": "terminal_limitation", "code": "blocked", "description": "cannot continue"}
    })
    assert stale_identity.status_code == 409
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (identity_claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == "claimed"
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE project_id = ? AND path LIKE '%/apply'",
            (identity_project,),
        ).fetchone()[0] == 0


@pytest.mark.parametrize(
    "body",
    [
        {"steps": [
            {"client_key": "duplicate", "from": ["origin"], "description": "one", "priority": 0},
            {"client_key": "duplicate", "from": ["origin"], "description": "two", "priority": 0},
        ]},
        {"steps": [{"client_key": "one", "from": ["origin"], "description": "x" * (16 * 1024 + 1), "priority": 0}]},
        {"steps": [{"client_key": "one", "from": ["origin"], "description": "one", "priority": 0}], "no_op": {"kind": "work_remains"}},
        {"completion": {"goal_id": "g001", "from": ["origin"], "description": "done"}, "no_op": {"kind": "work_remains"}},
        {"step_updates": [{"id": "s001", "priority": 1, "action": "abandon"}]},
    ],
)
def test_apply_rejects_duplicate_oversize_and_mixed_shapes(client, body) -> None:
    project_id = _create_project(client, title=f"bad-shape-{hashlib.sha256(repr(body).encode()).hexdigest()[:8]}")
    claim = _claim(client, project_id)
    response = _apply(client, project_id, claim, body)
    assert response.status_code == 422


@pytest.mark.parametrize(
    ("mutation", "body"),
    [
        ("create", {"description": "operator follow-up", "creator": "operator"}),
        ("update", {"description": "operator-revised completion", "priority": 7}),
    ],
)
def test_goal_create_or_meaningful_update_after_terminal_limitation_wakes_decision(
    client: TestClient, mutation: str, body: dict,
) -> None:
    project_id = _create_project(client, title=f"goal-wakeup-{mutation}")
    goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    claim = _claim(client, project_id, f"goal-wakeup-{mutation}-claim")
    limited = _apply(client, project_id, claim, {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "operator_input_required",
            "description": "waiting for an operator Goal change",
        }
    }, f"goal-wakeup-{mutation}-limitation")
    assert limited.status_code == 200, limited.text
    before = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert before["decision_event_pending"] is False
    assert DispatcherLoop._decision_trigger(ProjectSummary.model_validate(before)) is None

    if mutation == "create":
        changed = client.post(f"/projects/{project_id}/goals", json=body)
        expected_event = "goal.created"
    else:
        changed = client.patch(f"/projects/{project_id}/goals/{goal_id}", json=body)
        expected_event = "goal.updated"
    assert changed.status_code in {200, 201}, changed.text

    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["decision_event_pending"] is True
    assert DispatcherLoop._decision_trigger(ProjectSummary.model_validate(summary)) == "event"
    with db.get_conn() as conn:
        event_types = [row[0] for row in conn.execute(
            "SELECT type FROM events WHERE project_id = ? ORDER BY event_seq", (project_id,)
        ).fetchall()]
    assert event_types[-1] == expected_event


def test_goal_noop_after_terminal_limitation_emits_nothing_and_does_not_wake_decision(
    client: TestClient,
) -> None:
    project_id = _create_project(client, title="goal-noop-no-wakeup")
    goal = client.get(f"/projects/{project_id}").json()["goals"][0]
    claim = _claim(client, project_id, "goal-noop-claim")
    limited = _apply(client, project_id, claim, {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "operator_input_required",
            "description": "waiting for a meaningful Goal change",
        }
    }, "goal-noop-limitation")
    assert limited.status_code == 200, limited.text
    with db.get_conn() as conn:
        before_events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0]

    unchanged = client.patch(
        f"/projects/{project_id}/goals/{goal['id']}",
        json={"description": goal["description"], "priority": goal["priority"]},
    )
    assert unchanged.status_code == 200, unchanged.text
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["decision_event_pending"] is False
    assert DispatcherLoop._decision_trigger(ProjectSummary.model_validate(summary)) is None
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0] == before_events


def _quarantine_execute_step(
    client: TestClient, terminal: str, *, title: str,
) -> tuple[str, dict]:
    project_id = _create_project(client, title=title)
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "uncertain effect", "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, f"{title}-decision")
    limited = _apply(client, project_id, decision, {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "execute_required",
            "description": "the existing Step must execute",
        }
    }, f"{title}-limitation")
    assert limited.status_code == 200, limited.text
    execute = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim",
        headers={"Idempotency-Key": f"{title}-claim"},
        json={"worker": "executor"},
    )
    assert execute.status_code == 200, execute.text
    if terminal == "release":
        response = client.post(
            f"/projects/{project_id}/steps/{step['id']}/release",
            headers=_identity_headers(execute, key=f"{title}-release"),
            json={"worker": "executor"},
        )
        assert response.status_code == 200, response.text
    elif terminal == "expiry":
        with db.get_conn() as conn:
            conn.execute(
                "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
                "WHERE execution_id = ?",
                (execute.headers["X-Rabbit-Execution-Id"],),
            )
    return project_id, step


@pytest.mark.parametrize("terminal", ["release", "expiry"])
def test_execute_release_or_expiry_scheduler_poll_only_warns_for_reconciliation(
    client: TestClient, terminal: str, caplog,
) -> None:
    project_id, step = _quarantine_execute_step(
        client, terminal, title=f"execute-{terminal}-reconciliation",
    )
    with db.get_conn() as conn:
        decision_count = conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND kind = 'decide'",
            (project_id,),
        ).fetchone()[0]
        fact_count = conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,),
        ).fetchone()[0]

    with caplog.at_level(logging.WARNING):
        loop, scheduler_client, executor = _scheduler_poll(client)
        loop._dispatch_available(scheduler_client.list_projects())

    summary = next(item for item in scheduler_client.list_projects() if item.id == project_id)
    assert summary.reconciliation_required_count == 1
    assert summary.reconciliation_required_step_ids == [step["id"]]
    assert summary.unclaimed_step_count == 0
    assert summary.decision_event_pending is False
    assert DispatcherLoop._decision_trigger(summary) is None
    assert scheduler_client.claimed_step_ids == []
    assert executor.calls == []
    assert len([r for r in caplog.records if "needs_reconciliation" in r.message]) == 1
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT worker, to_fact_id, concluded_at, abandoned, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step["id"]),
        ).fetchone()
        assert tuple(row) == (None, None, None, 0, 1)
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND kind = 'decide'",
            (project_id,),
        ).fetchone()[0] == decision_count
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND kind = 'execute'",
            (project_id,),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == fact_count


def test_detail_materialized_expiry_blocks_claim_and_warns_in_same_poll(
    client: TestClient, caplog,
) -> None:
    project_id, step = _quarantine_execute_step(
        client, "active", title="detail-expiry-reconciliation",
    )
    scheduler_client = _SchedulerHttpClient(client)
    summaries = scheduler_client.list_projects()
    listed = next(summary for summary in summaries if summary.id == project_id)
    assert listed.working_step_count == 1
    assert listed.reconciliation_required_count == 0
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE project_id = ? AND step_id = ? AND kind = 'execute'",
            (project_id, step["id"]),
        )

    with caplog.at_level(logging.WARNING):
        loop, polled_client, executor = _scheduler_poll(client, summaries)

    assert polled_client.claimed_step_ids == []
    assert executor.calls == []
    assert len([r for r in caplog.records if "needs_reconciliation" in r.message]) == 1
    assert f"project:{project_id}:needs_reconciliation" in loop._log_state
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT worker, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step["id"]),
        ).fetchone()
    assert tuple(row) == (None, 1)


def test_decision_expiry_between_list_and_detail_uses_current_event_trigger(
    client: TestClient, caplog,
) -> None:
    project_id, _step = _quarantine_execute_step(
        client, "release", title="decision-detail-expiry-trigger",
    )
    decision = _claim(client, project_id, "decision-detail-expiry-claim")
    scheduler_client = _SchedulerHttpClient(client)
    listed = next(
        summary for summary in scheduler_client.list_projects() if summary.id == project_id
    )
    assert listed.decide is not None
    assert listed.reconciliation_required_count == 1
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (decision.headers["X-Rabbit-Execution-Id"],),
        )

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.client = scheduler_client
    loop.futures = {}
    loop._cleanup_pending = set()
    loop._log_state = {}
    loop.step_recovery = None
    loop.decision_recovery = None
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    triggers: list[str] = []
    loop._dispatch_decision = (
        lambda _project, _summary, trigger, **_kwargs: triggers.append(trigger) or True
    )

    with caplog.at_level(logging.WARNING):
        assert loop._try_dispatch_project(listed) is True

    current = scheduler_client.get_project_for_scheduling(project_id)
    assert current.decision_trigger == "event"
    assert triggers == ["event"]
    assert not [r for r in caplog.records if "needs_reconciliation" in r.message]
    assert f"project:{project_id}:needs_reconciliation" not in loop._log_state


def test_runtime_prepass_success_is_reread_after_goal_update_before_fresh_admission(
    client: TestClient,
) -> None:
    project_a = _create_project(client, title="goal-update-between-dispatch-passes-a")
    goal_a = client.get(f"/projects/{project_a}").json()["goals"][0]
    step_a = client.post(
        f"/projects/{project_a}/steps",
        json={"from": ["origin"], "description": "legitimate work", "creator": "operator"},
    )
    assert step_a.status_code == 201, step_a.text
    decision_a = _claim(client, project_a, "between-passes-a-claim")
    acknowledged_a = _apply(client, project_a, decision_a, {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "execute_required",
            "description": "the existing Step must execute",
        }
    }, "between-passes-a-acknowledge")
    assert acknowledged_a.status_code == 200, acknowledged_a.text

    project_b = _create_project(client, title="goal-update-between-dispatch-passes-b")
    decision_b = _claim(client, project_b, "between-passes-b-claim")
    acknowledged_b = _apply(client, project_b, decision_b, {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "operator_input_required",
            "description": "wait",
        }
    }, "between-passes-b-acknowledge")
    assert acknowledged_b.status_code == 200, acknowledged_b.text

    scheduler_client = _SchedulerHttpClient(client)
    summaries = scheduler_client.list_projects()
    summary_a = next(summary for summary in summaries if summary.id == project_a)
    assert DispatcherLoop._decision_trigger(summary_a) is None
    assert summary_a.unclaimed_step_count == 1

    scheduling_reads: list[str] = []
    original_read = scheduler_client.get_project_for_scheduling
    goal_updated = False

    def read_with_goal_update(project_id: str) -> SchedulingProjectDetail:
        nonlocal goal_updated
        scheduling_reads.append(project_id)
        if project_id == project_b and not goal_updated:
            goal_updated = True
            changed = client.patch(
                f"/projects/{project_a}/goals/{goal_a['id']}",
                json={"description": "meaningfully updated between dispatch passes"},
            )
            assert changed.status_code == 200, changed.text
        return original_read(project_id)

    scheduler_client.get_project_for_scheduling = read_with_goal_update  # type: ignore[method-assign]
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.client = scheduler_client
    loop.executor = _CaptureExecutor()
    loop.container_manager = type(
        "Containers", (), {"container_name": lambda _self, pid: f"container-{pid}"},
    )()
    loop.futures = {}
    loop.runtime_project_ids = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.decision_recovery = None
    loop.step_recovery = type(
        "Store", (), {
            "for_step": lambda *_args: None,
            "eligible": staticmethod(lambda _record: True),
            "save": lambda *_args: None,
        },
    )()
    loop._log_state = {}
    loop._cleanup_pending = set()
    loop.project_cursor = 0
    decision_triggers: list[str] = []
    loop._dispatch_decision = (
        lambda _project, _summary, trigger, **_kwargs:
        decision_triggers.append(trigger) or False
    )

    loop._dispatch_available(summaries)

    assert scheduling_reads == [project_a, project_b, project_b, project_a]
    assert decision_triggers == ["event"]
    assert scheduler_client.claimed_step_ids == []


def test_truncated_quarantine_sample_blocks_legitimate_step_and_warns(
    client: TestClient, caplog,
) -> None:
    project_id, _first = _quarantine_execute_step(
        client, "release", title="truncated-reconciliation",
    )
    for index in range(64):
        response = client.post(
            f"/projects/{project_id}/steps",
            json={
                "from": ["origin"],
                "description": f"quarantined effect {index}",
                "creator": "operator",
            },
        )
        assert response.status_code == 201, response.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET reconciliation_required = 1 WHERE project_id = ?",
            (project_id,),
        )
    legitimate = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "safe work", "creator": "operator"},
    )
    assert legitimate.status_code == 201, legitimate.text

    with caplog.at_level(logging.WARNING):
        loop, scheduler_client, executor = _scheduler_poll(client)

    summary = next(item for item in scheduler_client.list_projects() if item.id == project_id)
    assert summary.reconciliation_required_count == 65
    assert summary.reconciliation_required_step_ids == [
        f"s{index:03d}" for index in range(1, 65)
    ]
    assert summary.unclaimed_step_count == 1
    assert scheduler_client.claimed_step_ids == []
    assert executor.calls == []
    assert len([r for r in caplog.records if "needs_reconciliation" in r.message]) == 1
    assert f"project:{project_id}:needs_reconciliation" in loop._log_state


def test_scheduler_dispatches_legitimate_step_beside_quarantined_step(client: TestClient) -> None:
    project_id, quarantined = _quarantine_execute_step(
        client, "release", title="mixed-reconciliation",
    )
    legitimate = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "safe follow-up", "creator": "operator"},
    ).json()

    loop, scheduler_client, executor = _scheduler_poll(client)

    assert scheduler_client.claimed_step_ids == [legitimate["id"]]
    assert len(executor.calls) == 1
    assert executor.calls[0][0][6].id == legitimate["id"]
    summary = next(item for item in scheduler_client.list_projects() if item.id == project_id)
    assert summary.reconciliation_required_step_ids == [quarantined["id"]]
    with db.get_conn() as conn:
        quarantined_row = conn.execute(
            "SELECT worker, reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (project_id, quarantined["id"]),
        ).fetchone()
        legitimate_row = conn.execute(
            "SELECT worker, reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (project_id, legitimate["id"]),
        ).fetchone()
    assert tuple(quarantined_row) == (None, 1)
    assert tuple(legitimate_row) == ("test-worker", 0)
    assert loop._log_state.get(f"project:{project_id}:needs_reconciliation") is None


def test_noop_frontier_rules_and_terminal_limitation_consumption(client) -> None:
    empty_project = _create_project(client, title="empty-noop")
    empty_claim = _claim(client, empty_project)
    ordinary = _apply(client, empty_project, empty_claim, {"no_op": {"kind": "work_remains"}}, "empty-work")
    assert ordinary.status_code == 409

    limited_project = _create_project(client, title="typed-limitation")
    limited_claim = _claim(client, limited_project)
    input_p = int(limited_claim.headers["X-Rabbit-Planning-Revision"])
    limited = _apply(client, limited_project, limited_claim, {
        "no_op": {"kind": "terminal_limitation", "code": "unsupported_capability", "description": "required capability is unavailable"}
    })
    assert limited.status_code == 200, limited.text
    assert limited.json()["outcome"] == "incomplete"
    assert limited.json()["planning_revision"] == input_p
    assert client.get("/projects").json()[-1]["decision_event_pending"] is False

    frontier_project = _create_project(client, title="useful-frontier")
    step = client.post(
        f"/projects/{frontier_project}/steps",
        json={"from": ["origin"], "description": "useful", "priority": 0, "creator": "operator"},
    ).json()
    frontier_claim = _claim(client, frontier_project)
    work = _apply(client, frontier_project, frontier_claim, {"no_op": {"kind": "work_remains"}})
    assert work.status_code == 200
    assert work.json()["planning_revision"] == int(frontier_claim.headers["X-Rabbit-Planning-Revision"])

    abandon_project = _create_project(client, title="abandon-last")
    last = client.post(
        f"/projects/{abandon_project}/steps",
        json={"from": ["origin"], "description": "last", "priority": 0, "creator": "operator"},
    ).json()
    abandon_claim = _claim(client, abandon_project)
    abandon = _apply(client, abandon_project, abandon_claim, {"step_updates": [{"id": last["id"], "action": "abandon"}]})
    assert abandon.status_code == 409
    assert step["id"]


def test_completion_is_snapshot_bound_exclusive_and_records_continue_required(client) -> None:
    project_id = _create_project(client, title="continue-after-complete")
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    child = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "still active", "parent_goal_id": root, "priority": 0, "creator": "operator"},
    ).json()["id"]
    claim = _claim(client, project_id)
    response = _apply(client, project_id, claim, {
        "completion": {"goal_id": root, "from": ["origin"], "description": "root done"}
    })
    assert response.status_code == 200, response.text
    assert response.json()["project"]["status"] == "active"
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["decision_event_pending"] is True
    with db.get_conn() as conn:
        event_types = [row[0] for row in conn.execute(
            "SELECT type FROM events WHERE execution_id = ? ORDER BY event_seq",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchall()]
        goal = conn.execute("SELECT status FROM goals WHERE id = ? AND project_id = ?", (child, project_id)).fetchone()[0]
    assert event_types[-2:] == ["decision.applied", "decision.continue_required"]
    assert goal == "active"

    final_project = _create_project(client, title="final-completion")
    final_claim = _claim(client, final_project)
    final = _apply(client, final_project, final_claim, {
        "completion": {"goal_id": "g001", "from": ["origin"], "description": "all done"}
    })
    assert final.status_code == 200, final.text
    assert final.json()["project"]["status"] == "completed"
    assert final.json()["project"]["project_epoch"] == 1


def test_apply_changed_body_and_corrupt_receipt_or_event_are_rejected(client) -> None:
    project_id = _create_project(client, title="apply-replay-corruption")
    claim = _claim(client, project_id)
    original = {"no_op": {"kind": "terminal_limitation", "code": "blocked", "description": "first"}}
    assert _apply(client, project_id, claim, original, "stable-apply").status_code == 200
    changed = _apply(client, project_id, claim, {
        "no_op": {"kind": "terminal_limitation", "code": "blocked", "description": "changed"}
    }, "stable-apply")
    assert changed.status_code == 409

    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE project_id = ? AND submission_key = 'stable-apply'",
            (project_id,),
        ).fetchone()
        metadata = json.loads(receipt["response_meta_json"])
        metadata["created_steps"] = {"forged": "s999"}
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? AND submission_key = 'stable-apply'",
            (json.dumps(metadata), project_id),
        )
    assert _apply(client, project_id, claim, original, "stable-apply").status_code == 409

    event_project = _create_project(client, title="apply-event-corruption")
    event_claim = _claim(client, event_project)
    assert _apply(client, event_project, event_claim, original, "event-apply").status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET payload_json = '{}' WHERE execution_id = ? AND type = 'decision.incomplete'",
            (event_claim.headers["X-Rabbit-Execution-Id"],),
        )
    assert _apply(client, event_project, event_claim, original, "event-apply").status_code == 409

    body_project = _create_project(client, title="apply-body-corruption")
    body_claim = _claim(client, body_project)
    assert _apply(client, body_project, body_claim, original, "body-apply").status_code == 200
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_body_json FROM receipts WHERE project_id = ? AND submission_key = 'body-apply'",
            (body_project,),
        ).fetchone()
        response_body = json.loads(receipt["response_body_json"])
        response_body["created_steps"] = {"forged": "s999"}
        conn.execute(
            "UPDATE receipts SET response_body_json = ? WHERE project_id = ? AND submission_key = 'body-apply'",
            (json.dumps(response_body), body_project),
        )
    assert _apply(client, body_project, body_claim, original, "body-apply").status_code == 409


def test_apply_enforces_total_operation_and_canonical_body_bounds(client) -> None:
    project_id = _create_project(client, title="request-bounds")
    claim = _claim(client, project_id)
    too_many = _apply(client, project_id, claim, {
        "steps": [
            {"client_key": f"step-{index}", "from": ["origin"], "description": "work", "priority": 0}
            for index in range(65)
        ]
    }, "too-many")
    assert too_many.status_code == 422

    oversized = _apply(client, project_id, claim, {
        "steps": [
            {"client_key": f"step-{index}", "from": ["origin"], "description": "x" * (16 * 1024), "priority": 0}
            for index in range(64)
        ]
    }, "too-large")
    assert oversized.status_code == 413
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM steps WHERE project_id = ?", (project_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM receipts WHERE project_id = ? AND path LIKE '%/apply'", (project_id,)).fetchone()[0] == 0


def test_apply_event_independently_binds_request_key_and_full_response(client) -> None:
    project_id = _create_project(client, title="apply-independent-binding")
    claim = _claim(client, project_id)
    body = {
        "steps": [
            {
                "client_key": f"key-{index:02d}",
                "from": ["origin"],
                "description": f"work {index}",
                "priority": index,
            }
            for index in range(17)
        ]
    }
    original = _apply(client, project_id, claim, body, "bound-apply")
    assert original.status_code == 200, original.text

    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT * FROM receipts WHERE project_id = ? AND submission_key = 'bound-apply'",
            (project_id,),
        ).fetchone()
        event = conn.execute(
            "SELECT payload_json FROM events WHERE execution_id = ? AND type = 'decision.applied'",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        payload = json.loads(event["payload_json"])
        assert payload["request_hash"] == receipt["request_hash"]
        assert payload["submission_key_sha256"] == hashlib.sha256(b"bound-apply").hexdigest()
        assert payload["response_sha256"] == hashlib.sha256(
            automation.canonical_json_bytes(json.loads(receipt["response_body_json"]))
        ).hexdigest()
        conn.execute(
            "INSERT INTO receipts (scope_key, project_id, actor_id, submission_key, request_hash, "
            "method, path, execution_id, status_code, response_body_json, response_meta_json, created_at) "
            "VALUES (?, ?, ?, 'copied-apply', ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                receipt["scope_key"],
                receipt["project_id"],
                receipt["actor_id"],
                receipt["request_hash"],
                receipt["method"],
                receipt["path"],
                receipt["execution_id"],
                receipt["status_code"],
                receipt["response_body_json"],
                receipt["response_meta_json"],
                receipt["created_at"],
            ),
        )
    assert _apply(client, project_id, claim, body, "copied-apply").status_code == 409

    with db.get_conn() as conn:
        response_body = json.loads(receipt["response_body_json"])
        metadata = json.loads(receipt["response_meta_json"])
        response_body["project"]["title"] = "forged historical title"
        metadata["result_project"] = response_body["project"]
        metadata["response_sha256"] = hashlib.sha256(
            automation.canonical_json_bytes(response_body)
        ).hexdigest()
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = 'bound-apply'",
            (json.dumps(response_body), json.dumps(metadata), project_id),
        )
    assert _apply(client, project_id, claim, body, "bound-apply").status_code == 409

    unsampled_project = _create_project(client, title="unsampled-binding")
    unsampled_claim = _claim(client, unsampled_project)
    unsampled = _apply(client, unsampled_project, unsampled_claim, body, "unsampled-apply")
    assert unsampled.status_code == 200, unsampled.text
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = 'unsampled-apply'",
            (unsampled_project,),
        ).fetchone()
        response_body = json.loads(receipt["response_body_json"])
        metadata = json.loads(receipt["response_meta_json"])
        response_body["created_steps"]["key-16"] = "s999"
        metadata["created_steps"] = response_body["created_steps"]
        metadata["response_sha256"] = hashlib.sha256(
            automation.canonical_json_bytes(response_body)
        ).hexdigest()
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = 'unsampled-apply'",
            (json.dumps(response_body), json.dumps(metadata), unsampled_project),
        )
    assert _apply(
        client, unsampled_project, unsampled_claim, body, "unsampled-apply"
    ).status_code == 409


def test_apply_historical_replay_ignores_live_title_and_successor(client) -> None:
    project_id = _create_project(client, title="historical apply title")
    claim = _claim(client, project_id, "historical-apply-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "historical result",
        }
    }
    first = _apply(client, project_id, claim, body, "historical-apply")
    assert first.status_code == 200, first.text
    original = first.json()
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET title = 'renamed live title' WHERE id = ?", (project_id,))
    successor = _claim(client, project_id, "historical-successor")
    assert successor.status_code == 200, successor.text
    replay = _apply(client, project_id, claim, body, "historical-apply")
    assert replay.status_code == 200, replay.text
    assert replay.json() == original
    assert replay.json()["project"]["title"] == "historical apply title"


def test_apply_historical_completion_replay_survives_reopen(client) -> None:
    project_id = _create_project(client, title="historical completion")
    claim = _claim(client, project_id, "historical-completion-claim")
    body = {
        "completion": {
            "goal_id": "g001",
            "from": ["origin"],
            "description": "completed historically",
        }
    }
    first = _apply(client, project_id, claim, body, "historical-completion")
    assert first.status_code == 200, first.text
    assert client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "new live work", "creator": "operator"},
    ).status_code == 200
    replay = _apply(client, project_id, claim, body, "historical-completion")
    assert replay.status_code == 200, replay.text
    assert replay.json() == first.json()
    assert replay.json()["project"]["status"] == "completed"


def _claim_execute(client: TestClient, project_id: str, step_id: str, key: str):
    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": key},
        json={"worker": "executor"},
    )
    assert response.status_code == 200, response.text
    return response


def _release_execute(client: TestClient, project_id: str, step_id: str, claim, key: str):
    return client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers={
            "Idempotency-Key": key,
            "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        },
        json={"worker": "executor"},
    )


def test_apply_frontier_uses_live_execute_quarantine_state(client) -> None:
    project_id = _create_project(client, title="quarantined work remains")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "only work", "priority": 0, "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, "quarantine-decision")
    execute = _claim_execute(client, project_id, step["id"], "quarantine-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "quarantine-release"
    ).status_code == 200
    rejected = _apply(
        client,
        project_id,
        decision,
        {"no_op": {"kind": "work_remains"}},
        "quarantine-work-remains",
    )
    assert rejected.status_code == 409

    running_project = _create_project(client, title="running useful work")
    running_step = client.post(
        f"/projects/{running_project}/steps",
        json={"from": ["origin"], "description": "running work", "priority": 0, "creator": "operator"},
    ).json()
    running_decision = _claim(client, running_project, "running-decision")
    _claim_execute(client, running_project, running_step["id"], "running-execute")
    accepted = _apply(
        client,
        running_project,
        running_decision,
        {"no_op": {"kind": "work_remains"}},
        "running-work-remains",
    )
    assert accepted.status_code == 200, accepted.text


def test_completion_ignores_quarantined_step_and_requests_continuation(client) -> None:
    project_id = _create_project(client, title="quarantined completion frontier")
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    client.post(
        f"/projects/{project_id}/goals",
        json={"description": "active child", "parent_goal_id": root, "priority": 0, "creator": "operator"},
    )
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "quarantine me", "priority": 0, "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, "completion-quarantine-decision")
    execute = _claim_execute(client, project_id, step["id"], "completion-quarantine-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "completion-quarantine-release"
    ).status_code == 200
    completed = _apply(
        client,
        project_id,
        decision,
        {"completion": {"goal_id": root, "from": ["origin"], "description": "root done"}},
        "completion-quarantine-apply",
    )
    assert completed.status_code == 200, completed.text
    with db.get_conn() as conn:
        event_types = [
            row["type"]
            for row in conn.execute(
                "SELECT type FROM events WHERE execution_id = ? ORDER BY event_seq",
                (decision.headers["X-Rabbit-Execution-Id"],),
            ).fetchall()
        ]
    assert event_types[-2:] == ["decision.applied", "decision.continue_required"]


@pytest.mark.parametrize(
    ("target", "field", "value"),
    [
        ("metadata", "result_kind", []),
        ("metadata", "project_epoch", False),
        ("metadata", "result_event_seq", "2"),
        ("metadata", "input_basis", []),
        ("event_basis", "event_seq", False),
        ("event", "created_steps", []),
    ],
)
def test_apply_replay_rejects_strict_type_corruption(client, target, field, value) -> None:
    project_id = _create_project(client, title=f"strict replay {target} {field}")
    claim = _claim(client, project_id)
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "strict replay",
        }
    }
    assert _apply(client, project_id, claim, body, "strict-replay").status_code == 200
    with db.get_conn() as conn:
        if target == "metadata":
            receipt = conn.execute(
                "SELECT response_meta_json FROM receipts WHERE project_id = ? "
                "AND submission_key = 'strict-replay'",
                (project_id,),
            ).fetchone()
            metadata = json.loads(receipt["response_meta_json"])
            metadata[field] = value
            conn.execute(
                "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? "
                "AND submission_key = 'strict-replay'",
                (json.dumps(metadata), project_id),
            )
        else:
            event = conn.execute(
                "SELECT payload_json FROM events WHERE execution_id = ? "
                "AND type = 'decision.incomplete'",
                (claim.headers["X-Rabbit-Execution-Id"],),
            ).fetchone()
            payload = json.loads(event["payload_json"])
            if target == "event_basis":
                payload["input_basis"][field] = value
            else:
                payload[field] = value
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE execution_id = ? "
                "AND type = 'decision.incomplete'",
                (json.dumps(payload), claim.headers["X-Rabbit-Execution-Id"]),
            )
    replay = _apply(client, project_id, claim, body, "strict-replay")
    assert replay.status_code == 409
    assert "X-Rabbit-Project-Epoch" not in replay.headers


@pytest.mark.parametrize(
    ("description", "expected_status"),
    [("é" * 8192, 200), ("é" * 8193, 422)],
)
def test_plan_description_limit_is_utf8_bytes(client, description, expected_status) -> None:
    project_id = _create_project(client, title=f"description bytes {len(description)}")
    claim = _claim(client, project_id)
    response = _apply(
        client,
        project_id,
        claim,
        {
            "steps": [
                {
                    "client_key": "byte-boundary",
                    "from": ["origin"],
                    "description": description,
                    "priority": 0,
                }
            ]
        },
        "description-byte-boundary",
    )
    assert response.status_code == expected_status, response.text


@pytest.mark.parametrize(
    ("priority", "expected_status"),
    [
        (2**53 - 1, 200),
        (2**53, 422),
        (-(2**53 - 1), 200),
        (-(2**53), 422),
    ],
)
def test_plan_priority_uses_ijson_integer_range(client, priority, expected_status) -> None:
    project_id = _create_project(client, title=f"priority boundary {priority}")
    claim = _claim(client, project_id)
    response = _apply(
        client,
        project_id,
        claim,
        {
            "steps": [
                {
                    "client_key": "numeric-boundary",
                    "from": ["origin"],
                    "description": "bounded priority",
                    "priority": priority,
                }
            ]
        },
        "priority-boundary",
    )
    assert response.status_code == expected_status, response.text


def test_max_operations_with_escaped_client_keys_keep_event_under_budget(client) -> None:
    project_id = _create_project(client, title="escaped event budget")
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    claim = _claim(client, project_id)

    def escaped_key(kind: str, index: int) -> str:
        suffix = f"{kind}{index:02d}"
        return "\x01" * (256 - len(suffix)) + suffix

    body = {
        "steps": [
            {
                "client_key": escaped_key("s", index),
                "from": ["origin"],
                "description": "work",
                "priority": 0,
            }
            for index in range(32)
        ],
        "sub_goals": [
            {
                "action": "create",
                "client_key": escaped_key("g", index),
                "description": "condition",
                "parent_goal_id": root,
                "priority": 0,
            }
            for index in range(32)
        ],
    }
    response = _apply(client, project_id, claim, body, "escaped-event-budget")
    assert response.status_code == 200, response.text
    assert len(response.json()["created_steps"]) == len(response.json()["created_goals"]) == 32
    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT payload_json FROM events WHERE execution_id = ? AND type = 'decision.applied'",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    payload = json.loads(event["payload_json"])
    assert len(event["payload_json"].encode("utf-8")) <= 16 * 1024
    assert payload["created_steps"]["total_count"] == 32
    assert payload["created_goals"]["total_count"] == 32
    assert all("client_key" not in sample for sample in payload["created_steps"]["sample"])
    assert "\\u0001" not in event["payload_json"]


def test_plan_basis_and_result_revisions_use_ijson_integer_range() -> None:
    from pydantic import ValidationError

    from cairn.server.models import DecisionBasis, PlanCommit

    maximum = 2**53 - 1
    basis = DecisionBasis(
        snapshot_sha256="0" * 64,
        knowledge_revision=maximum,
        planning_revision=maximum,
        event_seq=maximum,
    )
    assert basis.event_seq == maximum
    for field in ("knowledge_revision", "planning_revision", "event_seq"):
        values = basis.model_dump()
        values[field] = maximum + 1
        with pytest.raises(ValidationError):
            DecisionBasis.model_validate(values)

    commit_value = {
        "execution_id": "execution",
        "outcome": "planned",
        "project": {
            "id": "project",
            "title": "title",
            "status": "active",
            "project_epoch": 0,
            "bootstrap_enabled": True,
            "created_at": "2026-01-01T00:00:00Z",
            "decide": None,
        },
        "created_steps": {},
        "created_goals": {},
        "knowledge_revision": maximum,
        "planning_revision": maximum,
        "event_seq": maximum,
        "acknowledged_knowledge_revision": maximum,
        "acknowledged_decision_event_seq": maximum,
    }
    assert PlanCommit.model_validate(commit_value, strict=True).event_seq == maximum
    for field in (
        "knowledge_revision",
        "planning_revision",
        "event_seq",
        "acknowledged_knowledge_revision",
        "acknowledged_decision_event_seq",
    ):
        invalid = commit_value | {field: maximum + 1}
        with pytest.raises(ValidationError):
            PlanCommit.model_validate(invalid, strict=True)
