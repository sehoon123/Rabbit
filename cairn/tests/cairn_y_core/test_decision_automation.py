from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
import asyncio
import hashlib
import json
import logging
import re
import time
from urllib.parse import urlsplit

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import httpx
from pydantic import TypeAdapter
import requests
import pytest

from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.protocol.client import (
    ApiResult,
    CairnClient,
    DecisionIdentity,
    SchedulingProjectDetail,
    validate_plan_commit_response,
    validate_scheduling_project_response,
)
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.tasks import decide
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.server import automation, commands, db, project_review_admission
from cairn.server.app import app
from cairn.server.automation import expire_decision_executions
from cairn.server.commands import canonical_request_hash
from cairn.server.evidence import command_evidence
from cairn.server.models import (
    BindConditionCommand,
    ConflictCandidateCommand,
    ConfirmConflictCommand,
    FactEvidenceRef,
    PlanDeltaRequest,
    ProjectDetail,
    ProjectSummary,
    SupersedesCommand,
)
from cairn.server.routers import automation as automation_router
from cairn.server.services import record_planning_change, utcnow
from conftest import (
    confirm_test_execution_cleanup,
    TEST_INTERNAL_TOKEN,
    configure_authenticated_test_client,
    make_config,
    rewind_v12_test_fact_schema,
)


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


def _remigrate_current_fixture_from_v9(monkeypatch: pytest.MonkeyPatch) -> None:
    path = db._db_path
    assert path is not None
    with db.get_conn() as conn:
        rewind_v12_test_fact_schema(conn)
        conn.execute(
            "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_project_epoch"
        )
        conn.execute(
            "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_status"
        )
        conn.execute(
            "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_event_seq"
        )
        conn.execute("ALTER TABLE executions DROP COLUMN decision_heartbeat_tip_json")
        conn.execute(
            "DELETE FROM schema_migrations WHERE version IN (?, ?)",
            (db.V10_SCHEMA_VERSION, db.V11_SCHEMA_VERSION),
        )
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path) is True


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


def _stored_relation_payload(
    project_id: str,
    *,
    event_seq: int,
    reason: str,
    replaced_fact_id: str = "origin",
    replacement_fact_id: str = "replacement",
) -> dict:
    body = {
        "command": "supersedes",
        "expected_project_epoch": 0,
        "reason": reason,
        "replaced_fact_id": replaced_fact_id,
        "replacement_fact_id": replacement_fact_id,
        "evidence_ref": {"kind": "fact", "fact_id": replaced_fact_id},
    }
    return body | {
        "authority": "operator_correction",
        "request_hash": canonical_request_hash(
            method="POST",
            path=f"/projects/{project_id}/evidence/commands",
            body=body,
            identity=None,
            expected_planning_revision=None,
            expected_project_epoch=0,
        ),
        "submission_key_sha256": hashlib.sha256(b"restored-fork-key").hexdigest(),
        "knowledge_revision": 1,
        "planning_revision": 1,
        "event_seq": event_seq,
    }


def _apply(client: TestClient, project_id: str, claim, body: dict, key: str = "plan-apply"):
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    return client.post(
        f"/projects/{project_id}/decisions/{execution_id}/apply",
        headers=_identity_headers(claim, key=key),
        json={"basis": _basis(claim)} | body,
    )


def _operator_client() -> TestClient:
    operator = TestClient(app, base_url="https://testserver")
    captcha = operator.get("/api/auth/captcha").json()
    numbers = [int(value) for value in re.findall(r"\d+", captcha["question"])]
    registered = operator.post(
        "/api/auth/register",
        json={
            "username": "decision-operator",
            "password": "password123",
            "captcha_id": captcha["captcha_id"],
            "captcha_answer": str(sum(numbers)),
        },
    )
    assert registered.status_code == 201, registered.text
    return operator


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
        self, project_id: str, step_id: str, worker: str, idempotency_key: str, *,
        expected_project_epoch: int,
    ) -> ApiResult:
        self.claimed_step_ids.append(step_id)
        response = self.http.post(
            f"/projects/{project_id}/steps/{step_id}/claim",
            headers={
                "Idempotency-Key": idempotency_key,
                "X-Rabbit-Expected-Project-Epoch": str(expected_project_epoch),
            },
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
        "cleanup_resolution": "unresolved",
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
    assert terminal.json()["cleanup_resolution"] == "unresolved"


def test_terminal_decision_accepts_cleanup_confirmation(client) -> None:
    project_id = _create_project(client, title="decision cleanup event")
    claim = _claim(client, project_id, key="cleanup-event-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    released = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/release",
        headers=_identity_headers(claim, key="cleanup-event-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text

    cleanup = client.post(
        f"/projects/{project_id}/executions/{execution_id}/events",
        headers=_identity_headers(claim, key="decision-cleanup-event"),
        json={
            "runtime_seq": 1,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": "windows-job-object-v1",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "owned Job is empty",
            },
        },
    )

    assert cleanup.status_code == 200, cleanup.text
    assert cleanup.json()["cleanup_confirmed"] is True
    state = client.get(
        f"/projects/{project_id}/decisions/{execution_id}/state", headers=_identity_headers(claim),
    )
    assert state.status_code == 200, state.text
    assert state.json()["cleanup_resolution"] == "trusted_supervisor"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT cleanup_confirmed FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()[0] == 1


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


def test_project_summary_omits_revoked_automated_decision_display(client) -> None:
    project_id = _create_project(client, title="revoked summary decision")
    claim = _claim(client, project_id, key="revoked-summary-claim")
    assert claim.status_code == 200, claim.text
    before = next(
        item for item in client.get("/projects").json() if item["id"] == project_id
    )
    assert before["decide"]["worker"] == "planner"

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET revoked_at = ? WHERE execution_id = ?",
            (utcnow(), claim.headers["X-Rabbit-Execution-Id"]),
        )

    after = next(
        item for item in client.get("/projects").json() if item["id"] == project_id
    )
    assert after["decide"] is None
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["progress_state"] == "attention_required"
    assert lifecycle.json()["autonomous_work_available"] is False
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT decide_worker FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
    assert project["decide_worker"] == "planner"


def test_project_summary_preserves_current_compatibility_decision_display(client) -> None:
    project_id = _create_project(client, title="compatibility summary decision")
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET decide_worker = 'legacy-planner', "
            "decide_trigger = 'event', decide_started_at = ?, "
            "decide_last_heartbeat_at = ? WHERE id = ?",
            (now, now, project_id),
        )

    summary = next(
        item for item in client.get("/projects").json() if item["id"] == project_id
    )
    assert summary["decide"] == {
        "worker": "legacy-planner",
        "trigger": "event",
        "started_at": now,
        "last_heartbeat_at": now,
    }
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["progress_state"] == "running"
    assert lifecycle.json()["autonomous_work_available"] is True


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


def test_relation_write_preserves_frozen_snapshot_fences_apply_and_enters_fresh_claim(client) -> None:
    project_id = _create_project(client, title="relation decision fence")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('replacement', ?, 'replacement', 'observation', ?)",
            (project_id, utcnow()),
        )
    original = _claim(client, project_id, "relation-old-claim")
    assert original.status_code == 200
    frozen = _snapshot(client, project_id, original).content
    assert b"rabbit:evidence-current-use:v2" not in frozen
    result, metadata, replayed = command_evidence(
        project_id=project_id,
        command=SupersedesCommand(
            command="supersedes",
            expected_project_epoch=0,
            reason="operator corrected the retained Fact",
            replaced_fact_id="origin",
            replacement_fact_id="replacement",
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="relation-during-decision",
    )
    assert result.event_seq == metadata["event_seq"]
    assert replayed is False
    assert _snapshot(client, project_id, original).content == frozen
    stale = _apply(
        client,
        project_id,
        original,
        {"no_op": {"kind": "terminal_limitation", "code": "stale", "description": "stale"}},
        key="relation-stale-apply",
    )
    assert stale.status_code == 409
    assert stale.json()["detail"]["code"] == "STALE_DECISION_FENCE"
    released = client.post(
        f"/projects/{project_id}/decisions/{original.headers['X-Rabbit-Execution-Id']}/release",
        headers=_identity_headers(original, key="relation-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200
    fresh = _claim(client, project_id, "relation-fresh-claim")
    assert fresh.status_code == 200
    fresh_snapshot = _snapshot(client, project_id, fresh)
    fresh_body = json.loads(fresh_snapshot.content)
    evidence = fresh_body["evidence"]
    assert evidence["policy"] == "rabbit:evidence-current-use:v2"
    assert len(evidence["relations"]) == 1
    relation = evidence["relations"][0]
    assert relation["command"] == "supersedes"
    assert relation["replaced_fact_id"] == "origin"
    assert relation["replacement_fact_id"] == "replacement"
    assert relation["reason"] == "operator corrected the retained Fact"
    assert relation["evidence_ref"] == {"kind": "fact", "fact_id": "origin"}
    assessments = {row["fact_id"]: row for row in evidence["fact_assessments"]}
    assert assessments["origin"]["status"] == "superseded"
    assert assessments["origin"]["reason_codes"] == [
        "superseded", "condition_never_bound"
    ]
    assert assessments["origin"]["review"]["reason_code"] == "superseded"
    assert assessments["replacement"]["reason_codes"] == ["condition_never_bound"]


def test_restored_relation_in_vacated_event_slot_fences_frozen_empty_snapshot(
    client,
) -> None:
    project_id = _create_project(client, title="restored relation fence")
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('replacement', ?, 'replacement', 'observation', ?)",
            (project_id, now),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, 1, 'fact.published', NULL, 'service:test', ?, '{}')",
            (project_id, now),
        )
        conn.execute(
            "UPDATE projects SET knowledge_revision = 1, planning_revision = 1, event_seq = 1 "
            "WHERE id = ?",
            (project_id,),
        )
    claim = _claim(client, project_id, "restored-relation-claim")
    assert claim.status_code == 200, claim.text
    frozen = _snapshot(client, project_id, claim).content
    frozen_sha = claim.headers["X-Rabbit-Snapshot-SHA256"]
    assert b"rabbit:evidence-current-use:v2" not in frozen

    payload = _stored_relation_payload(
        project_id, event_seq=1, reason="restored relation from a valid fork"
    )
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM events WHERE project_id = ? AND event_seq = 1",
            (project_id,),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, 1, 'evidence.relation.supersedes', NULL, 'user:test', ?, ?)",
            (project_id, now, json.dumps(payload, separators=(",", ":"), sort_keys=True)),
        )
    detail = client.get(f"/projects/{project_id}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["evidence"]["relations"][0]["reason"] == payload["reason"]

    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        before = (
            tuple(conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq, "
                "acknowledged_knowledge_revision, acknowledged_decision_event_seq, decide_worker "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT status, input_snapshot_json, input_snapshot_sha256 FROM executions "
                "WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT (SELECT COUNT(*) FROM events WHERE project_id = ?), "
                "(SELECT COUNT(*) FROM receipts WHERE project_id = ?), "
                "(SELECT COUNT(*) FROM steps WHERE project_id = ?), "
                "(SELECT COUNT(*) FROM goals WHERE project_id = ?)",
                (project_id, project_id, project_id, project_id),
            ).fetchone()),
        )
    rejected = _apply(
        client,
        project_id,
        claim,
        {"no_op": {"kind": "terminal_limitation", "code": "stale", "description": "stale"}},
        "restored-relation-apply",
    )
    assert rejected.status_code == 409
    assert rejected.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    with db.get_conn() as conn:
        after = (
            tuple(conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq, "
                "acknowledged_knowledge_revision, acknowledged_decision_event_seq, decide_worker "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT status, input_snapshot_json, input_snapshot_sha256 FROM executions "
                "WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT (SELECT COUNT(*) FROM events WHERE project_id = ?), "
                "(SELECT COUNT(*) FROM receipts WHERE project_id = ?), "
                "(SELECT COUNT(*) FROM steps WHERE project_id = ?), "
                "(SELECT COUNT(*) FROM goals WHERE project_id = ?)",
                (project_id, project_id, project_id, project_id),
            ).fetchone()),
        )
    assert after == before
    assert after[1][1].encode() == frozen
    assert after[1][2] == frozen_sha == hashlib.sha256(frozen).hexdigest()


def test_changed_relation_content_with_same_event_id_fences_frozen_v2_snapshot(
    client,
) -> None:
    project_id = _create_project(client, title="relation content fence")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('replacement', ?, 'replacement', 'observation', ?)",
            (project_id, utcnow()),
        )
    command_evidence(
        project_id=project_id,
        command=SupersedesCommand(
            command="supersedes",
            expected_project_epoch=0,
            reason="original relation content",
            replaced_fact_id="origin",
            replacement_fact_id="replacement",
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="original-relation",
    )
    claim = _claim(client, project_id, "relation-content-claim")
    assert claim.status_code == 200
    frozen = _snapshot(client, project_id, claim).content
    assert b"original relation content" in frozen

    changed = _stored_relation_payload(
        project_id, event_seq=1, reason="changed relation content"
    )
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = 1",
            (json.dumps(changed, separators=(",", ":"), sort_keys=True), project_id),
        )
    detail = client.get(f"/projects/{project_id}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["evidence"]["relations"][0]["reason"] == "changed relation content"
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = _fresh_apply_state(project_id, execution_id)
    rejected = _apply(
        client,
        project_id,
        claim,
        {"no_op": {"kind": "terminal_limitation", "code": "stale", "description": "stale"}},
        "changed-relation-apply",
    )
    assert rejected.status_code == 409
    assert rejected.json()["detail"] == {
        "code": "INVALID_EVIDENCE_HISTORY",
        "message": "Stored relation evidence differs within the frozen Decision basis",
    }
    assert "changed relation content" not in rejected.text
    assert _fresh_apply_state(project_id, execution_id) == before
    assert _snapshot(client, project_id, claim).content == frozen


def test_unchanged_relations_allow_later_knowledge_and_apply_replay_ignores_live_change(
    client,
) -> None:
    project_id = _create_project(client, title="relation apply positive controls")
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('replacement', ?, 'replacement', 'observation', ?)",
            (project_id, now),
        )
    command_evidence(
        project_id=project_id,
        command=SupersedesCommand(
            command="supersedes",
            expected_project_epoch=0,
            reason="stable relation content",
            replaced_fact_id="origin",
            replacement_fact_id="replacement",
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="stable-relation",
    )
    claim = _claim(client, project_id, "relation-positive-claim")
    assert claim.status_code == 200
    later_hint = client.post(
        f"/projects/{project_id}/hints",
        headers={"Idempotency-Key": "relation-positive-later-hint"},
        json={"content": "later non-planning knowledge", "creator": "operator"},
    )
    assert later_hint.status_code == 201, later_hint.text
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "knowledge_only",
            "description": "later knowledge does not alter relations",
        }
    }
    applied = _apply(client, project_id, claim, body, "relation-positive-apply")
    assert applied.status_code == 200, applied.text

    changed = _stored_relation_payload(
        project_id, event_seq=1, reason="changed after committed apply"
    )
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = 1",
            (json.dumps(changed, separators=(",", ":"), sort_keys=True), project_id),
        )
    replay = _apply(client, project_id, claim, body, "relation-positive-apply")
    assert replay.status_code == 200, replay.text
    assert replay.json() == applied.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


def test_relation_outside_project_history_cannot_bypass_claimed_decision_fence(
    client,
) -> None:
    project_id = _create_project(client, title="relation origin fence")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('replacement', ?, 'replacement', 'observation', ?)",
            (project_id, utcnow()),
        )
    claim = _claim(client, project_id, "relation-origin-claim")
    assert claim.status_code == 200
    result, _, replayed = command_evidence(
        project_id=project_id,
        command=SupersedesCommand(
            command="supersedes",
            expected_project_epoch=0,
            reason="operator corrected the retained Fact",
            replaced_fact_id="origin",
            replacement_fact_id="replacement",
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="relation-origin-outside-history",
    )
    assert result.event_seq == 2
    assert replayed is False
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET planning_revision = 0 WHERE id = ?",
            (project_id,),
        )

    detail = client.get(f"/projects/{project_id}")
    assert detail.status_code == 409
    assert detail.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    stale = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "invalid_relation_history",
                "description": "must not apply across impossible relation history",
            }
        },
        key="relation-origin-stale-apply",
    )
    assert stale.status_code == 409
    assert stale.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    assert tuple(project) == (1, 0, 2)
    assert execution["status"] == "claimed"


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


def test_decision_heartbeat_writes_only_small_mutable_state(
    client, monkeypatch, record_property,
) -> None:
    project_id = _create_project(client, title="large frozen snapshot")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE facts SET description = ? WHERE project_id = ? AND id = 'origin'",
            ("x" * (1024 * 1024), project_id),
        )
    claim = _claim(client, project_id)
    assert claim.status_code == 200, claim.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    snapshot_query = "SELECT CAST(input_snapshot_json AS BLOB) FROM executions WHERE execution_id = ?"
    with db.get_conn() as conn:
        frozen = conn.execute(snapshot_query, (execution_id,)).fetchone()[0]
    assert len(frozen) > 1024 * 1024

    # SQLite's trace includes the bound values. This catches snapshot-sized
    # parameters in WHERE clauses as well as writes of unchanged snapshot bytes.
    updates: list[tuple[int, bool, bool]] = []

    def trace(sql: str) -> None:
        if sql.upper().startswith("UPDATE EXECUTIONS "):
            updates.append((
                len(sql.encode()), "input_snapshot_json" in sql,
                "decision_heartbeat_tip_json" in sql,
            ))

    @contextmanager
    def trace_heartbeat_writes():
        with db.get_conn() as conn:
            conn.set_trace_callback(trace)
            yield conn

    monkeypatch.setattr(project_review_admission, "get_conn", trace_heartbeat_writes)
    for i in range(3):
        response = client.post(
            f"/projects/{project_id}/decisions/{execution_id}/heartbeat",
            headers=_identity_headers(claim, key=f"small-write-{i}"), json={"worker": "planner"},
        )
        assert response.status_code == 200, response.text
    largest_update = max(size for size, _, _ in updates)
    record_property("snapshot_bytes", len(frozen))
    record_property("largest_execution_update_sql_bytes", largest_update)
    assert largest_update < 1024
    assert not any(writes_snapshot for _, writes_snapshot, _ in updates)
    assert sum(writes_tip for _, _, writes_tip in updates) == 3
    with db.get_conn() as conn:
        assert conn.execute(snapshot_query, (execution_id,)).fetchone()[0] == frozen
        tip = conn.execute(
            "SELECT decision_heartbeat_tip_json FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()[0]
    assert 0 < len(tip.encode()) <= 256
    assert json.loads(tip)["lease_expires_at"] == response.headers["X-Rabbit-Lease-Expires-At"]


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


def test_release_records_maintenance_event_above_i_json_boundary(client) -> None:
    maximum = 2**53 - 1
    project_id = _create_project(client, title="release maintenance boundary")
    claim = _claim(client, project_id, "release-boundary-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?",
            (maximum, project_id),
        )

    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    headers = _identity_headers(claim, key="release-boundary-key")
    released = client.post(path, headers=headers, json={"worker": "planner"})
    replay = client.post(path, headers=headers, json={"worker": "planner"})

    assert released.status_code == replay.status_code == 200, released.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == released.content
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT event_seq, decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        event = conn.execute(
            "SELECT event_seq FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'decision.released'",
            (project_id, execution_id),
        ).fetchone()
    assert tuple(project) == (maximum + 1, None)
    assert event["event_seq"] == maximum + 1


def test_release_at_sqlite_event_limit_is_controlled_and_rolls_back(client) -> None:
    project_id = _create_project(client, title="release SQLite boundary")
    claim = _claim(client, project_id, "release-sqlite-boundary-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?",
            (2**63 - 1, project_id),
        )

    released = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/release",
        headers=_identity_headers(claim, key="release-sqlite-boundary-key"),
        json={"worker": "planner"},
    )

    assert released.status_code == 409, released.text
    assert released.json()["detail"] == "Project event sequence storage is exhausted"
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT event_seq, decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    assert tuple(project) == (2**63 - 1, "planner")
    assert execution["status"] == "claimed"


def test_explicit_expiry_records_maintenance_event_above_i_json_boundary(client) -> None:
    maximum = 2**53 - 1
    project_id = _create_project(client, title="explicit expiry maintenance boundary")
    claim = _claim(client, project_id, "explicit-expiry-boundary-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?", (maximum, project_id)
        )
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )
        assert expire_decision_executions(conn, project_id) == 1

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT event_seq, decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    assert tuple(project) == (maximum + 1, None)
    assert execution["status"] == "expired"


def test_project_get_expiry_succeeds_above_i_json_boundary(client) -> None:
    maximum = 2**53 - 1
    project_id = _create_project(client, title="GET expiry maintenance boundary")
    claim = _claim(client, project_id, "get-expiry-boundary-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?", (maximum, project_id)
        )
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )

    detail = client.get(f"/projects/{project_id}")

    assert detail.status_code == 200, detail.text
    assert detail.json()["project"]["decide"] is None
    with db.get_conn() as conn:
        event_seq = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]
        status = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()[0]
    assert event_seq == maximum + 1
    assert status == "expired"


def _claim_with_relation_history(client, relation_origin: str, suffix: str):
    project_id = _create_project(
        client, title=f"{relation_origin} relation maintenance boundary {suffix}"
    )
    _install_candidate_fact(project_id)
    if relation_origin == "operator":
        _record_authoritative_candidate(project_id)
    else:
        model_claim = _claim(client, project_id, f"{suffix}-model-history-claim")
        applied = _apply(
            client,
            project_id,
            model_claim,
            _candidate_apply_body(model_claim),
            f"{suffix}-model-history-apply",
        )
        assert applied.status_code == 200, applied.text
        assert applied.json()["conflict_candidate_results"][0]["status"] == "recorded"
    claim = _claim(client, project_id, f"{suffix}-{relation_origin}-boundary-claim")
    assert claim.status_code == 200, claim.text
    return project_id, claim


@pytest.mark.parametrize("relation_origin", ["operator", "model"])
@pytest.mark.parametrize("maintenance", ["release", "expiry"])
def test_relation_projection_survives_maintenance_event_above_i_json_boundary(
    client, relation_origin: str, maintenance: str,
) -> None:
    maximum = 2**53 - 1
    project_id, claim = _claim_with_relation_history(
        client, relation_origin, maintenance
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?", (maximum, project_id)
        )
        if maintenance == "expiry":
            conn.execute(
                "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
                "WHERE execution_id = ?",
                (execution_id,),
            )

    if maintenance == "release":
        response = client.post(
            f"/projects/{project_id}/decisions/{execution_id}/release",
            headers=_identity_headers(claim, key=f"{relation_origin}-boundary-release"),
            json={"worker": "planner"},
        )
        assert response.status_code == 200, response.text

    detail = client.get(f"/projects/{project_id}")

    assert detail.status_code == 200, detail.text
    assert detail.json()["project"]["decide"] is None
    assert detail.json()["evidence"]["relations"]
    with db.get_conn() as conn:
        project_event_seq = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]
        execution_status = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()[0]
    assert project_event_seq == maximum + 1
    assert execution_status == ("cancelled" if maintenance == "release" else "expired")


@pytest.mark.parametrize("relation_origin", ["operator", "model"])
def test_relation_projection_accepts_sqlite_max_internal_event_ceiling(
    client, relation_origin: str,
) -> None:
    project_id, _claim_response = _claim_with_relation_history(
        client, relation_origin, "sqlite-max"
    )
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?",
            (2**63 - 1, project_id),
        )

    detail = client.get(f"/projects/{project_id}")

    assert detail.status_code == 200, detail.text
    assert detail.json()["evidence"]["relations"]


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
            [("v010", project_id, "ten", created_at), ("v002", project_id, "two", created_at),
             ("v020", project_id, "older", "2000-01-01T00:00:00Z")],
        )
        conn.executemany(
            "INSERT INTO hints (id, project_id, content, creator, created_at) VALUES (?, ?, ?, 'op', ?)",
            [("h010", project_id, "ten", created_at), ("h002", project_id, "two", created_at)],
        )
        project = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        conn.execute("PRAGMA reverse_unordered_selects = OFF")
        forward, forward_hash, detail = automation.build_decision_snapshot(conn, project)
        frozen, frozen_hash, frozen_detail = automation.build_decision_snapshot(conn, project, finding_insertion_ties=True)
        conn.execute("PRAGMA reverse_unordered_selects = ON")
        reversed_bytes, reversed_hash, reversed_detail = automation.build_decision_snapshot(conn, project)
        assert (frozen, frozen_hash, frozen_detail) == automation.build_decision_snapshot(
            conn, project, finding_insertion_ties=True,
        )

    assert forward == reversed_bytes
    assert forward_hash == reversed_hash == hashlib.sha256(forward).hexdigest()
    assert frozen_hash == hashlib.sha256(frozen).hexdigest()
    assert detail == reversed_detail
    assert [fact.id for fact in detail.facts] == ["origin", "f002", "f010"]
    assert [step.id for step in detail.steps] == ["s002", "s010"]
    assert [goal.id for goal in detail.goals] == ["g001", "g010"]
    assert [finding.id for finding in detail.findings] == ["v020", "v002", "v010"]
    assert [finding.id for finding in frozen_detail.findings] == ["v020", "v010", "v002"]
    assert [hint.id for hint in detail.hints] == ["h001", "h002", "h010"]
    assert detail.steps[0].from_ == ["f010", "origin"]
    assert detail.goals[1].from_ == ["f010", "origin"]

    ordinary = client.get(f"/projects/{project_id}")
    claim = _claim(client, project_id, "ordered-claim")
    snapshot = _snapshot(client, project_id, claim)
    assert ordinary.status_code == claim.status_code == snapshot.status_code == 200
    assert automation.canonical_json_bytes(ordinary.json()) == forward
    assert snapshot.content == frozen != forward
    # Restoring only the ID tie-break makes the frozen graph byte-identical to ordinary GET.
    snapshot_graph = snapshot.json()
    snapshot_graph["findings"].sort(key=lambda row: (row["created_at"], row["id"]))
    assert automation.canonical_json_bytes(snapshot_graph) == forward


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
def test_completion_terminalizes_decision_and_blocks_reopen_until_cleanup(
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
    reopen_path = f"/projects/{project_id}/reopen"
    reopen_body = {"description": "more", "creator": "operator"}
    assert client.post(reopen_path, json=reopen_body).status_code == 409
    confirm_test_execution_cleanup(client, project_id, old_claim)
    reopened = client.post(reopen_path, json=reopen_body)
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
    old_apply = _apply(
        client,
        project_id,
        old_claim,
        {"no_op": {"kind": "terminal_limitation", "code": "late", "description": "late"}},
        "old-apply-after-reopen",
    )
    assert old_heartbeat.status_code == old_release.status_code == 409
    assert old_apply.status_code == 409
    assert old_apply.json()["detail"]["code"] == "STALE_DECISION_FENCE"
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


def test_released_decision_followed_by_compatibility_claim_is_stale_not_corrupt(client) -> None:
    project_id = _create_project(client, title="released then compatibility")
    claim = _claim(client, project_id, "released-compat-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    released = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/release",
        headers=_identity_headers(claim, key="released-compat-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    compatibility = client.post(
        f"/projects/{project_id}/decide/claim",
        json={"worker": "legacy-planner", "trigger": "compatibility"},
    )
    assert compatibility.status_code == 200, compatibility.text

    stale = _apply(
        client, project_id, claim,
        {"no_op": {"kind": "terminal_limitation", "code": "late", "description": "late Apply"}},
        "released-compat-apply",
    )
    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"]["code"] == "STALE_DECISION_FENCE"


def test_shortened_heartbeat_lease_is_valid_when_exactly_committed(client) -> None:
    project_id = _create_project(client, title="shortened heartbeat lease")
    claim = _claim(client, project_id, "shortened-heartbeat-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute("UPDATE settings SET decide_timeout = 5 WHERE rowid = 1")
    heartbeat = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/heartbeat",
        headers=_identity_headers(claim, key="shortened-heartbeat"),
        json={"worker": "planner"},
    )
    assert heartbeat.status_code == 200, heartbeat.text
    assert heartbeat.headers["X-Rabbit-Lease-Expires-At"] < claim.headers["X-Rabbit-Lease-Expires-At"]

    applied = _apply(
        client, project_id, heartbeat,
        {"no_op": {"kind": "terminal_limitation", "code": "bounded", "description": "valid shortened lease"}},
        "shortened-heartbeat-apply",
    )
    assert applied.status_code == 200, applied.text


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


def test_apply_keeps_first_step_for_identical_goal_description_and_sorted_sources(client) -> None:
    project_id = _create_project(client, title="within-plan dedup")
    _install_candidate_fact(project_id, "peer")
    goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    claim = _claim(client, project_id)
    assert claim.status_code == 200, claim.text
    first = {
        "client_key": "first", "from": ["origin", "peer"], "description": "Count rows",
        "goal_id": goal_id, "priority": 1,
    }
    body = {"steps": [
        first,
        first | {"client_key": "duplicate", "from": ["peer", "origin"], "priority": 2},
        first | {"client_key": "different-text", "description": "Count rows "},
        first | {"client_key": "different-sources", "from": ["origin"]},
        first | {"client_key": "different-goal", "goal_id": None},
    ]}
    applied = _apply(client, project_id, claim, body)
    assert applied.status_code == 200, applied.text
    commit = applied.json()
    assert set(commit["created_steps"]) == {"first", "different-text", "different-sources", "different-goal"}
    assert commit["skipped_duplicate_step_keys"] == ["duplicate"]
    assert commit["planning_revision"] == _basis(claim)["planning_revision"] + 1
    steps = {step["id"]: step for step in client.get(f"/projects/{project_id}").json()["steps"]}
    assert set(steps) == set(commit["created_steps"].values())
    assert steps[commit["created_steps"]["first"]]["priority"] == 1

    validated, _identity = validate_plan_commit_response(
        commit, applied.headers, project_id=project_id,
        identity=DecisionIdentity.from_headers(claim.headers),
        delta=PlanDeltaRequest.model_validate({"basis": _basis(claim)} | body),
    )
    assert validated.skipped_duplicate_step_keys == ["duplicate"]


@pytest.mark.parametrize("closed_state", ["abandoned", "concluded"])
def test_apply_skips_a_step_from_a_prior_plan_only_while_it_is_open(client, closed_state: str) -> None:
    project_id = _create_project(client, title="prior-plan dedup")
    _install_candidate_fact(project_id, "peer")
    claim = _claim(client, project_id)
    assert claim.status_code == 200, claim.text
    open_step = {"client_key": "open", "from": ["origin", "peer"], "description": "Count rows"}
    closed_step = open_step | {"client_key": "closed", "description": "Count columns"}
    first = _apply(client, project_id, claim, {"steps": [open_step, closed_step]})
    assert first.status_code == 200, first.text
    first_ids = first.json()["created_steps"]
    assert "skipped_duplicate_step_keys" not in first.json()
    closed_id = first_ids["closed"]
    closed_url = f"/projects/{project_id}/steps/{closed_id}"
    if closed_state == "abandoned":
        closed = client.patch(closed_url, json={"abandoned": True})
    else:
        execute = _claim_execute(client, project_id, closed_id, "execute-closed")
        closed = client.post(
            f"{closed_url}/conclude",
            headers=_identity_headers(execute, key="conclude-closed"),
            json={"worker": "executor", "description": "Counted columns"},
        )
    assert closed.status_code == 200, closed.text

    later_claim = _claim(client, project_id, "later-claim")
    assert later_claim.status_code == 200, later_claim.text
    body = {"steps": [
        open_step | {"client_key": "repeat-open", "from": ["peer", "origin"]},
        closed_step | {"client_key": "repeat-closed"},
    ]}
    later = _apply(client, project_id, later_claim, body, "later-apply")
    assert later.status_code == 200, later.text
    commit = later.json()
    assert set(commit["created_steps"]) == {"repeat-closed"}
    assert commit["skipped_duplicate_step_keys"] == ["repeat-open"]
    steps = {step["id"]: step for step in client.get(f"/projects/{project_id}").json()["steps"]}
    assert set(steps) == set(first_ids.values()) | set(commit["created_steps"].values())
    if closed_state == "abandoned":
        assert steps[closed_id]["abandoned"]
    else:
        assert steps[closed_id]["concluded_at"] and steps[closed_id]["to"]

    replay = _apply(client, project_id, later_claim, body, "later-apply")
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == commit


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
    blocked = _apply(client, project_id, claim, {
        "steps": [{"client_key": "rolled-back", "from": ["origin"], "description": "rollback", "priority": 0}]
    })
    assert blocked.status_code == 409
    assert blocked.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"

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
def test_apply_requires_an_event_slot_for_knowledge_advance(client, advance) -> None:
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
    before = _fresh_apply_state(project_id, claim.headers["X-Rabbit-Execution-Id"])
    response = _apply(client, project_id, claim, {"step_updates": [{"id": step["id"], "priority": 1}]})
    if advance == "knowledge":
        assert response.status_code == 409, response.text
        assert response.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
        assert _fresh_apply_state(
            project_id, claim.headers["X-Rabbit-Execution-Id"]
        ) == before
        with db.get_conn() as conn:
            assert conn.execute(
                "SELECT priority FROM steps WHERE project_id = ? AND id = ?",
                (project_id, step["id"]),
            ).fetchone()[0] == 0
    else:
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["acknowledged_knowledge_revision"] == input_k
        assert body["acknowledged_decision_event_seq"] == input_e
        summary = client.get("/projects").json()[0]
        assert summary["decision_event_pending"] is True
        assert summary["event_seq"] == body["event_seq"]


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

    detail = client.get(f"/projects/{project_id}")
    assert detail.status_code == 200, detail.text
    assert detail.headers["X-Rabbit-Scheduling-Reconciliation-Required-Count"] == "65"
    assert detail.headers["X-Rabbit-Scheduling-Decision-Trigger"] == "none"
    assert len(detail.json()["reconciliation_required_step_ids"]) == 65
    assert detail.json()["availability_blockers"] == ["reconciliation_required", "no_admissible_frontier"]
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["progress_state"] == "attention_required"
    assert lifecycle.json()["autonomous_work_available"] is False
    assert lifecycle.json()["reconciliation_required_count"] == 65
    assert lifecycle.json()["availability_blockers"] == detail.json()["availability_blockers"]
    assert "reconciliation_required" in lifecycle.json()["resume_blockers"]
    assert scheduler_client.list_projects()[-1].event_seq == summary.event_seq

    # The bounded sample is the scheduler's barrier, not a new global
    # quarantine policy on otherwise valid direct claims or existing leases.
    direct = _claim_execute(client, project_id, legitimate.json()["id"], "explicit-valid-claim")
    assert direct.status_code == 200, direct.text
    running = client.get(f"/projects/{project_id}/lifecycle").json()
    assert running["progress_state"] == "running" and running["autonomous_work_available"] is True
    assert running["availability_blockers"] == ["reconciliation_required"]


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
    retained = client.post(
        f"/projects/{final_project}/steps",
        json={"from": ["origin"], "description": "inert after completion", "priority": 0, "creator": "operator"},
    ).json()
    final_claim = _claim(client, final_project)
    final = _apply(client, final_project, final_claim, {
        "completion": {"goal_id": "g001", "from": ["origin"], "description": "all done"}
    })
    assert final.status_code == 200, final.text
    assert final.json()["project"]["status"] == "completed"
    assert final.json()["project"]["project_epoch"] == 1
    retained_after = client.get(f"/projects/{final_project}").json()["steps"]
    assert next(step for step in retained_after if step["id"] == retained["id"]) == retained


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
    assert oversized.json()["detail"]["code"] == "PLAN_DELTA_TOO_LARGE"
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
    confirm_test_execution_cleanup(client, project_id, claim)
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


@contextmanager
def seed_historical_execute_decision_overlap(execution_id: str):
    """Freeze a Decision as older servers could, then restore the in-flight Execute."""
    with db.get_conn() as conn:
        hidden = conn.execute(
            "UPDATE executions SET status = 'cancelled' WHERE execution_id = ? "
            "AND kind = 'execute' AND status = 'claimed'",
            (execution_id,),
        )
        assert hidden.rowcount == 1
    try:
        yield
    finally:
        with db.get_conn() as conn:
            restored = conn.execute(
                "UPDATE executions SET status = 'claimed' WHERE execution_id = ? AND status = 'cancelled'",
                (execution_id,),
            )
            assert restored.rowcount == 1


def _claim_historical_overlap(client: TestClient, project_id: str, execute, key: str):
    with seed_historical_execute_decision_overlap(execute.headers["X-Rabbit-Execution-Id"]):
        decision = _claim(client, project_id, key)
    assert decision.status_code == 200, decision.text
    return decision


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


def test_fresh_execute_claim_is_rejected_without_mutation_during_active_decision(client) -> None:
    project_id = _create_project(client, title="active decision execute fence")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "must wait", "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, "active-decision-before-execute")
    assert decision.status_code == 200, decision.text
    with db.get_conn() as conn:
        before = (
            tuple(conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT generation, active_execution_id, worker FROM steps "
                "WHERE project_id = ? AND id = ?",
                (project_id, step["id"]),
            ).fetchone()),
            conn.execute(
                "SELECT COUNT(*) FROM executions WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
        )

    rejected = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim",
        headers={"Idempotency-Key": "execute-must-not-cross-active-decision"},
        json={"worker": "executor"},
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "ACTIVE_DECISION"
    with db.get_conn() as conn:
        after = (
            tuple(conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT generation, active_execution_id, worker FROM steps "
                "WHERE project_id = ? AND id = ?",
                (project_id, step["id"]),
            ).fetchone()),
            conn.execute(
                "SELECT COUNT(*) FROM executions WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
        )
    assert after == before


def test_fresh_execute_claim_materializes_expired_decision_under_same_lock(client) -> None:
    project_id = _create_project(client, title="expired decision execute fence")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "continue", "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, "expired-decision-before-execute")
    assert decision.status_code == 200, decision.text
    decision_id = decision.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (decision_id,),
        )

    execute = _claim_execute(
        client, project_id, step["id"], "execute-after-decision-expiry"
    )

    with db.get_conn() as conn:
        expired = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?",
            (decision_id,),
        ).fetchone()
        project = conn.execute(
            "SELECT decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        expiry_events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? "
            "AND execution_id = ? AND type = 'decision.expired'",
            (project_id, decision_id),
        ).fetchone()[0]
    assert tuple(expired) == ("expired", "lease_expired")
    assert project["decide_worker"] is None
    assert expiry_events == 1
    assert execute.headers["X-Rabbit-Execution-Id"] != decision_id


def test_decision_claim_replays_committed_receipt_with_active_execute(client) -> None:
    project_id = _create_project(client, title="replay Decision claim during Execute")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "work to Execute", "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, "decision-before-execute")
    assert decision.status_code == 200, decision.text
    released = client.post(
        f"/projects/{project_id}/decisions/{decision.headers['X-Rabbit-Execution-Id']}/release",
        headers=_identity_headers(decision, key="release-before-execute"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    _claim_execute(client, project_id, step["id"], "execute-after-decision")

    replay = _claim(client, project_id, "decision-before-execute")
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert _identity_headers(replay) == _identity_headers(decision)
    assert replay.json() == decision.json()


def test_apply_frontier_uses_live_execute_quarantine_state(client) -> None:
    project_id = _create_project(client, title="quarantined work remains")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "only work", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "quarantine-execute")
    decision = _claim_historical_overlap(client, project_id, execute, "quarantine-decision")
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
    running_execute = _claim_execute(client, running_project, running_step["id"], "running-execute")
    running_decision = _claim_historical_overlap(client, running_project, running_execute, "running-decision")
    accepted = _apply(
        client,
        running_project,
        running_decision,
        {"no_op": {"kind": "work_remains"}},
        "running-work-remains",
    )
    assert accepted.status_code == 200, accepted.text


def test_fresh_decision_can_replace_step_quarantined_before_snapshot(client) -> None:
    project_id = _create_project(client, title="replace pre-snapshot quarantine")
    lost = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "lost work", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, lost["id"], "pre-freeze-execute")
    released = _release_execute(
        client, project_id, lost["id"], execute, "pre-freeze-release"
    )
    assert released.status_code == 200, released.text

    decision = _claim(client, project_id, "post-quarantine-decision")
    assert decision.status_code == 200, decision.text
    frozen = _snapshot(client, project_id, decision)
    assert frozen.status_code == 200, frozen.text
    snapshot = ProjectDetail.model_validate_json(frozen.content, strict=True)
    assert snapshot.reconciliation_required_step_ids == [lost["id"]]
    assert lost["id"] in {step.id for step in snapshot.steps}
    identity = DecisionIdentity.from_headers(decision.headers)
    context = derive_decision_context_pin(
        frozen.content,
        identity,
        project_id=project_id,
        project_created_at=snapshot.project.created_at,
    ).context
    assert lost["id"] in {step.id for step in context.graph.steps}
    assert lost["id"] in context.index.included.steps
    assert lost["id"] not in {
        step_id
        for group in context.focus.open_steps_by_goal
        for step_id in group.step_ids
    }

    body = {"steps": [{
        "client_key": "replacement",
        "from": ["origin"],
        "description": "replacement work",
        "priority": 0,
    }]}
    key = "post-quarantine-replacement"
    applied = _apply(client, project_id, decision, body, key)

    assert applied.status_code == 200, applied.text
    assert set(applied.json()["created_steps"]) == {"replacement"}
    assert _snapshot(client, project_id, decision).content == frozen.content
    replay = _apply(client, project_id, decision, body, key)
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == applied.content


def test_reopened_historical_quarantine_does_not_block_fresh_decision(client) -> None:
    project_id = _create_project(client, title="reopened historical quarantine")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "old work", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "reopen-history-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "reopen-history-release"
    ).status_code == 200
    confirm_test_execution_cleanup(client, project_id, execute)
    goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    completed = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "done", "worker": "decider"},
    )
    assert completed.status_code == 200, completed.text
    reopened = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "new review", "creator": "operator"},
    )
    assert reopened.status_code == 200, reopened.text

    decision = _claim(client, project_id, "reopen-history-decision")
    applied = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement after Reopen",
            "priority": 0,
        }]},
        "reopen-history-apply",
    )

    assert applied.status_code == 200, applied.text


@pytest.mark.parametrize(
    ("later_completion", "cancel_decision", "tamper"),
    [
        pytest.param(False, False, None, id="earlier-only"),
        pytest.param(True, False, None, id="earlier-and-later"),
        pytest.param(True, False, "completion-actor", id="changed-bound-completion-actor"),
        pytest.param(True, False, "delete-completion", id="deleted-bound-completion"),
        pytest.param(True, True, None, id="same-batch-decision-cancellation"),
        pytest.param(True, True, "batch-actor", id="changed-batch-actor"),
        pytest.param(True, True, "batch-timestamp", id="changed-batch-timestamp"),
        pytest.param(True, True, "batch-type", id="intervening-unrelated-event"),
        pytest.param(True, True, "batch-kind", id="decision-as-execute"),
        pytest.param(True, True, "batch-step", id="unexpected-decision-step"),
        pytest.param(True, True, "batch-duplicate", id="duplicate-decision-member"),
    ],
)
def test_reopened_execute_cancellation_binds_final_goal_completed_in_same_second(
    client, monkeypatch, later_completion, cancel_decision, tamper,
) -> None:
    from cairn.server.routers import goals as goals_router

    project_id = _create_project(client, title="same-second Goal completions")
    root = f"/projects/{project_id}"
    goal_id = client.get(root).json()["goals"][0]["id"]
    child = client.post(
        f"{root}/goals",
        json={"description": "sub-goal", "parent_goal_id": goal_id, "creator": "operator"},
    )
    assert child.status_code == 201, child.text
    step = client.post(
        f"{root}/steps",
        json={"from": ["origin"], "description": "old work", "priority": 0, "creator": "operator"},
    )
    assert step.status_code == 201, step.text
    execute = _claim_execute(client, project_id, step.json()["id"], "same-second-execute")
    prior_decision = (
        _claim_historical_overlap(client, project_id, execute, "same-batch-decision")
        if cancel_decision else None
    )
    completion_second = utcnow()
    monkeypatch.setattr(goals_router, "utcnow", lambda: completion_second)
    completed_goal_ids = [child.json()["id"], goal_id]
    if tamper == "batch-duplicate":
        record_event = automation._record_decision_event

        def duplicate_decision_cancelled(conn, **kwargs):
            seq = record_event(conn, **kwargs)
            if kwargs["event_type"] == "decision.cancelled":
                record_event(conn, **kwargs)
            return seq

        monkeypatch.setattr(automation, "_record_decision_event", duplicate_decision_cancelled)
    with _operator_client() as operator:
        for completed_goal_id in completed_goal_ids:
            completed = operator.post(
                f"{root}/goals/{completed_goal_id}/complete",
                json={"from": ["origin"], "description": "done", "worker": "operator"},
            )
            assert completed.status_code == 200, completed.text
        confirm_test_execution_cleanup(client, project_id, execute)
        if prior_decision is not None:
            confirm_test_execution_cleanup(client, project_id, prior_decision)
        reopened = client.post(f"{root}/reopen", json={"description": "new review", "creator": "operator"})
        assert reopened.status_code == 200, reopened.text
        if later_completion:
            fresh_root = next(goal for goal in client.get(root).json()["goals"] if goal["status"] == "active")
            later = client.post(f"{root}/goals", json={
                "description": "new sub-goal", "parent_goal_id": fresh_root["id"], "creator": "operator",
            })
            assert later.status_code == 201, later.text
            later_id = later.json()["id"]
            completed = operator.post(f"{root}/goals/{later_id}/complete", json={
                "from": ["origin"], "description": "also done", "worker": "operator",
            })
            assert completed.status_code == 200, completed.text
            completed_goal_ids.append(later_id)

    with db.get_conn() as conn:
        completions = conn.execute(
            "SELECT event_seq, created_at, actor_id, payload_json FROM events WHERE project_id = ? "
            "AND type = 'goal.completed' ORDER BY event_seq",
            (project_id,),
        ).fetchall()
        batch = conn.execute(
            "SELECT event_seq, type FROM events WHERE project_id = ? "
            "AND type IN ('execution.cancelled', 'decision.cancelled') ORDER BY event_seq",
            (project_id,),
        ).fetchall()
    assert [event["type"] for event in batch] == (
        ["execution.cancelled"] + ["decision.cancelled"] * (int(cancel_decision) + int(tamper == "batch-duplicate"))
    )
    assert completions[1]["event_seq"] == batch[-1]["event_seq"] + 1
    assert [event["created_at"] for event in completions] == [completion_second] * len(completed_goal_ids)
    assert len({event["actor_id"] for event in completions}) == 1
    assert [json.loads(event["payload_json"])["goal_id"] for event in completions] == completed_goal_ids
    decision = _claim(client, project_id, "same-second-decision")
    assert decision.status_code == 200, decision.text

    if tamper not in {None, "batch-duplicate"}:
        with db.get_conn() as conn:
            if tamper == "delete-completion":
                updated = conn.execute(
                    "DELETE FROM events WHERE project_id = ? AND event_seq = ?",
                    (project_id, completions[1]["event_seq"]),
                )
            else:
                column, value, event_seq = {
                    "completion-actor": ("actor_id", "user:mismatched", completions[1]["event_seq"]),
                    "batch-actor": ("actor_id", "user:mismatched", batch[-1]["event_seq"]),
                    "batch-timestamp": ("created_at", "2000-01-01T00:00:00Z", batch[-1]["event_seq"]),
                    "batch-type": ("type", "goal.updated", batch[-1]["event_seq"]),
                    "batch-kind": ("type", "execution.cancelled", batch[-1]["event_seq"]),
                    "batch-step": ("payload_json", json.dumps({"reason": "project_completed", "step_id": step.json()["id"]}), batch[-1]["event_seq"]),
                }[tamper]
                updated = conn.execute(
                    f"UPDATE events SET {column} = ? WHERE project_id = ? AND event_seq = ?",
                    (value, project_id, event_seq),
                )
            assert updated.rowcount == 1

    applied = _apply(client, project_id, decision, {"steps": [{
        "client_key": "replacement",
        "from": ["origin"],
        "description": "replacement after Reopen",
        "priority": 0,
    }]}, "same-second-apply")

    if tamper is not None:
        assert applied.status_code == 409, applied.text
        assert applied.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    else:
        assert applied.status_code == 200, applied.text
        assert set(applied.json()["created_steps"]) == {"replacement"}


@pytest.mark.parametrize("damage", ["borrow-later", "swap-terminals", "duplicate-earlier"])
def test_completion_cancellation_rejects_cross_cycle_decision_member(client, monkeypatch, damage):
    from cairn.server.routers import goals as goals_router

    project_id = _create_project(client, title="two completion batches")
    root = f"/projects/{project_id}"
    goal_id = client.get(root).json()["goals"][0]["id"]
    step = client.post(f"{root}/steps", json={
        "from": ["origin"], "description": "old work", "creator": "operator",
    })
    assert step.status_code == 201, step.text
    execute = _claim_execute(client, project_id, step.json()["id"], "old-execute")
    with db.get_conn() as conn:
        claim_clock = automation._now_and_expiry(automation.get_decide_timeout(conn))
    monkeypatch.setattr(automation, "_now_and_expiry", lambda _: claim_clock)
    monkeypatch.setattr(goals_router, "utcnow", lambda: claim_clock[0])
    decision_ids = []
    for cycle in (1, 2):
        decision = (
            _claim_historical_overlap(client, project_id, execute, "decision-1")
            if cycle == 1 else _claim(client, project_id, "decision-2")
        )
        assert decision.status_code == 200, decision.text
        decision_ids.append(decision.headers["X-Rabbit-Execution-Id"])
        completed = client.post(f"{root}/goals/{goal_id}/complete", json={
            "from": ["origin"], "description": "done", "worker": "operator",
        })
        assert completed.status_code == 200, completed.text
        if cycle == 1:
            confirm_test_execution_cleanup(client, project_id, execute)
        confirm_test_execution_cleanup(client, project_id, decision)
        reopened = client.post(f"{root}/reopen", json={"description": "more", "creator": "operator"})
        assert reopened.status_code == 200, reopened.text

    decision = _claim(client, project_id, "review-two-completions")
    assert decision.status_code == 200, decision.text
    first_id, second_id = decision_ids
    first_member, second_member = {
        "borrow-later": (second_id, second_id),
        "swap-terminals": (second_id, first_id),
        "duplicate-earlier": (first_id, first_id),
    }[damage]
    with db.get_conn() as conn:
        # Both rows have the same actor, timestamp, type, payload and terminal state.
        # Swapping leaves each terminal unique; duplicating the earlier ID leaves its claim in order.
        updated = conn.execute(
            "UPDATE events SET execution_id=CASE WHEN execution_id=? THEN ? ELSE ? END "
            "WHERE project_id=? AND type='decision.cancelled'",
            (first_id, first_member, second_member, project_id),
        )
        assert updated.rowcount == 2

    rejected = _apply(client, project_id, decision, {"steps": [{
        "client_key": "later", "from": ["origin"], "description": "review history",
    }]})
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"


@pytest.mark.parametrize(
    ("completion_route", "tamper_completion"),
    [
        pytest.param("project", None, id="project-complete"),
        pytest.param("goal", None, id="goal-complete"),
        pytest.param("goal", ("actor_id", "user:mismatched"), id="mismatched-completion-actor"),
        pytest.param("goal", ("payload_json", "{}"), id="empty-completion-payload"),
        pytest.param("project", ("payload_json", '{"action":"complete","goal_id":"g001"}'), id="missing-source-facts"),
        *[
            pytest.param("goal", ("payload_json", json.dumps({
                "action": "complete", "goal_id": "g001", "source_facts": sources,
            })), id=f"invalid-source-facts-{case}")
            for case, sources in (
                ("type", "origin"), ("count-type", {"total_count": True, "sample": ["origin"]}),
                ("empty", {"total_count": 0, "sample": []}),
                ("short", {"total_count": 2, "sample": ["origin"]}),
                ("unordered", {"total_count": 2, "sample": ["origin", "f001"]}),
                ("duplicate", {"total_count": 2, "sample": ["origin", "origin"]}),
                ("sample-type", {"total_count": 1, "sample": [1]}),
                ("oversize", {"total_count": 33, "sample": [f"f{i:03}" for i in range(33)]}),
                ("extra-key", {"total_count": 1, "sample": ["origin"], "extra": 0}),
            )
        ],
        pytest.param("project", ("payload_json", json.dumps({
            "action": "complete", "goal_id": "g001", "source_facts": {"total_count": 1, "sample": ["origin"]}, "extra": 0,
        })), id="extra-completion-key"),
        pytest.param(
            "goal", ("payload_json", '{"action":"complete","goal_id":"g001","goal_id":"g001"}'),
            id="duplicate-completion-payload-member",
        ),
        *[
            pytest.param(
                "goal", ("payload_json", '{"action":"complete","goal_id":"g001","source_facts":' + constant + '}'),
                id=f"non-json-completion-constant-{constant}",
            )
            for constant in ("NaN", "Infinity", "-Infinity")
        ],
    ],
)
def test_reopened_execute_cancellation_requires_matching_goal_completion(
    client, completion_route, tamper_completion,
) -> None:
    project_id = _create_project(client, title="reopened after cancelling Execute")
    project_path = f"/projects/{project_id}"
    added_step = client.post(
        f"{project_path}/steps",
        json={"from": ["origin"], "description": "old work", "priority": 0, "creator": "operator"},
    )
    assert added_step.status_code == 201, added_step.text
    step_id = added_step.json()["id"]
    execute = _claim_execute(client, project_id, step_id, "complete-claimed-execute")
    completion_path = f"{project_path}/complete"
    if completion_route == "goal":
        goal_id = client.get(project_path).json()["goals"][0]["id"]
        completion_path = f"{project_path}/goals/{goal_id}/complete"

    # Complete as the operator, not the dispatcher that owns the Execute claim.
    with _operator_client() as operator:
        completed = operator.post(
            completion_path,
            json={"from": ["origin"], "description": "done", "worker": "operator"},
        )
    assert completed.status_code == 200, completed.text
    confirm_test_execution_cleanup(client, project_id, execute)
    reopened = client.post(
        f"{project_path}/reopen",
        json={"description": "new review", "creator": "operator"},
    )
    assert reopened.status_code == 200, reopened.text
    decision = _claim(client, project_id, "decision-after-completion-cancellation")
    assert decision.status_code == 200, decision.text
    assert _snapshot(client, project_id, decision).json()["reconciliation_required_step_ids"] == [step_id]

    if tamper_completion is not None:
        column, value = tamper_completion
        with db.get_conn() as conn:
            updated = conn.execute(
                f"UPDATE events SET {column} = ? WHERE project_id = ? "
                "AND execution_id IS NULL AND type = 'goal.completed'",
                (value, project_id),
            )
            assert updated.rowcount == 1

    applied = _apply(
        client, project_id, decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement after Reopen",
            "priority": 0,
        }]},
        "apply-after-completion-cancellation",
    )

    if tamper_completion is not None:
        assert applied.status_code == 409, applied.text
        assert applied.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    else:
        assert applied.status_code == 200, applied.text
        assert set(applied.json()["created_steps"]) == {"replacement"}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("method", "GET"),
        ("status_code", 500),
        ("planning_revision", None),
        ("event_payload", None),
    ],
)
def test_reopened_historical_quarantine_rejects_damaged_release_envelope(
    client,
    field: str,
    value: str | int | None,
) -> None:
    project_id = _create_project(client, title="damaged reopened release")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "old work", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "damaged-reopen-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "damaged-reopen-release"
    ).status_code == 200
    confirm_test_execution_cleanup(client, project_id, execute)
    goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    assert client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "done", "worker": "decider"},
    ).status_code == 200
    assert client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "new review", "creator": "operator"},
    ).status_code == 200
    decision = _claim(client, project_id, "damaged-reopen-decision")
    decision_id = decision.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        before_steps = conn.execute(
            "SELECT COUNT(*) FROM steps WHERE project_id = ?", (project_id,),
        ).fetchone()[0]
        release_path = f"/projects/{project_id}/steps/{step['id']}/release"
        if field == "event_payload":
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? "
                "AND execution_id = ? AND type = 'execution.cancelled'",
                (
                    json.dumps(
                        {"step_id": step["id"], "reason": "dispatcher_release"},
                        separators=(",", ":"),
                        sort_keys=True,
                    ),
                    project_id,
                    execute.headers["X-Rabbit-Execution-Id"],
                ),
            )
        elif field == "planning_revision":
            stored = conn.execute(
                "SELECT response_meta_json FROM receipts "
                "WHERE execution_id = ? AND path = ?",
                (execute.headers["X-Rabbit-Execution-Id"], release_path),
            ).fetchone()
            metadata = json.loads(stored["response_meta_json"])
            metadata["planning_revision"] = conn.execute(
                "SELECT planning_revision FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()[0] + 1
            conn.execute(
                "UPDATE receipts SET response_meta_json = ? "
                "WHERE execution_id = ? AND path = ?",
                (
                    json.dumps(metadata, separators=(",", ":"), sort_keys=True),
                    execute.headers["X-Rabbit-Execution-Id"],
                    release_path,
                ),
            )
        else:
            conn.execute(
                f"UPDATE receipts SET {field} = ? WHERE execution_id = ? AND path = ?",
                (value, execute.headers["X-Rabbit-Execution-Id"], release_path),
            )

    rejected = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement after Reopen",
            "priority": 0,
        }]},
        f"damaged-reopen-apply-{field}",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM steps WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == before_steps
        assert conn.execute(
            "SELECT 1 FROM receipts WHERE execution_id = ? AND path = ?",
            (decision_id, f"/projects/{project_id}/decisions/{decision_id}/apply"),
        ).fetchone() is None
        assert conn.execute(
            "SELECT 1 FROM events WHERE project_id = ? "
            "AND execution_id = ? AND type = 'decision.applied'",
            (project_id, decision_id),
        ).fetchone() is None


def test_frozen_quarantine_cannot_be_cleared_without_committed_disposition(
    client,
) -> None:
    project_id = _create_project(client, title="silent quarantine clear")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "lost", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "silent-clear-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "silent-clear-release"
    ).status_code == 200
    decision = _claim(client, project_id, "silent-clear-decision")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET reconciliation_required = 0 WHERE project_id = ? AND id = ?",
            (project_id, step["id"]),
        )

    rejected = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        "silent-clear-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"


def test_frozen_quarantine_requires_intact_execute_release_receipt(client) -> None:
    project_id = _create_project(client, title="damaged quarantine release")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "lost", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "damaged-release-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "damaged-release-command"
    ).status_code == 200
    decision = _claim(client, project_id, "damaged-release-decision")
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM receipts WHERE execution_id = ? AND path = ?",
            (
                execute.headers["X-Rabbit-Execution-Id"],
                f"/projects/{project_id}/steps/{step['id']}/release",
            ),
        )

    rejected = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        "damaged-release-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"


@pytest.mark.parametrize(
    "variant",
    [
        "intact",
        "event_hash",
        "missing_receipt",
        "timestamp",
        "successor",
        "successor_finished",
        "successor_concluded",
        "successor_concluded_heartbeat",
        "successor_concluded_enriched",
        "successor_concluded_migrated_v9",
        "successor_concluded_migrated_v9_fact_producer",
        "successor_concluded_migrated_v9_nonadvancing_revision",
        "successor_concluded_receipt_revision",
        "successor_concluded_boolean_data",
        "successor_finished_missing_receipt",
        "successor_finished_missing_claim_receipt",
        "successor_finished_claim_method",
        "successor_finished_claim_status",
        "successor_finished_finish_method",
        "successor_finished_finish_status",
        "successor_finished_coherent_hash",
        "successor_finished_fact_producer",
        "successor_released",
        "successor_released_heartbeat",
        "successor_released_migrated_v9",
        "successor_released_missing_receipt",
        "successor_declined",
        "successor_declined_missing_receipt",
    ],
)
def test_frozen_quarantine_exact_reconciliation_is_stale_not_corrupt(
    client,
    variant: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_id = _create_project(client, title="frozen quarantine reconciled")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "lost", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "frozen-reconcile-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "frozen-reconcile-release"
    ).status_code == 200
    decision = _claim(client, project_id, "frozen-reconcile-decision")
    stopped = client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": "frozen-reconcile-stop",
            "X-Rabbit-Expected-Project-Epoch": "0",
        },
        json={"status": "stopped"},
    )
    assert stopped.status_code == 200, stopped.text
    execution_id = execute.headers["X-Rabbit-Execution-Id"]
    terminal = client.post(
        f"/projects/{project_id}/executions/{execution_id}/events",
        headers=_identity_headers(execute, key="frozen-reconcile-terminal"),
        json={
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "payload": {
                "outcome": "lost",
                "exit_code": None,
                "reason": "test execution terminated",
            },
        },
    )
    assert terminal.status_code == 200, terminal.text
    cleanup = client.post(
        f"/projects/{project_id}/executions/{execution_id}/events",
        headers=_identity_headers(execute, key="frozen-reconcile-cleanup"),
        json={
            "runtime_seq": 2,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": "trusted-supervisor",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "authoritative test evidence",
            },
        },
    )
    assert cleanup.status_code == 200, cleanup.text
    operator = _operator_client()
    reconciled = operator.post(
        f"/projects/{project_id}/steps/{step['id']}/retry-approval",
        headers={
            "Idempotency-Key": "frozen-reconcile-approval",
            "X-Rabbit-Expected-Project-Epoch": "1",
            "X-Rabbit-Execution-Id": execution_id,
            "X-Rabbit-Generation": execute.headers["X-Rabbit-Generation"],
        },
        json={"note": "Reviewed exact interrupted execution."},
    )
    assert reconciled.status_code == 200, reconciled.text

    if variant in {"event_hash", "timestamp"}:
        with db.get_conn() as conn:
            event = conn.execute(
                "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
                "AND type = 'step.reconciled'",
                (project_id,),
            ).fetchone()
            if variant == "event_hash":
                payload = json.loads(event["payload_json"])
                payload["request_hash"] = "0" * 64
                conn.execute(
                    "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
                    (
                        json.dumps(payload, separators=(",", ":"), sort_keys=True),
                        project_id,
                        event["event_seq"],
                    ),
                )
            else:
                conn.execute(
                    "UPDATE events SET created_at = 'invalid' "
                    "WHERE project_id = ? AND event_seq = ?",
                    (project_id, event["event_seq"]),
                )
    elif variant == "missing_receipt":
        with db.get_conn() as conn:
            conn.execute(
                "DELETE FROM receipts WHERE project_id = ? AND path = ?",
                (
                    project_id,
                    f"/projects/{project_id}/steps/{step['id']}/retry-approval",
                ),
            )
    elif variant in {
        "successor",
        "successor_finished",
        "successor_concluded",
        "successor_concluded_heartbeat",
        "successor_concluded_enriched",
        "successor_concluded_migrated_v9",
        "successor_concluded_migrated_v9_fact_producer",
        "successor_concluded_migrated_v9_nonadvancing_revision",
        "successor_concluded_receipt_revision",
        "successor_concluded_boolean_data",
        "successor_finished_missing_receipt",
        "successor_finished_missing_claim_receipt",
        "successor_finished_claim_method",
        "successor_finished_claim_status",
        "successor_finished_finish_method",
        "successor_finished_finish_status",
        "successor_finished_coherent_hash",
        "successor_finished_fact_producer",
        "successor_released",
        "successor_released_heartbeat",
        "successor_released_migrated_v9",
        "successor_released_missing_receipt",
        "successor_declined",
        "successor_declined_missing_receipt",
    }:
        decision_execution_id = decision.headers["X-Rabbit-Execution-Id"]
        decision_cleanup = client.post(
            f"/projects/{project_id}/executions/{decision_execution_id}/events",
            headers=_identity_headers(decision, key="frozen-reconcile-decision-cleanup"),
            json={
                "runtime_seq": 1,
                "type": "cleanup_confirmed",
                "payload": {
                    "supervisor_id": "trusted-supervisor",
                    "processes_remaining": 0,
                    "reaped": True,
                    "pipes_drained": True,
                    "note": "authoritative decision cleanup evidence",
                },
            },
        )
        assert decision_cleanup.status_code == 200, decision_cleanup.text
        resumed = client.put(
            f"/projects/{project_id}/status",
            headers={
                "Idempotency-Key": "frozen-reconcile-resume",
                "X-Rabbit-Expected-Project-Epoch": "1",
            },
            json={"status": "active"},
        )
        assert resumed.status_code == 200, resumed.text
        successor = _claim_execute(
            client, project_id, step["id"], "frozen-reconcile-successor"
        )
        assert int(successor.headers["X-Rabbit-Generation"]) == int(
            reconciled.headers["X-Rabbit-Generation"]
        ) + 1
        if variant.startswith("successor_concluded"):
            if variant == "successor_concluded_heartbeat":
                time.sleep(1.05)
                heartbeat = client.post(
                    f"/projects/{project_id}/steps/{step['id']}/heartbeat",
                    headers=_identity_headers(
                        successor, key="frozen-successor-heartbeat",
                    ),
                    json={"worker": "executor"},
                )
                assert heartbeat.status_code == 200, heartbeat.text
                assert heartbeat.headers["X-Rabbit-Lease-Expires-At"] != (
                    successor.headers["X-Rabbit-Lease-Expires-At"]
                )
            conclude_body: dict[str, object] = {
                "worker": "executor",
                "description": "successor result",
            }
            if variant in {
                "successor_concluded_enriched",
                "successor_concluded_boolean_data",
                "successor_concluded_migrated_v9",
                "successor_concluded_migrated_v9_fact_producer",
                "successor_concluded_migrated_v9_nonadvancing_revision",
            }:
                conclude_body["finding"] = {
                    "title": "successor finding",
                    "description": "bounded successor evidence",
                    "severity": "high",
                    "kind": "security_vulnerability",
                    "data": {"value": 1},
                }
            conclude_path = f"/projects/{project_id}/steps/{step['id']}/conclude"
            concluded = client.post(
                conclude_path,
                headers=_identity_headers(successor, key="frozen-successor-conclude"),
                json=conclude_body,
            )
            assert concluded.status_code == 200, concluded.text
            if variant.startswith("successor_concluded_migrated_v9"):
                legacy_conclude_body = json.loads(json.dumps(conclude_body))
                legacy_conclude_body["finding"]["fact_id"] = "origin"
                legacy_request_hash = canonical_request_hash(
                    method="POST",
                    path=conclude_path,
                    body=legacy_conclude_body,
                    identity={
                        "execution_id": successor.headers["X-Rabbit-Execution-Id"],
                        "project_epoch": int(successor.headers["X-Rabbit-Project-Epoch"]),
                        "generation": int(successor.headers["X-Rabbit-Generation"]),
                    },
                    expected_planning_revision=None,
                )
                with db.get_conn() as conn:
                    updated = conn.execute(
                        "UPDATE receipts SET request_hash = ? "
                        "WHERE execution_id = ? AND path = ?",
                        (
                            legacy_request_hash,
                            successor.headers["X-Rabbit-Execution-Id"],
                            conclude_path,
                        ),
                    )
                    if variant.endswith("_nonadvancing_revision"):
                        conn.execute(
                            "UPDATE receipts SET response_meta_json = "
                            "json_set(response_meta_json, '$.knowledge_revision', ?, "
                            "'$.planning_revision', ?) "
                            "WHERE execution_id = ? AND path = ?",
                            (
                                int(successor.headers["X-Rabbit-Knowledge-Revision"]),
                                int(successor.headers["X-Rabbit-Planning-Revision"]),
                                successor.headers["X-Rabbit-Execution-Id"],
                                conclude_path,
                            ),
                        )
                    if variant.endswith("_fact_producer"):
                        conn.execute(
                            "UPDATE facts SET producer_execution_id = NULL "
                            "WHERE project_id = ? AND id = ?",
                            (project_id, concluded.json()["fact"]["id"]),
                        )
                assert updated.rowcount == 1
                conclude_body = legacy_conclude_body
            elif variant == "successor_concluded_enriched":
                from cairn.server.report_agent_service import _apply_enrichments

                _apply_enrichments(project_id, [{
                    "finding_id": concluded.json()["finding"]["id"],
                    "title": "enriched report title",
                    "evidence_status": "complete",
                }])
            elif variant == "successor_concluded_receipt_revision":
                with db.get_conn() as conn:
                    stored = conn.execute(
                        "SELECT response_meta_json FROM receipts "
                        "WHERE execution_id = ? AND path = ?",
                        (successor.headers["X-Rabbit-Execution-Id"], conclude_path),
                    ).fetchone()
                    metadata = json.loads(stored["response_meta_json"])
                    metadata["knowledge_revision"] -= 1
                    conn.execute(
                        "UPDATE receipts SET response_meta_json = ? "
                        "WHERE execution_id = ? AND path = ?",
                        (
                            json.dumps(metadata, separators=(",", ":"), sort_keys=True),
                            successor.headers["X-Rabbit-Execution-Id"],
                            conclude_path,
                        ),
                    )
            elif variant == "successor_concluded_boolean_data":
                with db.get_conn() as conn:
                    finding_id = concluded.json()["finding"]["id"]
                    conn.execute(
                        "UPDATE findings SET data_json = ? "
                        "WHERE project_id = ? AND id = ?",
                        (json.dumps({"value": True}), project_id, finding_id),
                    )
        elif variant.startswith("successor_finished"):
            fact = client.post(
                f"/projects/{project_id}/steps/{step['id']}/facts",
                headers=_identity_headers(successor, key="frozen-successor-fact"),
                json={
                    "description": "successor result",
                    "kind": "inference",
                    "source_fact_ids": ["origin"],
                    "artifact_ids": [],
                },
            )
            assert fact.status_code == 200, fact.text
            finished = client.post(
                f"/projects/{project_id}/steps/{step['id']}/finish",
                headers=_identity_headers(successor, key="frozen-successor-finish"),
                json={"outcome_fact_id": fact.json()["id"]},
            )
            assert finished.status_code == 200, finished.text
            if variant != "successor_finished":
                successor_execution_id = successor.headers["X-Rabbit-Execution-Id"]
                claim_path = f"/projects/{project_id}/steps/{step['id']}/claim"
                finish_path = f"/projects/{project_id}/steps/{step['id']}/finish"
                with db.get_conn() as conn:
                    if variant == "successor_finished_missing_receipt":
                        conn.execute(
                            "DELETE FROM receipts WHERE execution_id = ? AND path = ?",
                            (successor_execution_id, finish_path),
                        )
                    elif variant == "successor_finished_missing_claim_receipt":
                        conn.execute(
                            "DELETE FROM receipts WHERE execution_id = ? AND path = ?",
                            (successor_execution_id, claim_path),
                        )
                    elif variant == "successor_finished_claim_method":
                        conn.execute(
                            "UPDATE receipts SET method = 'GET' "
                            "WHERE execution_id = ? AND path = ?",
                            (successor_execution_id, claim_path),
                        )
                    elif variant == "successor_finished_claim_status":
                        conn.execute(
                            "UPDATE receipts SET status_code = 500 "
                            "WHERE execution_id = ? AND path = ?",
                            (successor_execution_id, claim_path),
                        )
                    elif variant == "successor_finished_finish_method":
                        conn.execute(
                            "UPDATE receipts SET method = 'GET' "
                            "WHERE execution_id = ? AND path = ?",
                            (successor_execution_id, finish_path),
                        )
                    elif variant == "successor_finished_finish_status":
                        conn.execute(
                            "UPDATE receipts SET status_code = 500 "
                            "WHERE execution_id = ? AND path = ?",
                            (successor_execution_id, finish_path),
                        )
                    elif variant == "successor_finished_coherent_hash":
                        wrong_hash = "0" * 64
                        conn.execute(
                            "UPDATE receipts SET request_hash = ? "
                            "WHERE execution_id = ? AND path = ?",
                            (wrong_hash, successor_execution_id, finish_path),
                        )
                        event = conn.execute(
                            "SELECT event_seq, payload_json FROM events "
                            "WHERE project_id = ? AND execution_id = ? "
                            "AND type = 'step.finished'",
                            (project_id, successor_execution_id),
                        ).fetchone()
                        payload = json.loads(event["payload_json"])
                        payload["request_hash"] = wrong_hash
                        conn.execute(
                            "UPDATE events SET payload_json = ? "
                            "WHERE project_id = ? AND event_seq = ?",
                            (
                                json.dumps(
                                    payload,
                                    separators=(",", ":"),
                                    sort_keys=True,
                                ),
                                project_id,
                                event["event_seq"],
                            ),
                        )
                    else:
                        conn.execute(
                            "UPDATE facts SET producer_execution_id = NULL "
                            "WHERE project_id = ? AND id = ?",
                            (project_id, fact.json()["id"]),
                        )
        elif variant in {
            "successor_released",
            "successor_released_heartbeat",
            "successor_released_migrated_v9",
            "successor_released_missing_receipt",
        }:
            if variant == "successor_released_heartbeat":
                time.sleep(1.05)
                heartbeat = client.post(
                    f"/projects/{project_id}/steps/{step['id']}/heartbeat",
                    headers=_identity_headers(
                        successor, key="frozen-successor-release-heartbeat",
                    ),
                    json={"worker": "executor"},
                )
                assert heartbeat.status_code == 200, heartbeat.text
                assert heartbeat.headers["X-Rabbit-Lease-Expires-At"] != (
                    successor.headers["X-Rabbit-Lease-Expires-At"]
                )
            released = _release_execute(
                client,
                project_id,
                step["id"],
                successor,
                "frozen-successor-release",
            )
            assert released.status_code == 200, released.text
            if variant == "successor_released_missing_receipt":
                with db.get_conn() as conn:
                    conn.execute(
                        "DELETE FROM receipts WHERE project_id = ? AND path = ?",
                        (
                            project_id,
                            f"/projects/{project_id}/steps/{step['id']}/retry-approval",
                        ),
                    )
        elif variant in {"successor_declined", "successor_declined_missing_receipt"}:
            released = _release_execute(
                client,
                project_id,
                step["id"],
                successor,
                "frozen-successor-release",
            )
            assert released.status_code == 200, released.text
            declined = operator.post(
                f"/projects/{project_id}/steps/{step['id']}/retry-decline",
                headers={
                    "X-Rabbit-Expected-Project-Epoch": "2",
                    "X-Rabbit-Execution-Id": successor.headers[
                        "X-Rabbit-Execution-Id"
                    ],
                    "X-Rabbit-Generation": successor.headers[
                        "X-Rabbit-Generation"
                    ],
                },
            )
            assert declined.status_code == 200, declined.text
            if variant == "successor_declined_missing_receipt":
                with db.get_conn() as conn:
                    conn.execute(
                        "DELETE FROM receipts WHERE project_id = ? AND path = ?",
                        (
                            project_id,
                            f"/projects/{project_id}/steps/{step['id']}/retry-approval",
                        ),
                    )

    if (
        variant.startswith("successor_concluded_migrated_v9")
        or variant == "successor_released_migrated_v9"
    ):
        successor_execution_id = successor.headers["X-Rabbit-Execution-Id"]
        with db.get_conn() as conn:
            terminal = conn.execute(
                "SELECT event_seq, type, payload_json FROM events "
                "WHERE project_id = ? AND execution_id = ? "
                "AND type IN ('execution.cancelled', 'step.finished')",
                (project_id, successor_execution_id),
            ).fetchone()
            payload = json.loads(terminal["payload_json"])
            if terminal["type"] == "execution.cancelled":
                legacy_payload = {
                    "step_id": payload["step_id"],
                    "reason": payload["reason"],
                }
            else:
                legacy_payload = {
                    field: payload[field]
                    for field in ("step_id", "fact_id", "finding_id")
                    if field in payload
                }
            conn.execute(
                "UPDATE events SET payload_json = ? "
                "WHERE project_id = ? AND event_seq = ?",
                (
                    json.dumps(
                        legacy_payload,
                        separators=(",", ":"),
                        sort_keys=True,
                    ),
                    project_id,
                    terminal["event_seq"],
                ),
            )
        _remigrate_current_fixture_from_v9(monkeypatch)
        with db.get_conn() as conn:
            migrated = conn.execute(
                "SELECT event_seq, authority_commitment_cutover_event_seq, "
                "status, authority_commitment_cutover_status, project_epoch, "
                "authority_commitment_cutover_project_epoch "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
        assert migrated["authority_commitment_cutover_event_seq"] == migrated["event_seq"]
        assert migrated["authority_commitment_cutover_status"] == migrated["status"]
        assert (
            migrated["authority_commitment_cutover_project_epoch"]
            == migrated["project_epoch"]
        )
        replay = None
        if variant == "successor_concluded_migrated_v9":
            replay = client.post(
                conclude_path,
                headers=_identity_headers(
                    successor, key="frozen-successor-conclude",
                ),
                json=conclude_body,
            )
        elif variant == "successor_released_migrated_v9":
            replay = _release_execute(
                client,
                project_id,
                step["id"],
                successor,
                "frozen-successor-release",
            )
        if replay is not None:
            assert replay.status_code == 200, replay.text
            assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    operator.close()
    stale = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        "frozen-reconcile-apply",
    )

    assert stale.status_code == 409, stale.text
    expected_code = (
        "STALE_DECISION_FENCE"
        if variant in {
            "intact", "successor", "successor_finished", "successor_concluded",
            "successor_concluded_heartbeat", "successor_concluded_enriched",
            "successor_concluded_migrated_v9", "successor_released",
            "successor_released_heartbeat", "successor_released_migrated_v9",
            "successor_declined",
        }
        else "INVALID_PROJECT_HISTORY"
    )
    assert stale.json()["detail"]["code"] == expected_code


@pytest.mark.parametrize(
    "corruption",
    [
        None,
        "manual_stop",
        "cancellation_payload",
        "stop_payload",
        "stop_actor",
        "second_reconciliation",
        "second_reconciliation_receipt",
        "policy_resume",
        "first_reconciliation_step_id",
        "first_reconciliation_type",
    ],
)
def test_frozen_quarantine_accepts_successor_cancelled_by_exact_project_stop(
    client,
    corruption: str | None,
) -> None:
    project_id = _create_project(client, title="stopped reconciliation successor")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "lost", "priority": 0, "creator": "operator"},
    ).json()
    original = _claim_execute(client, project_id, step["id"], "stop-successor-original")
    assert _release_execute(
        client, project_id, step["id"], original, "stop-successor-original-release"
    ).status_code == 200
    decision = _claim(client, project_id, "stop-successor-decision")
    assert client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": "stop-successor-first-stop",
            "X-Rabbit-Expected-Project-Epoch": "0",
        },
        json={"status": "stopped"},
    ).status_code == 200

    original_execution_id = original.headers["X-Rabbit-Execution-Id"]
    assert client.post(
        f"/projects/{project_id}/executions/{original_execution_id}/events",
        headers=_identity_headers(original, key="stop-successor-original-terminal"),
        json={
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "payload": {"outcome": "lost", "exit_code": None, "reason": "stopped"},
        },
    ).status_code == 200
    assert client.post(
        f"/projects/{project_id}/executions/{original_execution_id}/events",
        headers=_identity_headers(original, key="stop-successor-original-cleanup"),
        json={
            "runtime_seq": 2,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": "trusted-supervisor",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "original cleanup",
            },
        },
    ).status_code == 200
    operator = _operator_client()
    reconciled = operator.post(
        f"/projects/{project_id}/steps/{step['id']}/retry-approval",
        headers={
            "Idempotency-Key": "stop-successor-reconcile",
            "X-Rabbit-Expected-Project-Epoch": "1",
            "X-Rabbit-Execution-Id": original_execution_id,
            "X-Rabbit-Generation": original.headers["X-Rabbit-Generation"],
        },
        json={"note": "Reviewed the interrupted original execution."},
    )
    assert reconciled.status_code == 200, reconciled.text

    decision_execution_id = decision.headers["X-Rabbit-Execution-Id"]
    assert client.post(
        f"/projects/{project_id}/executions/{decision_execution_id}/events",
        headers=_identity_headers(decision, key="stop-successor-decision-cleanup"),
        json={
            "runtime_seq": 1,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": "trusted-supervisor",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "decision cleanup",
            },
        },
    ).status_code == 200
    assert client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": "stop-successor-resume",
            "X-Rabbit-Expected-Project-Epoch": "1",
        },
        json={"status": "active"},
    ).status_code == 200
    successor = _claim_execute(client, project_id, step["id"], "stop-successor-claim")
    stopped = operator.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": "stop-successor-second-stop",
            "X-Rabbit-Expected-Project-Epoch": "2",
        },
        json=(
            {"status": "stopped"}
            if corruption == "manual_stop"
            else {
                "status": "stopped",
                "interruption_policy": "operator_retry_on_resume",
            }
        ),
    )
    assert stopped.status_code == 200, stopped.text
    successor_execution_id = successor.headers["X-Rabbit-Execution-Id"]
    if corruption in {
        "second_reconciliation",
        "second_reconciliation_receipt",
        "policy_resume",
        "first_reconciliation_step_id",
        "first_reconciliation_type",
    }:
        assert client.post(
            f"/projects/{project_id}/executions/{successor_execution_id}/events",
            headers=_identity_headers(successor, key="stop-successor-terminal"),
            json={
                "runtime_seq": 1,
                "type": "runtime_terminal",
                "payload": {"outcome": "lost", "exit_code": None, "reason": "stopped"},
            },
        ).status_code == 200
        assert client.post(
            f"/projects/{project_id}/executions/{successor_execution_id}/events",
            headers=_identity_headers(successor, key="stop-successor-cleanup"),
            json={
                "runtime_seq": 2,
                "type": "cleanup_confirmed",
                "payload": {
                    "supervisor_id": "trusted-supervisor",
                    "processes_remaining": 0,
                    "reaped": True,
                    "pipes_drained": True,
                    "note": "successor cleanup",
                },
            },
        ).status_code == 200
        if corruption in {
            "policy_resume", "first_reconciliation_step_id", "first_reconciliation_type",
        }:
            second_reconciliation = operator.put(
                f"/projects/{project_id}/status",
                headers={
                    "Idempotency-Key": "stop-successor-policy-resume",
                    "X-Rabbit-Expected-Project-Epoch": "3",
                },
                json={"status": "active"},
            )
            assert second_reconciliation.status_code == 200, second_reconciliation.text
            third = _claim_execute(
                client,
                project_id,
                step["id"],
                "stop-successor-third-claim",
            )
            assert int(third.headers["X-Rabbit-Generation"]) > int(
                successor.headers["X-Rabbit-Generation"]
            )
        else:
            second_reconciliation = operator.post(
                f"/projects/{project_id}/steps/{step['id']}/retry-approval",
                headers={
                    "Idempotency-Key": "stop-successor-second-reconcile",
                    "X-Rabbit-Expected-Project-Epoch": "3",
                    "X-Rabbit-Execution-Id": successor_execution_id,
                    "X-Rabbit-Generation": successor.headers["X-Rabbit-Generation"],
                },
                json={"note": "Reviewed the second interrupted execution."},
            )
            assert second_reconciliation.status_code == 200, second_reconciliation.text
    if corruption not in {
        None,
        "manual_stop",
        "second_reconciliation",
        "policy_resume",
    }:
        with db.get_conn() as conn:
            if corruption in {
                "first_reconciliation_step_id", "first_reconciliation_type",
            }:
                row = conn.execute(
                    "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
                    "AND type = 'step.reconciled' ORDER BY event_seq LIMIT 1",
                    (project_id,),
                ).fetchone()
                if corruption == "first_reconciliation_step_id":
                    payload = json.loads(row["payload_json"])
                    payload["step_id"] = "other-step"
                    conn.execute(
                        "UPDATE events SET payload_json = ? "
                        "WHERE project_id = ? AND event_seq = ?",
                        (
                            json.dumps(payload, separators=(",", ":"), sort_keys=True),
                            project_id,
                            row["event_seq"],
                        ),
                    )
                else:
                    conn.execute(
                        "UPDATE events SET type = 'step.reconciliation_hidden' "
                        "WHERE project_id = ? AND event_seq = ?",
                        (project_id, row["event_seq"]),
                    )
            elif corruption == "second_reconciliation_receipt":
                conn.execute(
                    "UPDATE receipts SET status_code = 500 WHERE project_id = ? "
                    "AND submission_key = 'stop-successor-second-reconcile'",
                    (project_id,),
                )
            elif corruption == "cancellation_payload":
                conn.execute(
                    "UPDATE events SET payload_json = ? WHERE project_id = ? "
                    "AND execution_id = ? AND type = 'execution.cancelled'",
                    (
                        json.dumps(
                            {"reason": "project_stopped", "step_id": "other-step"},
                            separators=(",", ":"),
                            sort_keys=True,
                        ),
                        project_id,
                        successor_execution_id,
                    ),
                )
            elif corruption == "stop_payload":
                row = conn.execute(
                    "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
                    "AND type = 'project.stopped' ORDER BY event_seq DESC LIMIT 1",
                    (project_id,),
                ).fetchone()
                payload = json.loads(row["payload_json"])
                payload["status_request_hash"] = "0" * 64
                conn.execute(
                    "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
                    (
                        json.dumps(payload, separators=(",", ":"), sort_keys=True),
                        project_id,
                        row["event_seq"],
                    ),
                )
            else:
                conn.execute(
                    "UPDATE events SET actor_id = 'user:other' WHERE project_id = ? "
                    "AND type = 'project.stopped' AND event_seq = "
                    "(SELECT max(event_seq) FROM events WHERE project_id = ? "
                    "AND type = 'project.stopped')",
                    (project_id, project_id),
                )
    operator.close()

    stale = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        "stop-successor-old-apply",
    )
    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"]["code"] == (
        "STALE_DECISION_FENCE"
        if corruption in {
            None, "manual_stop", "second_reconciliation", "policy_resume",
        }
        else "INVALID_PROJECT_HISTORY"
    )
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason, project_epoch, generation FROM executions "
            "WHERE execution_id = ?",
            (successor_execution_id,),
        ).fetchone()
    assert tuple(execution) == (
        "cancelled",
        "project_stopped",
        2,
        int(successor.headers["X-Rabbit-Generation"]),
    )


def test_legacy_abandoned_quarantine_remains_valid_history(client) -> None:
    project_id = _create_project(client, title="legacy abandoned quarantine")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "legacy lost", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "legacy-abandon-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "legacy-abandon-release"
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET abandoned = 1 WHERE project_id = ? AND id = ?",
            (project_id, step["id"]),
        )
        record_planning_change(
            conn,
            project_id,
            "step.updated",
            "user:legacy-operator",
            {
                "action": "update",
                "changed_fields": ["abandoned"],
                "step_id": step["id"],
            },
        )
    decision = _claim(client, project_id, "legacy-abandon-decision")
    applied = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        "legacy-abandon-apply",
    )

    assert applied.status_code == 200, applied.text


@pytest.mark.parametrize("operation", ["update", "work_remains"])
def test_frozen_quarantine_cannot_authorize_updates_or_work_remains(
    client: TestClient,
    operation: str,
) -> None:
    project_id = _create_project(client, title=f"frozen quarantine {operation}")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "lost", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "frozen-quarantine-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "frozen-quarantine-release"
    ).status_code == 200
    decision = _claim(client, project_id, f"frozen-quarantine-{operation}")
    body = (
        {"step_updates": [{"id": step["id"], "priority": 9}]}
        if operation == "update"
        else {"no_op": {"kind": "work_remains"}}
    )

    rejected = _apply(
        client,
        project_id,
        decision,
        body,
        f"frozen-quarantine-{operation}-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PLAN_DELTA"


def test_frozen_quarantine_decline_is_releasable_staleness(client) -> None:
    project_id = _create_project(client, title="frozen quarantine declined")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "lost", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "frozen-decline-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "frozen-decline-release"
    ).status_code == 200
    decision = _claim(client, project_id, "frozen-decline-decision")
    operator = _operator_client()
    declined = operator.post(
        f"/projects/{project_id}/steps/{step['id']}/retry-decline",
        headers={
            "X-Rabbit-Expected-Project-Epoch": "0",
            "X-Rabbit-Execution-Id": execute.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": execute.headers["X-Rabbit-Generation"],
        },
    )
    assert declined.status_code == 200, declined.text
    operator.close()

    stale = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        "frozen-decline-apply",
    )
    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"]["code"] == "STALE_DECISION_FENCE"


@pytest.mark.parametrize(
    "event_damage", ["corrupt", "missing", "actor", "timestamp"],
)
def test_frozen_quarantine_decline_requires_intact_committed_event(
    client: TestClient,
    event_damage: str,
) -> None:
    project_id = _create_project(client, title=f"damaged frozen decline {event_damage}")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "lost", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], f"damaged-{event_damage}-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, f"damaged-{event_damage}-release"
    ).status_code == 200
    decision = _claim(client, project_id, f"damaged-{event_damage}-decision")
    operator = _operator_client()
    declined = operator.post(
        f"/projects/{project_id}/steps/{step['id']}/retry-decline",
        headers={
            "X-Rabbit-Expected-Project-Epoch": "0",
            "X-Rabbit-Execution-Id": execute.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": execute.headers["X-Rabbit-Generation"],
        },
    )
    assert declined.status_code == 200, declined.text
    operator.close()
    with db.get_conn() as conn:
        if event_damage == "corrupt":
            conn.execute(
                "UPDATE events SET payload_json = '{}' WHERE project_id = ? "
                "AND type = 'step.retry_declined'",
                (project_id,),
            )
        elif event_damage == "actor":
            conn.execute(
                "UPDATE events SET actor_id = 'service:dispatcher' WHERE project_id = ? "
                "AND type = 'step.retry_declined'",
                (project_id,),
            )
        elif event_damage == "timestamp":
            conn.execute(
                "UPDATE events SET created_at = 'invalid' WHERE project_id = ? "
                "AND type = 'step.retry_declined'",
                (project_id,),
            )
        else:
            conn.execute(
                "DELETE FROM events WHERE project_id = ? AND type = 'step.retry_declined'",
                (project_id,),
            )

    rejected = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        f"damaged-{event_damage}-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"


def test_priority_edit_then_retry_decline_is_releasable_staleness(client) -> None:
    project_id = _create_project(client, title="priority then retry decline")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "race", "priority": 0, "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, "priority-decline-decision")
    changed = client.patch(
        f"/projects/{project_id}/steps/{step['id']}",
        json={"priority": 7},
    )
    assert changed.status_code == 200, changed.text
    released_decision = client.post(
        f"/projects/{project_id}/decisions/{decision.headers['X-Rabbit-Execution-Id']}/release",
        headers=_identity_headers(decision, key="priority-decline-decision-release"),
        json={"worker": "planner"},
    )
    assert released_decision.status_code == 200, released_decision.text
    execute = _claim_execute(client, project_id, step["id"], "priority-decline-execute")
    assert _release_execute(
        client, project_id, step["id"], execute, "priority-decline-release"
    ).status_code == 200
    operator = _operator_client()
    declined = operator.post(
        f"/projects/{project_id}/steps/{step['id']}/retry-decline",
        headers={
            "X-Rabbit-Expected-Project-Epoch": "0",
            "X-Rabbit-Execution-Id": execute.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": execute.headers["X-Rabbit-Generation"],
        },
    )
    assert declined.status_code == 200, declined.text
    operator.close()

    stale = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        "priority-decline-apply",
    )

    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"]["code"] == "STALE_DECISION_FENCE"


def test_retry_decline_after_decision_freeze_is_releasable_staleness(client) -> None:
    project_id = _create_project(client, title="retry decline during Decision")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "race", "priority": 0, "creator": "operator"},
    ).json()
    execute = _claim_execute(client, project_id, step["id"], "retry-decline-race-execute")
    decision = _claim_historical_overlap(client, project_id, execute, "retry-decline-race-decision")
    assert _release_execute(
        client, project_id, step["id"], execute, "retry-decline-race-release"
    ).status_code == 200
    operator = _operator_client()
    declined = operator.post(
        f"/projects/{project_id}/steps/{step['id']}/retry-decline",
        headers={
            "X-Rabbit-Expected-Project-Epoch": "0",
            "X-Rabbit-Execution-Id": execute.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": execute.headers["X-Rabbit-Generation"],
        },
    )
    assert declined.status_code == 200, declined.text
    operator.close()

    stale = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "replacement",
            "from": ["origin"],
            "description": "replacement",
            "priority": 0,
        }]},
        "retry-decline-race-apply",
    )

    assert stale.status_code == 409, stale.text
    assert stale.json()["detail"]["code"] == "STALE_DECISION_FENCE"


def test_apply_work_remains_rejects_deleted_sole_frozen_frontier(client) -> None:
    project_id = _create_project(client, title="deleted sole frozen frontier")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "sole work", "priority": 0, "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, "deleted-frontier-decision")
    execution_id = decision.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute("DELETE FROM steps WHERE project_id = ? AND id = ?", (project_id, step["id"]))
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client, project_id, decision,
        {"no_op": {"kind": "work_remains"}},
        "deleted-frontier-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_apply_rejects_missing_frozen_new_step_goal_without_dangling_reference(client) -> None:
    project_id = _create_project(client, title="missing frozen new-step goal")
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    child = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "target", "parent_goal_id": root, "priority": 0, "creator": "operator"},
    ).json()
    decision = _claim(client, project_id, "missing-frozen-goal-decision")
    execution_id = decision.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute("DELETE FROM goals WHERE project_id = ? AND id = ?", (project_id, child["id"]))
    before = _fresh_apply_state(project_id, execution_id)
    rejected = _apply(
        client,
        project_id,
        decision,
        {"steps": [{
            "client_key": "must-not-dangle",
            "from": ["origin"],
            "description": "must not reference a missing Goal",
            "goal_id": child["id"],
            "priority": 0,
        }]},
        "missing-frozen-goal-apply",
    )
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT 1 FROM steps WHERE project_id = ? AND goal_id = ?",
            (project_id, child["id"]),
        ).fetchone() is None


@pytest.mark.parametrize(
    "step_update",
    [{"priority": 9}, {"action": "abandon"}],
)
def test_decision_cannot_update_execute_that_was_running_in_frozen_snapshot(
    client, step_update: dict[str, object],
) -> None:
    project_id = _create_project(client, title=f"execute overlap {step_update}")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "overlap", "priority": 0, "creator": "operator"},
    ).json()
    client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "backup frontier", "priority": 0, "creator": "operator"},
    )
    execute = _claim_execute(client, project_id, step["id"], f"overlap-{next(iter(step_update))}-execute")
    decision = _claim_historical_overlap(client, project_id, execute, f"overlap-{next(iter(step_update))}-decision")
    before = _fresh_apply_state(project_id, decision.headers["X-Rabbit-Execution-Id"])
    rejected = _apply(
        client,
        project_id,
        decision,
        {"step_updates": [{"id": step["id"]} | step_update]},
        f"overlap-{next(iter(step_update))}-apply",
    )
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PLAN_DELTA"
    assert _fresh_apply_state(project_id, decision.headers["X-Rabbit-Execution-Id"]) == before


@pytest.mark.parametrize("corruption", ["worker_only", "pointer_only", "claim_event"])
def test_apply_step_update_blocks_partial_execute_overlap(
    client, corruption: str,
) -> None:
    project_id = _create_project(client, title=f"partial execute overlap {corruption}")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "overlap", "priority": 0, "creator": "operator"},
    ).json()
    client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "backup", "priority": 0, "creator": "operator"},
    )
    if corruption == "claim_event":
        execute = _claim_execute(client, project_id, step["id"], f"partial-{corruption}-execute")
        decision = _claim_historical_overlap(client, project_id, execute, f"partial-{corruption}-decision")
        with db.get_conn() as conn:
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE execution_id = ? "
                "AND type = 'execution.claimed'",
                (json.dumps({"step_id": step["id"], "worker": "other"}), execute.headers["X-Rabbit-Execution-Id"]),
            )
    else:
        decision = _claim(client, project_id, f"partial-{corruption}-decision")
        with db.get_conn() as conn:
            if corruption == "worker_only":
                conn.execute(
                    "UPDATE steps SET worker = 'executor' WHERE project_id = ? AND id = ?",
                    (project_id, step["id"]),
                )
            else:
                conn.execute(
                    "UPDATE steps SET worker = 'executor', active_execution_id = 'missing', "
                    "generation = generation + 1 WHERE project_id = ? AND id = ?",
                    (project_id, step["id"]),
                )
    execution_id = decision.headers["X-Rabbit-Execution-Id"]
    before = _fresh_apply_state(project_id, execution_id)
    rejected = _apply(
        client, project_id, decision,
        {"step_updates": [{"id": step["id"], "priority": 7}]},
        f"partial-{corruption}-apply",
    )
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == (
        "INVALID_PLAN_DELTA" if corruption == "claim_event" else "INVALID_PROJECT_HISTORY"
    )
    assert _fresh_apply_state(project_id, execution_id) == before


def test_completion_treats_post_freeze_execute_release_as_inert_quarantine(client) -> None:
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
    execute = _claim_execute(client, project_id, step["id"], "completion-quarantine-execute")
    decision = _claim_historical_overlap(client, project_id, execute, "completion-quarantine-decision")
    with db.get_conn() as conn:
        claim_event = conn.execute(
            "SELECT event_seq FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'execution.claimed'",
            (project_id, execute.headers["X-Rabbit-Execution-Id"]),
        ).fetchone()
        conn.execute(
            "UPDATE projects SET authority_commitment_cutover_event_seq = ?, "
            "authority_commitment_cutover_status = status, "
            "authority_commitment_cutover_project_epoch = project_epoch WHERE id = ?",
            (claim_event["event_seq"], project_id),
        )
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND execution_id = ? "
            "AND type = 'execution.claimed'",
            (json.dumps({"step_id": step["id"], "worker": "executor"}, separators=(",", ":")),
             project_id, execute.headers["X-Rabbit-Execution-Id"]),
        )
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
    assert completed.json()["outcome"] == "planned"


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


def test_max_operations_with_escaped_client_keys_keep_event_and_receipt_replayable(client) -> None:
    near_snapshot_title = "x" * (8 * 1024 * 1024 - 64 * 1024)
    project_id = _create_project(client, title=near_snapshot_title)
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
                "description": f"work {index}",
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
    replay = _apply(client, project_id, claim, body, "escaped-event-budget")
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == response.content
    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT payload_json FROM events WHERE execution_id = ? AND type = 'decision.applied'",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        receipt_sizes = conn.execute(
            "SELECT length(CAST(response_body_json AS BLOB)), "
            "length(CAST(response_meta_json AS BLOB)) FROM receipts "
            "WHERE project_id = ? AND submission_key = 'escaped-event-budget'",
            (project_id,),
        ).fetchone()
    assert max(receipt_sizes) > 8 * 1024 * 1024
    assert max(receipt_sizes) <= commands.MAX_AUTHORITY_RECEIPT_JSON_BYTES
    payload = json.loads(event["payload_json"])
    assert len(event["payload_json"].encode("utf-8")) <= 16 * 1024
    assert payload["created_steps"]["total_count"] == 32
    assert payload["created_goals"]["total_count"] == 32
    assert all("client_key" not in sample for sample in payload["created_steps"]["sample"])
    assert "\\u0001" not in event["payload_json"]


def _replace_archived_snapshot_at_size(
    project_id: str, execution_id: str, target_bytes: int
) -> str:
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT input_snapshot_json FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        snapshot = json.loads(row["input_snapshot_json"])
        snapshot["project"]["title"] = ""
        base = automation.canonical_json_bytes(snapshot)
        assert len(base) <= target_bytes
        snapshot["project"]["title"] = "x" * (target_bytes - len(base))
        content = automation.canonical_json_bytes(snapshot)
        assert len(content) == target_bytes
        digest = hashlib.sha256(content).hexdigest()
        conn.execute(
            "UPDATE executions SET input_snapshot_json = ?, input_snapshot_sha256 = ? "
            "WHERE execution_id = ?",
            (content.decode("utf-8"), digest, execution_id),
        )
    return digest


def _fresh_apply_state(project_id: str, execution_id: str) -> tuple:
    with db.get_conn() as conn:
        project = tuple(conn.execute(
            "SELECT project_epoch, knowledge_revision, planning_revision, event_seq, "
            "decide_generation, decide_worker FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
        execution = tuple(conn.execute(
            "SELECT status, outcome, reason, finished_at FROM executions "
            "WHERE execution_id = ?",
            (execution_id,),
        ).fetchone())
        counts = tuple(conn.execute(
            "SELECT (SELECT count(*) FROM steps WHERE project_id = ?), "
            "(SELECT count(*) FROM events WHERE project_id = ?), "
            "(SELECT count(*) FROM receipts WHERE project_id = ?)",
            (project_id, project_id, project_id),
        ).fetchone())
    return project, execution, counts


@pytest.mark.parametrize("corruption", ["invalid_utf8", "oversized", "type_confused"])
def test_fresh_apply_rejects_invalid_execution_metadata_without_effects(
    client, corruption: str,
) -> None:
    project_id = _create_project(client, title=f"fresh execution metadata {corruption}")
    claim = _claim(client, project_id, f"fresh-execution-{corruption}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        if corruption == "invalid_utf8":
            sql = "UPDATE executions SET worker = CAST(X'80' AS TEXT) WHERE execution_id = ?"
        elif corruption == "oversized":
            sql = (
                "UPDATE executions SET worker = printf('%.*c', 16385, 'x') "
                "WHERE execution_id = ?"
            )
        else:
            conn.execute("PRAGMA ignore_check_constraints = ON")
            sql = (
                "UPDATE executions SET generation = CAST(generation AS BLOB) "
                "WHERE execution_id = ?"
            )
        conn.execute(sql, (execution_id,))
    before = _fresh_apply_state(project_id, execution_id)

    response = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "invalid execution metadata",
            }
        },
        f"fresh-execution-{corruption}-apply",
    )

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "UNRESOLVED_DECISION_AUTHORITY"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize(
    "lease_expires_at",
    ["é", "Z", "2026-02-30T00:00:00Z"],
)
def test_fresh_apply_rejects_noncanonical_execution_lease_before_staging(
    client, lease_expires_at: str,
) -> None:
    project_id = _create_project(client, title=f"fresh malformed lease {lease_expires_at}")
    claim = _claim(client, project_id, "fresh-malformed-lease-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = ? WHERE execution_id = ?",
            (lease_expires_at, execution_id),
        )
    before = _fresh_apply_state(project_id, execution_id)

    response = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "malformed lease cannot reach staging",
            }
        },
        "fresh-malformed-lease-apply",
    )

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "UNRESOLVED_DECISION_AUTHORITY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_uses_active_fence_for_valid_expired_execution_lease(
    client, monkeypatch,
) -> None:
    project_id = _create_project(client, title="fresh canonical expired lease")
    claim = _claim(client, project_id, "fresh-expired-lease-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        issued_lease = conn.execute(
            "SELECT lease_expires_at FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()["lease_expires_at"]
    before = _fresh_apply_state(project_id, execution_id)
    future = automation._parse_timestamp(issued_lease, "test")
    monkeypatch.setattr(
        automation,
        "utcnow",
        lambda: future.replace(year=future.year + 1).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )

    response = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "expired lease reaches the active fence",
            }
        },
        "fresh-expired-lease-apply",
    )

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "STALE_DECISION_FENCE"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("corruption", ["oversized_canonical", "invalid_utf8"])
def test_fresh_apply_rejects_invalid_archived_snapshot_without_effects(
    client, corruption: str,
) -> None:
    project_id = _create_project(client, title=f"fresh archived {corruption}")
    claim = _claim(client, project_id, f"fresh-archived-{corruption}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    if corruption == "oversized_canonical":
        digest = _replace_archived_snapshot_at_size(
            project_id, execution_id, 8 * 1024 * 1024 + 1
        )
    else:
        content = b"\x80"
        digest = hashlib.sha256(content).hexdigest()
        with db.get_conn() as conn:
            conn.execute(
                "UPDATE executions SET input_snapshot_json = CAST(X'80' AS TEXT), "
                "input_snapshot_sha256 = ? WHERE execution_id = ?",
                (digest, execution_id),
            )
    before = _fresh_apply_state(project_id, execution_id)
    body = {
        "basis": _basis(claim) | {"snapshot_sha256": digest},
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "invalid archived snapshot",
        },
    }
    response = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/apply",
        headers=_identity_headers(claim, key=f"fresh-archived-{corruption}-apply"),
        json=body,
    )
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "UNRESOLVED_DECISION_AUTHORITY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_verifies_stored_snapshot_digest_before_submitted_basis(client) -> None:
    project_id = _create_project(client, title="corrupt stored snapshot digest precedence")
    claim = _claim(client, project_id, "corrupt-stored-digest-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET input_snapshot_sha256 = ? WHERE execution_id = ?",
            ("f" * 64, execution_id),
        )
    before = _fresh_apply_state(project_id, execution_id)

    response = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "digest_corrupt",
                "description": "unchanged caller checkpoint",
            }
        },
        "corrupt-stored-digest-apply",
    )

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "UNRESOLVED_DECISION_AUTHORITY"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("knowledge_revision", 0.5),
        ("planning_revision", 0.5),
        ("knowledge_revision", 2**53),
        ("planning_revision", 2**53),
        ("decide_generation", 2**53),
        ("event_seq", 2**53),
    ],
)
def test_claim_rejects_non_wire_typed_complete_project_fence(
    client, field: str, value: int | float,
) -> None:
    project_id = _create_project(client, title=f"claim fence {field} {value}")
    with db.get_conn() as conn:
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute(f"UPDATE projects SET {field} = ? WHERE id = ?", (value, project_id))
        before = tuple(conn.execute(
            "SELECT (SELECT count(*) FROM executions WHERE project_id = ?), "
            "(SELECT count(*) FROM events WHERE project_id = ?), "
            "(SELECT count(*) FROM receipts WHERE project_id = ?)",
            (project_id, project_id, project_id),
        ).fetchone())
    response = _claim(client, project_id, f"claim-fence-{field}-{value}")
    assert response.status_code == 409, response.text
    with db.get_conn() as conn:
        after = tuple(conn.execute(
            "SELECT (SELECT count(*) FROM executions WHERE project_id = ?), "
            "(SELECT count(*) FROM events WHERE project_id = ?), "
            "(SELECT count(*) FROM receipts WHERE project_id = ?)",
            (project_id, project_id, project_id),
        ).fetchone())
    assert after == before


@pytest.mark.parametrize(
    ("scenario", "expected_code"),
    [
        ("execution_generation", "UNRESOLVED_DECISION_AUTHORITY"),
        ("execution_epoch", "UNRESOLVED_DECISION_AUTHORITY"),
        ("execution_owner", "UNRESOLVED_DECISION_AUTHORITY"),
        ("execution_project", "UNRESOLVED_DECISION_AUTHORITY"),
        ("claim_event_type_confusion", "UNRESOLVED_DECISION_AUTHORITY"),
        ("claim_receipt_status", "UNRESOLVED_DECISION_AUTHORITY"),
        ("claim_receipt_scope", "UNRESOLVED_DECISION_AUTHORITY"),
        ("claim_receipt_body", "UNRESOLVED_DECISION_AUTHORITY"),
        ("project_partial_display", "INVALID_PROJECT_HISTORY"),
        ("project_stopped_only", "INVALID_PROJECT_HISTORY"),
        ("project_legacy_only", "INVALID_PROJECT_HISTORY"),
        ("execution_lease_rollback", "INVALID_PROJECT_HISTORY"),
        ("project_generation_rollback", "INVALID_PROJECT_HISTORY"),
        ("caller_generation", "STALE_DECISION_FENCE"),
    ],
)
def test_apply_authority_corruption_matrix(
    client, scenario: str, expected_code: str,
) -> None:
    project_id = _create_project(client, title=f"authority matrix {scenario}")
    other_project_id = (
        _create_project(client, title="authority matrix alternate project")
        if scenario == "execution_project" else None
    )
    claim_key = f"authority-{scenario}-claim"
    claim = _claim(client, project_id, claim_key)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    headers = _identity_headers(claim, key=f"authority-{scenario}-apply")
    with db.get_conn() as conn:
        if scenario == "execution_generation":
            conn.execute("UPDATE executions SET generation = generation + 1 WHERE execution_id = ?", (execution_id,))
        elif scenario == "execution_epoch":
            conn.execute("UPDATE executions SET project_epoch = project_epoch + 1 WHERE execution_id = ?", (execution_id,))
        elif scenario == "execution_owner":
            conn.execute("UPDATE executions SET owner_actor = 'dispatcher:other' WHERE execution_id = ?", (execution_id,))
        elif scenario == "execution_project":
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("UPDATE executions SET project_id = ? WHERE execution_id = ?", (other_project_id, execution_id))
        elif scenario == "claim_event_type_confusion":
            row = conn.execute(
                "SELECT payload_json FROM events WHERE execution_id = ? AND type = 'decision.claimed'",
                (execution_id,),
            ).fetchone()
            payload = json.loads(row["payload_json"])
            payload["input_planning_revision"] = False
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE execution_id = ? AND type = 'decision.claimed'",
                (json.dumps(payload, separators=(",", ":")), execution_id),
            )
        elif scenario == "claim_receipt_status":
            conn.execute("UPDATE receipts SET status_code = 201 WHERE submission_key = ?", (claim_key,))
        elif scenario == "claim_receipt_scope":
            conn.execute("UPDATE receipts SET scope_key = 'project:other' WHERE submission_key = ?", (claim_key,))
        elif scenario == "claim_receipt_body":
            row = conn.execute(
                "SELECT response_body_json FROM receipts WHERE submission_key = ?", (claim_key,)
            ).fetchone()
            body = json.loads(row["response_body_json"])
            body["title"] = "different but well typed"
            conn.execute(
                "UPDATE receipts SET response_body_json = ? WHERE submission_key = ?",
                (json.dumps(body, separators=(",", ":")), claim_key),
            )
        elif scenario == "project_partial_display":
            conn.execute("UPDATE projects SET decide_worker = NULL WHERE id = ?", (project_id,))
        elif scenario == "project_stopped_only":
            conn.execute("UPDATE projects SET status = 'stopped' WHERE id = ?", (project_id,))
        elif scenario == "project_legacy_only":
            conn.execute("UPDATE projects SET protocol_mode = 'legacy' WHERE id = ?", (project_id,))
        elif scenario == "execution_lease_rollback":
            conn.execute(
                "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
                "WHERE execution_id = ?", (execution_id,),
            )
        elif scenario == "project_generation_rollback":
            conn.execute("UPDATE projects SET decide_generation = decide_generation - 1 WHERE id = ?", (project_id,))
        elif scenario == "caller_generation":
            headers["X-Rabbit-Generation"] = str(int(headers["X-Rabbit-Generation"]) + 1)
    before = _fresh_apply_state(project_id, execution_id)
    response = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/apply",
        headers=headers,
        json={
            "basis": _basis(claim),
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "authority matrix preserves the exact plan",
            },
        },
    )
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == expected_code
    assert _fresh_apply_state(project_id, execution_id) == before


def test_exact_maximum_archived_snapshot_applies_and_replays(client) -> None:
    project_id = _create_project(client, title="exact archived snapshot boundary")
    claim = _claim(client, project_id, "exact-archived-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    digest = _replace_archived_snapshot_at_size(
        project_id, execution_id, 8 * 1024 * 1024
    )
    body = {
        "basis": _basis(claim) | {"snapshot_sha256": digest},
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "exact snapshot boundary",
        },
    }
    path = f"/projects/{project_id}/decisions/{execution_id}/apply"
    headers = _identity_headers(claim, key="exact-archived-apply")

    first = client.post(path, headers=headers, json=body)
    replay = client.post(path, headers=headers, json=body)

    assert first.status_code == replay.status_code == 409
    assert first.json()["detail"]["code"] == "UNRESOLVED_DECISION_AUTHORITY"
    assert replay.content == first.content


def test_apply_receipt_size_failure_rolls_back_all_staged_state(
    client, monkeypatch,
) -> None:
    project_id = _create_project(client, title="controlled receipt overflow")
    claim = _claim(client, project_id, "receipt-overflow-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    def staged_state() -> tuple:
        with db.get_conn() as conn:
            project = tuple(conn.execute(
                "SELECT planning_revision, event_seq, decide_worker FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone())
            execution = tuple(conn.execute(
                "SELECT status, outcome, reason, finished_at FROM executions "
                "WHERE execution_id = ?",
                (execution_id,),
            ).fetchone())
            counts = tuple(conn.execute(
                "SELECT "
                "(SELECT count(*) FROM steps WHERE project_id = ?), "
                "(SELECT count(*) FROM goals WHERE project_id = ?), "
                "(SELECT count(*) FROM events WHERE project_id = ?), "
                "(SELECT count(*) FROM receipts WHERE project_id = ?)",
                (project_id, project_id, project_id, project_id),
            ).fetchone())
        return project, execution, counts

    before = staged_state()
    monkeypatch.setattr(
        automation, "APPLY_RECEIPT_JSON_CODEC", commands.ReceiptJsonCodec(1)
    )
    response = _apply(
        client,
        project_id,
        claim,
        {
            "steps": [{
                "client_key": "must-roll-back",
                "from": ["origin"],
                "description": "staged graph mutation",
                "priority": 0,
            }]
        },
        "receipt-overflow-apply",
    )
    assert response.status_code == 413, response.text
    assert response.json()["detail"]["code"] == "APPLY_RECEIPT_TOO_LARGE"
    assert staged_state() == before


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


def _install_candidate_fact(project_id: str, fact_id: str = "candidate-peer") -> None:
    with db.get_conn() as conn:
        created_at = conn.execute(
            "SELECT created_at FROM projects WHERE id = ?", (project_id,)
        ).fetchone()["created_at"]
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, ?, 'independent frozen observation', 'observation', ?)",
            (fact_id, project_id, created_at),
        )


def _candidate_apply_body(claim, *, fact_id: str = "candidate-peer") -> dict:
    return {
        "basis": _basis(claim),
        "no_op": {
            "kind": "terminal_limitation",
            "code": "frozen_conflict_requires_review",
            "description": "No useful frontier exists beyond operator review",
        },
        "conflict_candidates": [{
            "fact_ids": [fact_id, "origin"],
            "evidence_ref": {"kind": "fact", "fact_id": "origin"},
            "reason": "the two frozen observations disagree",
        }],
        "candidate_model": {"driver": "mock", "configured_model_id": None},
    }


@pytest.mark.parametrize(
    "synthetic_key",
    [
        "sk-" + "A" * 48,
        "sk-or-v1-" + "a1" * 32,
        "openrouter/sk-or-v1-" + "a1" * 32,
    ],
)
def test_apply_rejects_synthetic_credential_shaped_candidate_model_id(
    client, synthetic_key: str,
) -> None:
    project_id = _create_project(client, title="credential-shaped candidate model")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "credential-shaped-model-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    body = _candidate_apply_body(claim)
    body["candidate_model"] = {
        "driver": "codex",
        "configured_model_id": synthetic_key,
    }
    before = _fresh_apply_state(project_id, execution_id)

    response = _apply(
        client, project_id, claim, body, "credential-shaped-model-apply"
    )

    assert response.status_code == 422
    assert response.json() == {
        "detail": {"code": "INVALID_PLAN_DELTA", "message": "Invalid PlanDelta request"}
    }
    assert synthetic_key not in response.text
    assert _fresh_apply_state(project_id, execution_id) == before


def _record_authoritative_candidate(project_id: str, fact_id: str = "candidate-peer") -> None:
    command_evidence(
        project_id=project_id,
        command=ConflictCandidateCommand(
            command="conflict_candidate",
            expected_project_epoch=0,
            reason="authoritative candidate",
            fact_ids=["origin", fact_id],
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key=f"authoritative-{fact_id}",
    )


def _record_condition_only_anchor(
    _client: TestClient, project_id: str, key: str,
) -> dict:
    result, _, _ = command_evidence(
        project_id=project_id,
        command=BindConditionCommand(
            command="bind",
            expected_project_epoch=0,
            reason="record the condition-only revision anchor",
            fact_id="origin",
            expected_assertion_event_seq=None,
            new_scope_label="condition-only scope",
            condition_ref=None,
        ),
        actor_id="user:test",
        submission_key=key,
    )
    return result.model_dump(mode="json")


@pytest.mark.parametrize("scenario", ["candidate_free", "redundant", "mixed"])
@pytest.mark.parametrize("scalar_payload", ["null", "[]", '"scalar"'])
def test_replay_rejects_scalar_terminal_payload_for_every_candidate_path(
    client, scenario: str, scalar_payload: str,
) -> None:
    project_id = _create_project(client, title=f"scalar terminal {scenario} {scalar_payload}")
    if scenario != "candidate_free":
        _install_candidate_fact(project_id)
        _record_authoritative_candidate(project_id)
    if scenario == "mixed":
        _install_candidate_fact(project_id, "candidate-new")
    claim = _claim(client, project_id, f"scalar-{scenario}-claim")
    if scenario == "candidate_free":
        body = {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "candidate-free scalar replay",
            }
        }
    else:
        body = _candidate_apply_body(claim)
        if scenario == "mixed":
            body["conflict_candidates"].append({
                "fact_ids": ["candidate-new", "origin"],
                "evidence_ref": {"kind": "fact", "fact_id": "origin"},
                "reason": "new frozen conflict",
            })
    key = f"scalar-{scenario}-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER IF EXISTS evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND execution_id = ? "
            "AND type IN ('decision.applied', 'decision.incomplete')",
            (scalar_payload, project_id, claim.headers["X-Rabbit-Execution-Id"]),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


@pytest.mark.parametrize("scalar_payload", ["null", "[]", '"scalar"'])
def test_replay_rejects_scalar_continuation_payload(client, scalar_payload: str) -> None:
    project_id = _create_project(client, title=f"scalar continuation {scalar_payload}")
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    created = client.post(
        f"/projects/{project_id}/goals",
        json={
            "description": "still active",
            "parent_goal_id": root,
            "priority": 0,
            "creator": "operator",
        },
    )
    assert created.status_code == 201, created.text
    claim = _claim(client, project_id, "scalar-continuation-claim")
    body = {
        "completion": {
            "goal_id": root,
            "from": ["origin"],
            "description": "root complete",
        }
    }
    key = "scalar-continuation-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND execution_id = ? "
            "AND type = 'decision.continue_required'",
            (scalar_payload, project_id, claim.headers["X-Rabbit-Execution-Id"]),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


@pytest.mark.parametrize("corruption", ["owner", "snapshot_digest"])
def test_receipt_found_execution_corruption_is_invalid_apply_receipt(
    client, corruption: str,
) -> None:
    project_id = _create_project(client, title=f"receipt execution {corruption}")
    claim = _claim(client, project_id, f"receipt-execution-{corruption}-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "stored execution corruption",
        }
    }
    key = f"receipt-execution-{corruption}-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    with db.get_conn() as conn:
        if corruption == "owner":
            conn.execute(
                "UPDATE executions SET owner_actor = 'service:other' WHERE execution_id = ?",
                (claim.headers["X-Rabbit-Execution-Id"],),
            )
        else:
            conn.execute(
                "UPDATE executions SET input_snapshot_sha256 = ? WHERE execution_id = ?",
                ("0" * 64, claim.headers["X-Rabbit-Execution-Id"]),
            )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


@pytest.mark.parametrize("changed_request", [False, True])
def test_malformed_receipt_digest_is_invalid_before_idempotency_classification(
    client, changed_request: bool,
) -> None:
    project_id = _create_project(client, title=f"malformed receipt digest {changed_request}")
    claim = _claim(client, project_id, "malformed-digest-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "original",
        }
    }
    key = "malformed-digest-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE receipts SET request_hash = upper(request_hash) "
            "WHERE project_id = ? AND submission_key = ?",
            (project_id, key),
        )
    replay_body = body
    if changed_request:
        replay_body = {
            "no_op": body["no_op"] | {"description": "different request"}
        }
    replay = _apply(client, project_id, claim, replay_body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


@pytest.mark.parametrize(
    ("location", "corruption"),
    [
        ("execution", "invalid_utf8"),
        ("execution", "oversized"),
        ("execution", "type_confused"),
        ("snapshot", "invalid_utf8"),
        ("snapshot", "oversized"),
        ("snapshot", "type_confused"),
        ("terminal", "invalid_utf8"),
        ("terminal", "oversized"),
        ("terminal", "type_confused"),
        ("receipt", "invalid_utf8"),
        ("receipt", "oversized"),
        ("receipt", "type_confused"),
    ],
)
def test_receipt_replay_rejects_bounded_typed_storage_corruption(
    client, location: str, corruption: str,
) -> None:
    project_id = _create_project(client, title=f"{location} {corruption} replay storage")
    claim = _claim(client, project_id, f"{location}-{corruption}-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "storage corruption",
        }
    }
    key = f"{location}-{corruption}-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        if corruption == "type_confused":
            conn.execute("PRAGMA ignore_check_constraints = ON")
        if location == "execution":
            if corruption == "invalid_utf8":
                sql = "UPDATE executions SET worker = CAST(X'80' AS TEXT) WHERE execution_id = ?"
            elif corruption == "oversized":
                sql = "UPDATE executions SET worker = printf('%.*c', 16385, 'x') WHERE execution_id = ?"
            else:
                sql = "UPDATE executions SET generation = CAST(generation AS BLOB) WHERE execution_id = ?"
            conn.execute(sql, (execution_id,))
        elif location == "snapshot":
            if corruption == "invalid_utf8":
                sql = "UPDATE executions SET input_snapshot_json = CAST(X'80' AS TEXT) WHERE execution_id = ?"
            elif corruption == "oversized":
                sql = (
                    "UPDATE executions SET input_snapshot_json = printf('%.*c', 8388609, 'x') "
                    "WHERE execution_id = ?"
                )
            else:
                sql = (
                    "UPDATE executions SET input_snapshot_json = CAST(input_snapshot_json AS BLOB) "
                    "WHERE execution_id = ?"
                )
            conn.execute(sql, (execution_id,))
        elif location == "terminal":
            if corruption == "invalid_utf8":
                value = "CAST(X'80' AS TEXT)"
            elif corruption == "oversized":
                value = "printf('%.*c', 16385, 'x')"
            else:
                value = "CAST(payload_json AS BLOB)"
            conn.execute(
                f"UPDATE events SET payload_json = {value} WHERE execution_id = ? "
                "AND type IN ('decision.applied', 'decision.incomplete')",
                (execution_id,),
            )
        else:
            if corruption == "invalid_utf8":
                value = "CAST(X'80' AS TEXT)"
            elif corruption == "oversized":
                value = "printf('%.*c', 8388609, 'x')"
            else:
                value = "CAST(response_body_json AS BLOB)"
            conn.execute(
                f"UPDATE receipts SET response_body_json = {value} "
                "WHERE project_id = ? AND submission_key = ?",
                (project_id, key),
            )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


@pytest.mark.parametrize(
    ("storage", "revoked_sql"),
    [
        ("text", "'2026-01-01T00:00:00Z'"),
        ("blob_alias", "CAST('2026-01-01T00:00:00Z' AS BLOB)"),
        ("oversized_text", "CAST(zeroblob(21) AS TEXT)"),
        ("integer_alias", "1"),
    ],
)
def test_replay_rejects_non_null_revoked_execution_storage(
    client, storage: str, revoked_sql: str,
) -> None:
    project_id = _create_project(client, title=f"revoked replay {storage}")
    claim = _claim(client, project_id, f"revoked-replay-{storage}-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "replay must reject a revoked execution",
        }
    }
    key = f"revoked-replay-{storage}-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            f"UPDATE executions SET revoked_at = {revoked_sql} WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        )
        if storage == "oversized_text":
            stored = conn.execute(
                f"SELECT {automation._APPLY_REPLAY_EXECUTION_COLUMNS} "
                "FROM executions WHERE execution_id = ?",
                (claim.headers["X-Rabbit-Execution-Id"],),
            ).fetchone()
            assert stored["revoked_at_type"] == "text"
            assert stored["revoked_at_bytes"] == 0

    replay = _apply(client, project_id, claim, body, key)

    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


@pytest.mark.parametrize(
    "lease_expires_at",
    ["é", "Z", "2026-02-30T00:00:00Z"],
)
def test_replay_rejects_noncanonical_execution_lease(
    client, lease_expires_at: str,
) -> None:
    project_id = _create_project(client, title=f"replay malformed lease {lease_expires_at}")
    claim = _claim(client, project_id, "replay-malformed-lease-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "replay validates the archived lease",
        }
    }
    key = "replay-malformed-lease-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = ? WHERE execution_id = ?",
            (lease_expires_at, claim.headers["X-Rabbit-Execution-Id"]),
        )

    replay = _apply(client, project_id, claim, body, key)

    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_archived_replay_accepts_exact_canonical_expired_lease(client) -> None:
    project_id = _create_project(client, title="archived canonical expired lease")
    claim = _claim(client, project_id, "archived-expired-lease-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "archived replay does not apply the active lease fence",
        }
    }
    key = "archived-expired-lease-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    expired = "2000-01-01T00:00:00Z"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = ? WHERE execution_id = ?",
            (expired, claim.headers["X-Rabbit-Execution-Id"]),
        )
        receipt = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE project_id = ? "
            "AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        metadata = json.loads(receipt["response_meta_json"])
        metadata["lease_expires_at"] = expired
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? "
            "AND submission_key = ?",
            (json.dumps(metadata, separators=(",", ":")), project_id, key),
        )

    replay = _apply(client, project_id, claim, body, key)

    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == first.content


@pytest.mark.parametrize("worker", ["w" * 257, "w" * (15 * 1024)])
def test_valid_large_worker_claim_applies_and_replays(client, worker: str) -> None:
    project_id = _create_project(client, title=f"large worker {len(worker)}")
    claim = _claim(client, project_id, "large-worker-claim", worker=worker)
    assert claim.status_code == 200, claim.text
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "large worker remains replayable",
        }
    }
    key = "large-worker-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == first.content


@pytest.mark.parametrize(
    ("identity_storage", "expected_code"),
    [
        ("valid_text", "IDEMPOTENCY_CONFLICT"),
        ("scope_key_blob", "INVALID_APPLY_RECEIPT"),
        ("actor_id_blob", "INVALID_APPLY_RECEIPT"),
        ("submission_key_blob", "INVALID_APPLY_RECEIPT"),
        ("duplicate_blob_lookalike", "INVALID_APPLY_RECEIPT"),
    ],
)
def test_receipt_identity_storage_is_checked_before_successor_key_reuse(
    client, identity_storage: str, expected_code: str,
) -> None:
    project_id = _create_project(client, title=f"receipt identity {identity_storage}")
    claim = _claim(client, project_id, f"identity-{identity_storage}-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "receipt identity storage",
        }
    }
    key = f"identity-{identity_storage}-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    with db.get_conn() as conn:
        if identity_storage.endswith("_blob"):
            column = identity_storage.removesuffix("_blob")
            conn.execute(
                f"UPDATE receipts SET {column} = CAST({column} AS BLOB) "
                "WHERE project_id = ? AND submission_key = ?",
                (project_id, key),
            )
        elif identity_storage == "duplicate_blob_lookalike":
            conn.execute(
                "INSERT INTO receipts "
                "(scope_key, project_id, actor_id, submission_key, request_hash, method, path, "
                "execution_id, status_code, response_body_json, response_meta_json, created_at) "
                "SELECT CAST(scope_key AS BLOB), project_id, CAST(actor_id AS BLOB), "
                "CAST(submission_key AS BLOB), request_hash, method, path, execution_id, "
                "status_code, response_body_json, response_meta_json, created_at "
                "FROM receipts WHERE project_id = ? AND submission_key = ?",
                (project_id, key),
            )
    successor = _claim(client, project_id, f"identity-{identity_storage}-successor")
    assert successor.status_code == 200, successor.text
    reuse = _apply(client, project_id, successor, body, key)
    assert reuse.status_code == 409
    assert reuse.json()["detail"]["code"] == expected_code


@pytest.mark.parametrize("corruption", ["invalid_utf8", "oversized", "type_confused"])
def test_missing_receipt_rejects_malformed_exact_execution_terminal(
    client, corruption: str,
) -> None:
    project_id = _create_project(client, title=f"missing receipt terminal {corruption}")
    claim = _claim(client, project_id, f"missing-receipt-{corruption}-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "missing receipt terminal corruption",
        }
    }
    key = f"missing-receipt-{corruption}-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM receipts WHERE project_id = ? AND submission_key = ?",
            (project_id, key),
        )
        if corruption == "invalid_utf8":
            value = "CAST(X'80' AS TEXT)"
        elif corruption == "oversized":
            value = "printf('%.*c', 16385, 'x')"
        else:
            value = "CAST(payload_json AS BLOB)"
        conn.execute(
            f"UPDATE events SET payload_json = {value} WHERE project_id = ? "
            "AND execution_id = ? AND type IN ('decision.applied', 'decision.incomplete')",
            (project_id, execution_id),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


@pytest.mark.parametrize("terminal_corruption", ["empty_object", "different_key", "malformed_row"])
def test_missing_receipt_rejects_any_exact_execution_terminal_without_appending(
    client, terminal_corruption: str,
) -> None:
    project_id = _create_project(client, title=f"orphan terminal {terminal_corruption}")
    _install_candidate_fact(project_id)
    _record_authoritative_candidate(project_id)
    claim = _claim(client, project_id, f"orphan-terminal-{terminal_corruption}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    body = _candidate_apply_body(claim)
    basis_event_seq = int(claim.headers["X-Rabbit-Event-Seq"])
    payload = "{}"
    actor_sql = "?"
    actor_value: object = "service:dispatcher"
    if terminal_corruption == "different_key":
        payload = json.dumps(
            {"submission_key_sha256": hashlib.sha256(b"other-key").hexdigest()},
            separators=(",", ":"),
        )
    elif terminal_corruption == "malformed_row":
        actor_sql = "CAST(X'80' AS TEXT)"
        actor_value = None
    with db.get_conn() as conn:
        conn.execute(
            f"INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            f"created_at, payload_json) VALUES (?, ?, 'decision.incomplete', ?, "
            f"{actor_sql}, '2026-01-01T00:00:00Z', ?)",
            (
                (project_id, basis_event_seq + 1, execution_id, payload)
                if actor_value is None
                else (project_id, basis_event_seq + 1, execution_id, actor_value, payload)
            ),
        )
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?",
            (basis_event_seq + 1, project_id),
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client, project_id, claim, body, f"orphan-terminal-{terminal_corruption}-apply"
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"
    assert _fresh_apply_state(project_id, execution_id) == before
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT count(*) FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type IN ('decision.applied', 'decision.incomplete')",
            (project_id, execution_id),
        ).fetchone()[0] == 1


_EVENT_STORAGE_ALIAS_COMBINATIONS = (
    (True, False, False),
    (False, True, False),
    (False, False, True),
    (True, True, False),
    (True, False, True),
    (False, True, True),
    (True, True, True),
)


def _event_storage_value(value: str, as_blob: bool) -> str | bytes:
    return value.encode("utf-8") if as_blob else value


def _insert_exact_execution_event_with_storage(
    *,
    project_id: str,
    execution_id: str,
    event_type: str,
    storage: tuple[bool, bool, bool],
) -> None:
    project_blob, execution_blob, type_blob = storage
    with db.get_conn() as conn:
        conn.execute("PRAGMA foreign_keys=OFF")
        event_seq = conn.execute(
            "SELECT event_seq + 1 FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, ?, ?, 'service:dispatcher', "
            "'2026-01-01T00:00:00Z', '{}')",
            (
                _event_storage_value(project_id, project_blob),
                event_seq,
                _event_storage_value(event_type, type_blob),
                _event_storage_value(execution_id, execution_blob),
            ),
        )
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?", (event_seq, project_id)
        )


@pytest.mark.parametrize("receipt_missing", [False, True])
@pytest.mark.parametrize("event_type", ["decision.applied", "decision.incomplete"])
@pytest.mark.parametrize("storage", _EVENT_STORAGE_ALIAS_COMBINATIONS)
def test_exact_execution_terminal_storage_alias_invalidates_replay_and_receipt_miss(
    client, receipt_missing: bool, event_type: str, storage: tuple[bool, bool, bool],
) -> None:
    project_id = _create_project(client, title="terminal storage alias")
    claim = _claim(client, project_id, "terminal-alias-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "valid terminal beside storage alias",
        }
    }
    key = "terminal-alias-apply"
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    if not receipt_missing:
        first = _apply(client, project_id, claim, body, key)
        assert first.status_code == 200, first.text
    _insert_exact_execution_event_with_storage(
        project_id=project_id,
        execution_id=execution_id,
        event_type=event_type,
        storage=storage,
    )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(client, project_id, claim, body, key)

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"
    assert _fresh_apply_state(project_id, execution_id) == before


def _project_apply_storage_state() -> dict[str, list[tuple]]:
    tables = (
        "projects",
        "facts",
        "goals",
        "goal_sources",
        "steps",
        "step_sources",
        "fact_sources",
        "executions",
        "events",
        "receipts",
        "scoped_counters",
    )
    with db.get_conn() as conn:
        return {
            table: [tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY rowid")]
            for table in tables
        }


@pytest.mark.parametrize(
    "storage", ((False, False, False),) + _EVENT_STORAGE_ALIAS_COMBINATIONS,
)
def test_orphan_continuation_blocks_proposal_apply_before_graph_staging(
    client, storage: tuple[bool, bool, bool],
) -> None:
    project_id = _create_project(client, title="orphan continuation proposal")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "orphan-continuation-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    body = _candidate_apply_body(claim)
    body.pop("no_op")
    body["steps"] = [{
        "client_key": "must-not-stage",
        "from": ["origin"],
        "description": "proposal-bearing graph mutation",
        "priority": 0,
    }]
    _insert_exact_execution_event_with_storage(
        project_id=project_id,
        execution_id=execution_id,
        event_type="decision.continue_required",
        storage=storage,
    )
    before = _project_apply_storage_state()

    rejected = _apply(
        client, project_id, claim, body, "orphan-continuation-proposal-apply"
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"
    assert _project_apply_storage_state() == before


def test_orphan_continuation_for_unrelated_execution_does_not_block_apply(client) -> None:
    project_id = _create_project(client, title="unrelated orphan continuation")
    unrelated = _claim(client, project_id, "unrelated-continuation-source")
    unrelated_execution_id = unrelated.headers["X-Rabbit-Execution-Id"]
    released = client.post(
        f"/projects/{project_id}/decisions/{unrelated_execution_id}/release",
        headers=_identity_headers(unrelated, key="unrelated-continuation-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    claim = _claim(client, project_id, "unrelated-continuation-current")
    _insert_exact_execution_event_with_storage(
        project_id=project_id,
        execution_id=unrelated_execution_id,
        event_type="decision.continue_required",
        storage=(True, False, True),
    )

    applied = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "different execution continuation is unrelated",
            }
        },
        "unrelated-continuation-apply",
    )

    assert applied.status_code == 200, applied.text


def test_missing_receipt_ignores_terminal_for_unrelated_execution(client) -> None:
    project_id = _create_project(client, title="unrelated orphan terminal")
    unrelated = _claim(client, project_id, "unrelated-orphan-source-claim")
    released = client.post(
        f"/projects/{project_id}/decisions/"
        f"{unrelated.headers['X-Rabbit-Execution-Id']}/release",
        headers=_identity_headers(unrelated, key="unrelated-orphan-source-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    claim = _claim(client, project_id, "unrelated-orphan-terminal-claim")
    basis_event_seq = int(claim.headers["X-Rabbit-Event-Seq"])
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, 'decision.incomplete', ?, "
            "'service:other', '2026-01-01T00:00:00Z', '{')",
            (
                project_id,
                basis_event_seq + 1,
                unrelated.headers["X-Rabbit-Execution-Id"],
            ),
        )
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?",
            (basis_event_seq + 1, project_id),
        )

    applied = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "unrelated terminal is outside exact execution",
            }
        },
        "unrelated-orphan-terminal-apply",
    )

    assert applied.status_code == 200, applied.text


def test_missing_receipt_and_terminal_uses_fresh_apply_path(client) -> None:
    project_id = _create_project(client, title="fresh apply without terminal")
    claim = _claim(client, project_id, "fresh-no-terminal-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "fresh apply path",
        }
    }
    first = _apply(client, project_id, claim, body, "fresh-no-terminal-apply")
    assert first.status_code == 200, first.text
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"


def test_replay_rejects_parent_moved_before_its_frozen_claim(client) -> None:
    project_id = _create_project(client, title="parent moved before claim")
    _install_candidate_fact(project_id)
    _record_authoritative_candidate(project_id)
    old_claim = _claim(client, project_id, "moved-parent-old-claim")
    old_execution_id = old_claim.headers["X-Rabbit-Execution-Id"]
    released = client.post(
        f"/projects/{project_id}/decisions/{old_execution_id}/release",
        headers=_identity_headers(old_claim, key="moved-parent-old-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text

    claim = _claim(client, project_id, "moved-parent-claim")
    body = _candidate_apply_body(claim)
    key = "moved-parent-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    assert first.json()["conflict_candidate_results"][0]["status"] == "already_recorded"
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    basis_event_seq = int(claim.headers["X-Rabbit-Event-Seq"])

    with db.get_conn() as conn:
        old_release = conn.execute(
            "SELECT event_seq FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'decision.released'",
            (project_id, old_execution_id),
        ).fetchone()
        parent = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND execution_id = ? AND type IN ('decision.applied', 'decision.incomplete')",
            (project_id, execution_id),
        ).fetchone()
        receipt = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        moved_event_seq = old_release["event_seq"]
        assert moved_event_seq < basis_event_seq < parent["event_seq"]

        response_body = json.loads(receipt["response_body_json"])
        metadata = json.loads(receipt["response_meta_json"])
        response_body["event_seq"] = moved_event_seq
        response_sha256 = hashlib.sha256(
            automation.canonical_json_bytes(response_body)
        ).hexdigest()
        metadata["applied_event_seq"] = moved_event_seq
        metadata["result_event_seq"] = moved_event_seq
        metadata["response_sha256"] = response_sha256
        parent_payload = json.loads(parent["payload_json"])
        parent_payload["response_sha256"] = response_sha256

        conn.execute("DROP TRIGGER IF EXISTS evidence_events_update_guard")
        conn.execute(
            "DELETE FROM events WHERE project_id = ? AND event_seq = ?",
            (project_id, moved_event_seq),
        )
        conn.execute(
            "UPDATE events SET event_seq = ?, payload_json = ? "
            "WHERE project_id = ? AND event_seq = ?",
            (
                moved_event_seq,
                json.dumps(parent_payload, separators=(",", ":")),
                project_id,
                parent["event_seq"],
            ),
        )
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = ?",
            (
                json.dumps(response_body, separators=(",", ":")),
                json.dumps(metadata, separators=(",", ":")),
                project_id,
                key,
            ),
        )

    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_replay_rejects_coherently_replaced_archived_basis(client) -> None:
    project_id = _create_project(client, title="coherent archived basis replacement")
    claim = _claim(client, project_id, "archived-basis-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "archived basis replacement",
        }
    }
    key = "archived-basis-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT input_snapshot_json FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        archived = json.loads(execution["input_snapshot_json"])
        archived["project"]["title"] = "coherently replaced archive"
        archived_bytes = automation.canonical_json_bytes(archived)
        replacement_digest = hashlib.sha256(archived_bytes).hexdigest()
        conn.execute(
            "UPDATE executions SET input_snapshot_json = ?, input_snapshot_sha256 = ? "
            "WHERE execution_id = ?",
            (archived_bytes.decode(), replacement_digest, execution_id),
        )
        receipt = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE project_id = ? "
            "AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        metadata = json.loads(receipt["response_meta_json"])
        metadata["snapshot_sha256"] = replacement_digest
        metadata["input_basis"]["snapshot_sha256"] = replacement_digest
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? "
            "AND submission_key = ?",
            (json.dumps(metadata, separators=(",", ":")), project_id, key),
        )
        terminal = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE execution_id = ? "
            "AND type IN ('decision.applied', 'decision.incomplete')",
            (execution_id,),
        ).fetchone()
        payload = json.loads(terminal["payload_json"])
        payload["input_basis"]["snapshot_sha256"] = replacement_digest
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (json.dumps(payload, separators=(",", ":")), project_id, terminal["event_seq"]),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_replay_derives_completed_goal_id_instead_of_trusting_metadata(client) -> None:
    project_id = _create_project(client, title="derived completion metadata")
    claim = _claim(client, project_id, "derived-completion-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "no completion",
        }
    }
    key = "derived-completion-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE project_id = ? "
            "AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        metadata = json.loads(row["response_meta_json"])
        metadata["completed_goal_id"] = "g001"
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? "
            "AND submission_key = ?",
            (json.dumps(metadata, separators=(",", ":")), project_id, key),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_atomic_model_candidate_apply_records_child_and_replays_exactly(client) -> None:
    project_id = _create_project(client, title="atomic model conflict candidate")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "candidate-claim")
    assert claim.status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    body = _candidate_apply_body(claim)
    headers = _identity_headers(claim, key="candidate-apply")

    applied = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/apply",
        headers=headers,
        json=body,
    )
    assert applied.status_code == 200, applied.text
    assert applied.headers["X-Rabbit-Receipt-Replayed"] == "false"
    result = applied.json()
    [candidate_result] = result["conflict_candidate_results"]
    assert candidate_result == {
        "fact_ids": ["candidate-peer", "origin"],
        "status": "recorded",
        "event_seq": result["event_seq"],
    }
    assert result["acknowledged_decision_event_seq"] == int(
        claim.headers["X-Rabbit-Event-Seq"]
    )

    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT event_seq, type, payload_json FROM events "
            "WHERE project_id = ? AND execution_id = ? ORDER BY event_seq",
            (project_id, execution_id),
        ).fetchall()
        terminal = [
            row for row in rows
            if row["type"] in {"decision.applied", "decision.incomplete"}
        ]
        children = [
            row for row in rows
            if row["type"] == "evidence.relation.model_conflict_candidate"
        ]
    assert len(terminal) == len(children) == 1
    assert children[0]["event_seq"] == terminal[0]["event_seq"] + 1
    assert "model_conflict_batch" in json.loads(terminal[0]["payload_json"])

    replay = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/apply",
        headers=headers,
        json=body,
    )
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == applied.content
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT count(*) FROM events WHERE project_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate'",
            (project_id,),
        ).fetchone()[0] == 1
    scheduler = _SchedulerHttpClient(client)
    summary = next(item for item in scheduler.list_projects() if item.id == project_id)
    assert summary.decision_event_pending is False
    assert scheduler.get_project_for_scheduling(project_id).decision_trigger is None


def test_model_candidate_request_omission_persists_null_and_stored_omission_is_rejected(
    client,
) -> None:
    project_id = _create_project(client, title="canonical stored model source")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "canonical-model-source-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    body = _candidate_apply_body(claim)
    body["candidate_model"].pop("configured_model_id")
    key = "canonical-model-source-apply"

    applied = _apply(client, project_id, claim, body, key)

    assert applied.status_code == 200, applied.text
    with db.get_conn() as conn:
        child = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND execution_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate'",
            (project_id, execution_id),
        ).fetchone()
        payload = json.loads(child["payload_json"])
        assert payload["model_source"] == {
            "driver": "mock",
            "configured_model_id": None,
        }

    before_corruption = client.get(
        f"/projects/{project_id}/evidence/events/{child['event_seq']}"
    )
    assert before_corruption.status_code == 200, before_corruption.text

    payload["model_source"].pop("configured_model_id")
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(payload, separators=(",", ":")),
                project_id,
                child["event_seq"],
            ),
        )

    evidence_get = client.get(
        f"/projects/{project_id}/evidence/events/{child['event_seq']}"
    )
    assert evidence_get.status_code == 409, evidence_get.text
    assert evidence_get.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"

    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409, replay.text
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_candidate_replay_rejects_parent_at_max_ijson_event_sequence(client) -> None:
    project_id = _create_project(client, title="max I-JSON model batch parent")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "max-ijson-parent-claim")
    body = _candidate_apply_body(claim)
    key = "max-ijson-parent-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    assert first.json()["conflict_candidate_results"][0]["status"] == "recorded"
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    max_ijson_event_seq = 2**53 - 1

    with db.get_conn() as conn:
        parent = conn.execute(
            "SELECT event_seq FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type IN ('decision.applied', 'decision.incomplete')",
            (project_id, execution_id),
        ).fetchone()
        child = conn.execute(
            "SELECT event_seq FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate'",
            (project_id, execution_id),
        ).fetchone()
        receipt = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE project_id = ? "
            "AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        metadata = json.loads(receipt["response_meta_json"])
        metadata["applied_event_seq"] = max_ijson_event_seq

        conn.execute("DROP TRIGGER IF EXISTS evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET event_seq = ? WHERE project_id = ? AND event_seq = ?",
            (max_ijson_event_seq, project_id, parent["event_seq"]),
        )
        conn.execute(
            "UPDATE events SET event_seq = ? WHERE project_id = ? AND event_seq = ?",
            (max_ijson_event_seq + 1, project_id, child["event_seq"]),
        )
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? "
            "AND submission_key = ?",
            (
                json.dumps(metadata, separators=(",", ":")),
                project_id,
                key,
            ),
        )

    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409, replay.text
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_missing_model_apply_receipt_blocks_successor_commitment_takeover(client) -> None:
    project_id = _create_project(client, title="missing model receipt key takeover")
    _install_candidate_fact(project_id)
    original_claim = _claim(client, project_id, "missing-model-receipt-original-claim")
    original_body = _candidate_apply_body(original_claim)
    key = "missing-model-receipt-apply"
    original = _apply(client, project_id, original_claim, original_body, key)
    assert original.status_code == 200, original.text
    assert original.json()["conflict_candidate_results"][0]["status"] == "recorded"

    with db.get_conn() as conn:
        deleted = conn.execute(
            "DELETE FROM receipts WHERE project_id = ? AND actor_id = ? "
            "AND submission_key = ?",
            (project_id, "service:dispatcher", key),
        )
        assert deleted.rowcount == 1

    successor_claim = _claim(client, project_id, "missing-model-receipt-successor-claim")
    successor_body = _candidate_apply_body(successor_claim)
    before = _project_apply_storage_state()

    takeover = _apply(client, project_id, successor_claim, successor_body, key)

    assert takeover.status_code == 409, takeover.text
    assert takeover.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"
    assert _project_apply_storage_state() == before

    original_retry = _apply(client, project_id, original_claim, original_body, key)
    assert original_retry.status_code == 409, original_retry.text
    assert original_retry.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"
    assert _project_apply_storage_state() == before
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT count(*) FROM receipts WHERE project_id = ? AND actor_id = ? "
            "AND submission_key = ?",
            (project_id, "service:dispatcher", key),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT count(*) FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type IN ('decision.applied', 'decision.incomplete')",
            (project_id, successor_claim.headers["X-Rabbit-Execution-Id"]),
        ).fetchone()[0] == 0


def test_candidate_free_apply_checks_condition_commitment_and_preserves_other_keys(
    client,
) -> None:
    project_id = _create_project(client, title="candidate-free condition commitment")
    committed_key = "condition-commitment-shared-key"
    result, _, _ = command_evidence(
        project_id=project_id,
        command=BindConditionCommand(
            command="bind",
            expected_project_epoch=0,
            reason="commit an operator condition key",
            fact_id="origin",
            expected_assertion_event_seq=None,
            new_scope_label="condition commitment scope",
            condition_ref=None,
        ),
        actor_id="user:test",
        submission_key=committed_key,
    )
    assert result.event_seq > 0

    def operator_host(request: Request) -> None:
        request.state.auth_kind = "internal"
        request.state.actor_id = "user:test"

    actor_app = FastAPI()
    actor_app.include_router(
        automation_router.router, dependencies=[Depends(operator_host)]
    )
    operator_client = TestClient(actor_app)
    claim = _claim(operator_client, project_id, "candidate-free-condition-claim")
    assert claim.status_code == 200, claim.text
    with db.get_conn() as conn:
        deleted = conn.execute(
            "DELETE FROM receipts WHERE project_id = ? AND actor_id = ? "
            "AND submission_key = ?",
            (project_id, "user:test", committed_key),
        )
        assert deleted.rowcount == 1

    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "candidate-free apply checks the full commitment prefix",
        }
    }
    before = _project_apply_storage_state()

    rejected = _apply(operator_client, project_id, claim, body, committed_key)

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"
    assert _project_apply_storage_state() == before

    unrelated_key = "candidate-free-unrelated-apply"
    applied = _apply(operator_client, project_id, claim, body, unrelated_key)
    replay = _apply(operator_client, project_id, claim, body, unrelated_key)
    assert applied.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == applied.content


def test_candidate_free_replay_rejects_same_execution_child_but_ignores_unrelated_child(
    client,
) -> None:
    project_id = _create_project(client, title="candidate-free exact child set")
    claim = _claim(client, project_id, "candidate-free-child-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "candidate-free replay",
        }
    }
    key = "candidate-free-child-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    unrelated = _claim(client, project_id, "candidate-free-unrelated-claim")
    with db.get_conn() as conn:
        next_seq = conn.execute(
            "SELECT max(event_seq) + 1 FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, "
            "'evidence.relation.model_conflict_candidate', ?, "
            "'service:other', '2026-01-01T00:00:00Z', '{')",
            (project_id, next_seq, unrelated.headers["X-Rabbit-Execution-Id"]),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 200, replay.text
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET execution_id = ? WHERE project_id = ? AND event_seq = ?",
            (claim.headers["X-Rabbit-Execution-Id"], project_id, next_seq),
        )
    rejected = _apply(client, project_id, claim, body, key)
    assert rejected.status_code == 409
    assert rejected.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_candidate_replay_rejects_extra_child_for_exact_execution(client) -> None:
    project_id = _create_project(client, title="extra model child replay")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "extra-child-claim")
    body = _candidate_apply_body(claim)
    key = "extra-child-apply"
    first = _apply(client, project_id, claim, body | {}, key)
    assert first.status_code == 200, first.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        child = conn.execute(
            "SELECT * FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate'",
            (project_id, execution_id),
        ).fetchone()
        extra_seq = child["event_seq"] + 1
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                project_id,
                extra_seq,
                child["type"],
                execution_id,
                child["actor_id"],
                child["created_at"],
                child["payload_json"],
            ),
        )
    replay = _apply(client, project_id, claim, body | {}, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


@pytest.mark.parametrize(
    "storage", ((False, False, False),) + _EVENT_STORAGE_ALIAS_COMBINATIONS,
)
def test_receipt_miss_rejects_exact_execution_model_child_before_staging(
    client, storage: tuple[bool, bool, bool],
) -> None:
    project_id = _create_project(client, title="orphan model child")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "orphan-model-child-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    body = _candidate_apply_body(claim)
    body.pop("no_op")
    body["steps"] = [{
        "client_key": "must-not-stage",
        "from": ["origin"],
        "description": "must not stage beside an orphan model child",
        "priority": 0,
    }]
    _insert_exact_execution_event_with_storage(
        project_id=project_id,
        execution_id=execution_id,
        event_type="evidence.relation.model_conflict_candidate",
        storage=storage,
    )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client, project_id, claim, body, "orphan-model-child-apply"
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("storage", _EVENT_STORAGE_ALIAS_COMBINATIONS)
def test_candidate_batch_replay_rejects_extra_model_child_storage_alias(
    client, storage: tuple[bool, bool, bool],
) -> None:
    project_id = _create_project(client, title="model child storage alias replay")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "model-child-alias-claim")
    body = _candidate_apply_body(claim)
    key = "model-child-alias-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    _insert_exact_execution_event_with_storage(
        project_id=project_id,
        execution_id=execution_id,
        event_type="evidence.relation.model_conflict_candidate",
        storage=storage,
    )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(client, project_id, claim, body, key)

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_ignores_model_child_alias_for_unrelated_execution(client) -> None:
    project_id = _create_project(client, title="unrelated model child storage alias")
    unrelated = _claim(client, project_id, "unrelated-model-child-source")
    unrelated_execution_id = unrelated.headers["X-Rabbit-Execution-Id"]
    released = client.post(
        f"/projects/{project_id}/decisions/{unrelated_execution_id}/release",
        headers=_identity_headers(unrelated, key="unrelated-model-child-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    claim = _claim(client, project_id, "unrelated-model-child-current")
    _insert_exact_execution_event_with_storage(
        project_id=project_id,
        execution_id=unrelated_execution_id,
        event_type="evidence.relation.model_conflict_candidate",
        storage=(True, False, True),
    )

    applied = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "unrelated model child alias is outside this execution",
            }
        },
        "unrelated-model-child-apply",
    )

    assert applied.status_code == 200, applied.text


def test_redundant_candidate_replay_rejects_copied_child_despite_zero_manifest(client) -> None:
    project_id = _create_project(client, title="zero manifest copied child")
    _install_candidate_fact(project_id)
    first_claim = _claim(client, project_id, "zero-manifest-source-claim")
    first_body = _candidate_apply_body(first_claim)
    source = _apply(
        client, project_id, first_claim, first_body | {}, "zero-manifest-source-apply"
    )
    assert source.status_code == 200, source.text
    with db.get_conn() as conn:
        source_child = conn.execute(
            "SELECT * FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate'",
            (project_id, first_claim.headers["X-Rabbit-Execution-Id"]),
        ).fetchone()

    replay_claim = _claim(client, project_id, "zero-manifest-replay-claim")
    replay_body = _candidate_apply_body(replay_claim)
    replay_key = "zero-manifest-apply"
    first_redundant = _apply(client, project_id, replay_claim, replay_body | {}, replay_key)
    assert first_redundant.status_code == 200, first_redundant.text
    assert first_redundant.json()["conflict_candidate_results"][0]["status"] == "already_recorded"
    with db.get_conn() as conn:
        next_seq = conn.execute(
            "SELECT max(event_seq) + 1 FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                project_id,
                next_seq,
                source_child["type"],
                replay_claim.headers["X-Rabbit-Execution-Id"],
                source_child["actor_id"],
                source_child["created_at"],
                source_child["payload_json"],
            ),
        )
    replay = _apply(client, project_id, replay_claim, replay_body | {}, replay_key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_candidate_replay_rejects_coherently_changed_batch_apply_key_commitment(
    client,
) -> None:
    from cairn.server.evidence import model_candidate_envelope_sha256
    from cairn.server.models import ModelConflictCandidateEventPayload

    project_id = _create_project(client, title="changed model batch apply key")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "changed-batch-key-claim")
    body = _candidate_apply_body(claim)
    key = "changed-batch-key-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    replacement_key_digest = "1" * 64
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        parent = conn.execute(
            "SELECT * FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type IN ('decision.applied', 'decision.incomplete')",
            (project_id, execution_id),
        ).fetchone()
        child = conn.execute(
            "SELECT * FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate'",
            (project_id, execution_id),
        ).fetchone()
        child_value = json.loads(child["payload_json"])
        child_value["apply_key_sha256"] = replacement_key_digest
        child_payload = ModelConflictCandidateEventPayload.model_validate(
            child_value, strict=True
        )
        envelope = model_candidate_envelope_sha256(
            project_id=project_id,
            execution_id=execution_id,
            event_seq=child["event_seq"],
            actor_id=child["actor_id"],
            created_at=child["created_at"],
            payload=child_payload,
        )
        parent_value = json.loads(parent["payload_json"])
        parent_value["submission_key_sha256"] = replacement_key_digest
        parent_value["model_conflict_batch"]["children"][0]["envelope_sha256"] = envelope
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(child_value, separators=(",", ":")),
                project_id,
                child["event_seq"],
            ),
        )
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(parent_value, separators=(",", ":")),
                project_id,
                parent["event_seq"],
            ),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_candidate_replay_ignores_later_corruption_from_unrelated_execution(client) -> None:
    project_id = _create_project(client, title="isolated later model corruption")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "isolated-child-claim")
    body = _candidate_apply_body(claim)
    key = "isolated-child-apply"
    first = _apply(client, project_id, claim, body | {}, key)
    assert first.status_code == 200, first.text
    successor = _claim(client, project_id, "unrelated-successor-claim")
    assert successor.status_code == 200, successor.text
    with db.get_conn() as conn:
        next_seq = conn.execute(
            "SELECT max(event_seq) + 1 FROM events WHERE project_id = ?", (project_id,)
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, "
            "'evidence.relation.model_conflict_candidate', ?, "
            "'service:other', '2026-01-01T00:00:00Z', '{')",
            (project_id, next_seq, successor.headers["X-Rabbit-Execution-Id"]),
        )
    replay = _apply(client, project_id, claim, body | {}, key)
    assert replay.status_code == 200, replay.text
    assert replay.content == first.content


@pytest.mark.parametrize(
    "corruption",
    [None, "knowledge_revision", "planning_revision", "request_hash", "commitment"],
)
def test_candidate_replay_validates_pre_parent_revision_anchor_and_commitments(
    client, corruption: str | None,
) -> None:
    project_id = _create_project(client, title=f"historical anchor {corruption}")
    _install_candidate_fact(project_id)
    for index in range(2):
        old_claim = _claim(client, project_id, f"anchor-gap-claim-{index}")
        released = client.post(
            f"/projects/{project_id}/decisions/"
            f"{old_claim.headers['X-Rabbit-Execution-Id']}/release",
            headers=_identity_headers(old_claim, key=f"anchor-gap-release-{index}"),
            json={"worker": "planner"},
        )
        assert released.status_code == 200, released.text
    candidate, _, _ = command_evidence(
        project_id=project_id,
        command=ConflictCandidateCommand(
            command="conflict_candidate",
            expected_project_epoch=0,
            reason="operator candidate after non-revision event gaps",
            fact_ids=["origin", "candidate-peer"],
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="anchor-gap-operator",
    )
    claim = _claim(client, project_id, "anchor-gap-final-claim")
    body = _candidate_apply_body(claim)
    key = f"anchor-gap-apply-{corruption}"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    assert first.json()["conflict_candidate_results"][0]["status"] == "already_recorded"
    if corruption is not None:
        with db.get_conn() as conn:
            conn.execute("DROP TRIGGER evidence_events_update_guard")
            row = conn.execute(
                "SELECT payload_json FROM events WHERE project_id = ? AND event_seq = ?",
                (project_id, candidate.event_seq),
            ).fetchone()
            payload = json.loads(row["payload_json"])
            if corruption in {"knowledge_revision", "planning_revision"}:
                payload[corruption] = 2
            elif corruption == "request_hash":
                payload["request_hash"] = "0" * 64
            else:
                payload["submission_key_sha256"] = "A" * 64
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
                (
                    json.dumps(payload, separators=(",", ":")),
                    project_id,
                    candidate.event_seq,
                ),
            )
    replay = _apply(client, project_id, claim, body, key)
    if corruption is None:
        assert replay.status_code == 200, replay.text
        assert replay.content == first.content
    else:
        assert replay.status_code == 409
        assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_candidate_replay_rejects_missing_redundant_operator_authority(client) -> None:
    project_id = _create_project(client, title="missing redundant authority")
    _install_candidate_fact(project_id)
    candidate, _, _ = command_evidence(
        project_id=project_id,
        command=ConflictCandidateCommand(
            command="conflict_candidate",
            expected_project_epoch=0,
            reason="operator authority",
            fact_ids=["origin", "candidate-peer"],
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="missing-authority-operator",
    )
    claim = _claim(client, project_id, "missing-authority-claim")
    body = _candidate_apply_body(claim)
    key = "missing-authority-apply"
    first = _apply(client, project_id, claim, body | {}, key)
    assert first.status_code == 200, first.text
    with db.get_conn() as conn:
        for trigger in (
            "evidence_events_update_guard",
            "evidence_events_delete_guard",
        ):
            conn.execute(f"DROP TRIGGER {trigger}")
        conn.execute(
            "DELETE FROM events WHERE project_id = ? AND event_seq = ?",
            (project_id, candidate.event_seq),
        )
    replay = _apply(client, project_id, claim, body | {}, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_mixed_candidate_completion_records_child_then_continuation_and_replays(client) -> None:
    project_id = _create_project(client, title="mixed candidate completion")
    _install_candidate_fact(project_id)
    _install_candidate_fact(project_id, "candidate-new")
    command_evidence(
        project_id=project_id,
        command=ConflictCandidateCommand(
            command="conflict_candidate",
            expected_project_epoch=0,
            reason="already authoritative",
            fact_ids=["origin", "candidate-peer"],
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="mixed-completion-operator",
    )
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    client.post(
        f"/projects/{project_id}/goals",
        json={
            "description": "still active",
            "parent_goal_id": root,
            "priority": 0,
            "creator": "operator",
        },
    )
    claim = _claim(client, project_id, "mixed-completion-claim")
    body = {
        "basis": _basis(claim),
        "completion": {
            "goal_id": root,
            "from": ["origin"],
            "description": "root complete",
        },
        "conflict_candidates": [
            {
                "fact_ids": ["origin", "candidate-peer"],
                "evidence_ref": {"kind": "fact", "fact_id": "origin"},
                "reason": "already present",
            },
            {
                "fact_ids": ["origin", "candidate-new"],
                "evidence_ref": {"kind": "fact", "fact_id": "origin"},
                "reason": "new conflict",
            },
        ],
        "candidate_model": {"driver": "mock", "configured_model_id": None},
    }
    headers = _identity_headers(claim, key="mixed-completion-apply")
    path = f"/projects/{project_id}/decisions/{claim.headers['X-Rabbit-Execution-Id']}/apply"
    first = client.post(path, headers=headers, json=body)
    assert first.status_code == 200, first.text
    assert [item["status"] for item in first.json()["conflict_candidate_results"]] == [
        "recorded",
        "already_recorded",
    ]
    with db.get_conn() as conn:
        types = [row[0] for row in conn.execute(
            "SELECT type FROM events WHERE execution_id = ? ORDER BY event_seq",
            (claim.headers["X-Rabbit-Execution-Id"],),
        )]
    assert types[-3:] == [
        "decision.applied",
        "evidence.relation.model_conflict_candidate",
        "decision.continue_required",
    ]
    replay = client.post(path, headers=headers, json=body)
    assert replay.status_code == 200, replay.text
    assert replay.content == first.content


@pytest.mark.parametrize("corruption", ["invalid_utf8", "oversized", "type_confused"])
def test_replay_rejects_continuation_storage_corruption(client, corruption: str) -> None:
    project_id = _create_project(client, title=f"continuation storage {corruption}")
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    created = client.post(
        f"/projects/{project_id}/goals",
        json={
            "description": "still active",
            "parent_goal_id": root,
            "priority": 0,
            "creator": "operator",
        },
    )
    assert created.status_code == 201, created.text
    claim = _claim(client, project_id, f"continuation-{corruption}-claim")
    body = {
        "completion": {
            "goal_id": root,
            "from": ["origin"],
            "description": "root complete",
        }
    }
    key = f"continuation-{corruption}-apply"
    assert _apply(client, project_id, claim, body, key).status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        if corruption == "invalid_utf8":
            value = "CAST(X'80' AS TEXT)"
        elif corruption == "oversized":
            value = "printf('%.*c', 16385, 'x')"
        else:
            conn.execute("PRAGMA ignore_check_constraints = ON")
            value = "CAST(payload_json AS BLOB)"
        conn.execute(
            f"UPDATE events SET payload_json = {value} WHERE execution_id = ? "
            "AND type = 'decision.continue_required'",
            (execution_id,),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_completed_project_replay_rejects_coherent_continuation(client) -> None:
    project_id = _create_project(client, title="completed continuation replay")
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    claim = _claim(client, project_id, "completed-continuation-claim")
    body = {
        "completion": {
            "goal_id": root,
            "from": ["origin"],
            "description": "project complete",
        }
    }
    key = "completed-continuation-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    assert first.json()["project"]["status"] == "completed"
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_body_json, response_meta_json, created_at FROM receipts "
            "WHERE project_id = ? AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        response_body = json.loads(receipt["response_body_json"])
        metadata = json.loads(receipt["response_meta_json"])
        continuation_seq = metadata["applied_event_seq"] + 1
        response_body["event_seq"] = continuation_seq
        response_sha = hashlib.sha256(
            automation.canonical_json_bytes(response_body)
        ).hexdigest()
        metadata["continue_event_seq"] = continuation_seq
        metadata["result_event_seq"] = continuation_seq
        metadata["response_sha256"] = response_sha
        terminal = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE execution_id = ? "
            "AND type = 'decision.applied'",
            (execution_id,),
        ).fetchone()
        terminal_payload = json.loads(terminal["payload_json"])
        terminal_payload["response_sha256"] = response_sha
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(terminal_payload, separators=(",", ":")),
                project_id,
                terminal["event_seq"],
            ),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, 'decision.continue_required', ?, "
            "'service:dispatcher', ?, ?)",
            (
                project_id,
                continuation_seq,
                execution_id,
                receipt["created_at"],
                json.dumps({
                    "reason": "active_goals_without_frontier",
                    "completed_goal_id": root,
                }, separators=(",", ":")),
            ),
        )
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = ?",
            (
                json.dumps(response_body, separators=(",", ":")),
                json.dumps(metadata, separators=(",", ":")),
                project_id,
                key,
            ),
        )
    replay = _apply(client, project_id, claim, body, key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def _proposal_anchor_fixture(client, scenario: str):
    project_id = _create_project(client, title=f"fresh proposal anchor {scenario}")
    _install_candidate_fact(project_id)
    _install_candidate_fact(project_id, "candidate-new")
    gap_claim = _claim(client, project_id, f"anchor-{scenario}-gap-claim")
    released = client.post(
        f"/projects/{project_id}/decisions/"
        f"{gap_claim.headers['X-Rabbit-Execution-Id']}/release",
        headers=_identity_headers(gap_claim, key=f"anchor-{scenario}-gap-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    _record_authoritative_candidate(project_id)
    claim = _claim(client, project_id, f"anchor-{scenario}-claim")
    body = _candidate_apply_body(claim)
    if scenario == "new":
        body["conflict_candidates"] = [{
            "fact_ids": ["candidate-new", "origin"],
            "evidence_ref": {"kind": "fact", "fact_id": "origin"},
            "reason": "new frozen conflict",
        }]
    elif scenario == "mixed":
        body["conflict_candidates"].append({
            "fact_ids": ["candidate-new", "origin"],
            "evidence_ref": {"kind": "fact", "fact_id": "origin"},
            "reason": "new frozen conflict",
        })
    return project_id, claim, body


def _fresh_cas_scenario(client, scenario: str):
    if scenario == "candidate_free":
        project_id = _create_project(client, title="fresh CAS candidate-free")
        _record_condition_only_anchor(client, project_id, "fresh-cas-condition")
        claim = _claim(client, project_id, "fresh-cas-candidate-free-claim")
        body = {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "candidate-free fresh CAS",
            }
        }
        return project_id, claim, body
    fixture_scenario = "new" if scenario == "all_new" else "redundant"
    return _proposal_anchor_fixture(client, fixture_scenario)


def _advance_live_knowledge_and_optionally_corrupt_relation_anchor(
    project_id: str, *, corrupt_anchor: bool
) -> None:
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT knowledge_revision FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        next_knowledge_revision = project["knowledge_revision"] + 1
        conn.execute(
            "UPDATE projects SET knowledge_revision = ?, event_seq = event_seq + 1 "
            "WHERE id = ?",
            (next_knowledge_revision, project_id),
        )
        if corrupt_anchor:
            conn.execute("DROP TRIGGER evidence_events_update_guard")
            row = conn.execute(
                "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
                "AND type = 'evidence.relation.conflict_candidate'",
                (project_id,),
            ).fetchone()
            payload = json.loads(row["payload_json"])
            payload["knowledge_revision"] = next_knowledge_revision
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
                (
                    json.dumps(payload, separators=(",", ":")),
                    project_id,
                    row["event_seq"],
                ),
            )


@pytest.mark.parametrize("scenario", ["candidate_free", "all_new", "all_redundant"])
@pytest.mark.parametrize("rolled_back_revision", ["knowledge_revision", "event_seq"])
def test_fresh_apply_cas_rejects_live_revision_below_frozen_basis_without_effects(
    client, scenario: str, rolled_back_revision: str,
) -> None:
    project_id, claim, body = _fresh_cas_scenario(client, scenario)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    basis_value = int(
        claim.headers[
            "X-Rabbit-Knowledge-Revision"
            if rolled_back_revision == "knowledge_revision"
            else "X-Rabbit-Event-Seq"
        ]
    )
    assert basis_value > 0
    with db.get_conn() as conn:
        conn.execute(
            f"UPDATE projects SET {rolled_back_revision} = ? WHERE id = ?",
            (basis_value - 1, project_id),
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        body,
        f"fresh-cas-{scenario}-{rolled_back_revision}-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize(
    ("column", "stored_expression"),
    [
        ("knowledge_revision", "knowledge_revision + 0.5"),
        ("planning_revision", "planning_revision + 0.5"),
        ("event_seq", "event_seq + 0.5"),
        ("event_seq", "CAST(event_seq AS BLOB)"),
        ("project_epoch", "CAST(project_epoch AS BLOB)"),
        ("decide_generation", "decide_generation || 'x'"),
    ],
)
def test_fresh_apply_rejects_non_integer_project_fence_storage_and_rolls_back(
    client, column: str, stored_expression: str,
) -> None:
    project_id = _create_project(client, title=f"fresh malformed {column}")
    claim = _claim(client, project_id, f"fresh-malformed-{column}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            f"UPDATE projects SET {column} = {stored_expression} WHERE id = ?",
            (project_id,),
        )
        assert conn.execute(
            f"SELECT typeof({column}) FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0] != "integer"
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "malformed Project fence storage must not be coerced",
            }
        },
        f"fresh-malformed-{column}-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_accepts_last_i_json_event_boundary(client) -> None:
    maximum = 2**53 - 1
    project_id = _create_project(client, title="fresh valid I-JSON boundary")
    claim = _claim(client, project_id, "fresh-valid-boundary-claim")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?",
            (maximum - 1, project_id),
        )

    applied = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "the final I-JSON event sequence remains valid",
            }
        },
        "fresh-valid-boundary-apply",
    )

    assert applied.status_code == 200, applied.text
    assert applied.json()["knowledge_revision"] == int(
        claim.headers["X-Rabbit-Knowledge-Revision"]
    )
    assert applied.json()["event_seq"] == maximum


def test_fresh_apply_blocks_three_hints_past_i_json_tip_before_staging(client) -> None:
    maximum = 2**53 - 1
    project_id = _create_project(client, title="three hints exhaust decision capacity")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision = ?, event_seq = ? WHERE id = ?",
            (maximum - 2, maximum - 2, project_id),
        )
    claim = _claim(client, project_id, "three-hints-capacity-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    # Public commands must never emit out-of-I-JSON counters. Diagnose the
    # wider SQLite forensic state through a direct offline storage fixture.
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision = ?, event_seq = ? WHERE id = ?",
            (maximum, maximum + 1, project_id),
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "capacity",
                "description": "must retain the exact capacity-blocked result",
            }
        },
        "three-hints-capacity-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "EVENT_SEQUENCE_LIMIT"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("candidate_bearing", [False, True])
def test_fresh_apply_rejects_already_over_i_json_event_tip_before_staging(
    client, candidate_bearing: bool,
) -> None:
    live_tip = 2**53
    project_id = _create_project(
        client, title=f"fresh exhausted I-JSON boundary {candidate_bearing}"
    )
    if candidate_bearing:
        _install_candidate_fact(project_id)
    claim = _claim(
        client, project_id, f"fresh-exhausted-boundary-{candidate_bearing}-claim"
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    body = (
        _candidate_apply_body(claim)
        if candidate_bearing
        else {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "the serialized result has no remaining event slot",
            }
        }
    )
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?", (live_tip, project_id)
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        body,
        f"fresh-exhausted-boundary-{candidate_bearing}-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"] == {
        "code": "EVENT_SEQUENCE_LIMIT",
        "message": "Decision result event sequence exceeds the storage boundary",
    }
    assert len(rejected.content) < 256
    assert "serialized result has no remaining event slot" not in rejected.text
    assert "the two frozen observations disagree" not in rejected.text
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_preflights_planning_revision_increment(client) -> None:
    maximum = 2**53 - 1
    project_id = _create_project(client, title="planning revision capacity")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET planning_revision = ? WHERE id = ?",
            (maximum, project_id),
        )
    claim = _claim(client, project_id, "planning-capacity-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        {
            "steps": [{
                "client_key": "planning-capacity-step",
                "from": ["origin"],
                "description": "must not be staged",
                "priority": 0,
            }]
        },
        "planning-capacity-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "PROJECT_REVISION_LIMIT"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_preflights_final_project_epoch_increment(client) -> None:
    maximum = 2**53 - 1
    project_id = _create_project(client, title="final project epoch capacity")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET project_epoch = ? WHERE id = ?",
            (maximum, project_id),
        )
    claim = _claim(client, project_id, "epoch-capacity-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        {
            "completion": {
                "goal_id": goal_id,
                "from": ["origin"],
                "description": "final goal cannot overflow the epoch",
            }
        },
        "epoch-capacity-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "PROJECT_EPOCH_LIMIT"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("slot_kind", ["child", "continuation"])
def test_fresh_apply_preflights_all_required_result_event_slots(
    client, slot_kind: str,
) -> None:
    maximum = 2**53 - 1
    project_id = _create_project(client, title=f"preflight {slot_kind} event slot")
    if slot_kind == "child":
        _install_candidate_fact(project_id)
        claim = _claim(client, project_id, "preflight-child-slot-claim")
        body = _candidate_apply_body(claim)
    else:
        root_goal = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
        child_goal = client.post(
            f"/projects/{project_id}/goals",
            json={
                "description": "still active after root completion",
                "parent_goal_id": root_goal,
                "priority": 0,
                "creator": "operator",
            },
        )
        assert child_goal.status_code == 201, child_goal.text
        claim = _claim(client, project_id, "preflight-continuation-slot-claim")
        body = {
            "completion": {
                "goal_id": root_goal,
                "from": ["origin"],
                "description": "root complete but child remains active",
            }
        }
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?",
            (maximum - 1, project_id),
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client, project_id, claim, body, f"preflight-{slot_kind}-slot-apply"
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "EVENT_SEQUENCE_LIMIT"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("scenario", ["candidate_free", "all_new", "all_redundant"])
def test_fresh_apply_blocks_knowledge_increase_without_event_gap_and_rolls_back(
    client, scenario: str,
) -> None:
    project_id, claim, body = _fresh_cas_scenario(client, scenario)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision = knowledge_revision + 1 WHERE id = ?",
            (project_id,),
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        body,
        f"fresh-cas-{scenario}-knowledge-without-event",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("corruption", ["fractional_storage", "knowledge_only_advance"])
def test_dispatcher_retains_exact_plan_for_invalid_project_history(
    client, tmp_path, corruption: str,
) -> None:
    project_id = _create_project(client, title=f"dispatcher invalid history {corruption}")
    claim = _claim(client, project_id, f"dispatcher-invalid-{corruption}-claim")
    identity = DecisionIdentity(
        execution_id=claim.headers["X-Rabbit-Execution-Id"],
        project_epoch=int(claim.headers["X-Rabbit-Project-Epoch"]),
        generation=int(claim.headers["X-Rabbit-Generation"]),
        lease_expires_at=claim.headers["X-Rabbit-Lease-Expires-At"],
        knowledge_revision=int(claim.headers["X-Rabbit-Knowledge-Revision"]),
        planning_revision=int(claim.headers["X-Rabbit-Planning-Revision"]),
        event_seq=int(claim.headers["X-Rabbit-Event-Seq"]),
        snapshot_sha256=claim.headers["X-Rabbit-Snapshot-SHA256"],
    )
    frozen_snapshot = _snapshot(client, project_id, claim).content
    project = ProjectDetail.model_validate(client.get(f"/projects/{project_id}").json())
    with db.get_conn() as conn:
        if corruption == "fractional_storage":
            conn.execute(
                "UPDATE projects SET knowledge_revision = knowledge_revision + 0.5 "
                "WHERE id = ?",
                (project_id,),
            )
        else:
            conn.execute(
                "UPDATE projects SET knowledge_revision = knowledge_revision + 1 "
                "WHERE id = ?",
                (project_id,),
            )

    exact_delta = PlanDeltaRequest.model_validate({
        "basis": identity.basis(),
        "no_op": {
            "kind": "terminal_limitation",
            "code": "invalid_project_history",
            "description": "retain this exact blocked plan",
        },
    }, strict=True).model_dump(mode="json", by_alias=True)
    exact_key = f"dispatcher-invalid-{corruption}-apply"
    store = DecisionRecoveryStore(tmp_path / f"dispatcher-invalid-{corruption}")
    record = store.new_record(
        project.project, make_config().workers[0], "graph_changed", "worker-identity"
    )
    record.update(
        version=1,
        status="commit_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=frozen_snapshot.decode(),
        commit_key=exact_key,
        plan_delta=exact_delta,
    )
    store.save(record)
    releases: list[str] = []

    class RecoveryClient:
        def apply_plan(self, target_project_id, target_identity, delta, key):
            response = client.post(
                f"/projects/{target_project_id}/decisions/"
                f"{target_identity.execution_id}/apply",
                headers=target_identity.request_headers() | {"Idempotency-Key": key},
                json=delta.model_dump(mode="json", by_alias=True),
            )
            return ApiResult(
                response.status_code,
                response.json() if response.content else None,
                response.text,
                response.headers,
            )

        def release_decision(self, *_args, **_kwargs):
            releases.append("release")
            raise AssertionError("invalid Project history must not release the Decision")

    before = _fresh_apply_state(project_id, identity.execution_id)
    outcome = decide.run_decision_receipt_recovery(
        RecoveryClient(), store, store.load(project_id)
    )

    assert outcome == "needs_attention"
    saved = store.load(project_id)
    assert saved["reason"] == "apply_blocked:INVALID_PROJECT_HISTORY"
    assert saved["plan_delta"] == exact_delta
    assert saved["commit_key"] == exact_key
    assert releases == []
    assert _fresh_apply_state(project_id, identity.execution_id) == before


def test_fresh_apply_rejects_acknowledgement_trigger_revision_changes_and_rolls_back(
    client,
) -> None:
    project_id = _create_project(client, title="fresh CAS acknowledgement trigger")
    claim = _claim(client, project_id, "fresh-cas-ack-trigger-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER distort_acknowledgement_fence "
            "AFTER UPDATE OF acknowledged_knowledge_revision, "
            "acknowledged_decision_event_seq ON projects BEGIN "
            "UPDATE projects SET knowledge_revision = knowledge_revision + 1, "
            "event_seq = event_seq + 1 WHERE id = NEW.id; END"
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "acknowledgement trigger revisions must roll back",
            }
        },
        "fresh-cas-ack-trigger-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_rejects_inexact_staged_planning_effect_and_rolls_back(client) -> None:
    project_id = _create_project(client, title="fresh staged planning effect")
    claim = _claim(client, project_id, "fresh-staged-planning-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER distort_staged_planning_revision "
            "AFTER INSERT ON steps BEGIN "
            "UPDATE projects SET planning_revision = planning_revision + 1 "
            "WHERE id = NEW.project_id; END"
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        {
            "steps": [{
                "client_key": "distorted-planning-effect",
                "from": ["origin"],
                "description": "must roll back with its staged graph mutation",
                "priority": 0,
            }]
        },
        "fresh-staged-planning-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_rejects_step_trigger_epoch_change_and_rolls_back(client) -> None:
    project_id = _create_project(client, title="fresh staged epoch fence")
    claim = _claim(client, project_id, "fresh-staged-epoch-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER distort_staged_project_epoch AFTER INSERT ON steps BEGIN "
            "UPDATE projects SET project_epoch = project_epoch + 1 "
            "WHERE id = NEW.project_id; END"
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(client, project_id, claim, {
        "steps": [{
            "client_key": "distorted-epoch-effect",
            "from": ["origin"],
            "description": "epoch trigger must roll back",
            "priority": 0,
        }]
    }, "fresh-staged-epoch-apply")

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_apply_rejects_display_trigger_blob_generation_and_rolls_back(client) -> None:
    project_id = _create_project(client, title="fresh staged generation fence")
    claim = _claim(client, project_id, "fresh-staged-generation-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER distort_cleared_decide_generation "
            "AFTER UPDATE OF decide_worker ON projects "
            "WHEN OLD.decide_worker IS NOT NULL AND NEW.decide_worker IS NULL BEGIN "
            "UPDATE projects SET decide_generation = CAST(decide_generation AS BLOB) "
            "WHERE id = NEW.id; END"
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(client, project_id, claim, {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "generation storage trigger must roll back",
        }
    }, "fresh-staged-generation-apply")

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize(
    "mutation_stage",
    ["event", "receipt_fence", "receipt_status", "receipt_body", "receipt_meta", "ack"],
)
def test_fresh_apply_rechecks_fence_after_persistence_triggers_and_rolls_back(
    client, mutation_stage: str,
) -> None:
    project_id = _create_project(client, title=f"fresh {mutation_stage} fence")
    claim = _claim(client, project_id, f"fresh-{mutation_stage}-fence-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        if mutation_stage == "event":
            statement = (
                "UPDATE projects SET knowledge_revision = knowledge_revision + 1 "
                "WHERE id = NEW.project_id;"
            )
        elif mutation_stage == "receipt_fence":
            statement = (
                "UPDATE projects SET planning_revision = planning_revision + 1 "
                "WHERE id = NEW.project_id;"
            )
        elif mutation_stage == "receipt_status":
            statement = "UPDATE receipts SET status_code = 201 WHERE rowid = NEW.rowid;"
        elif mutation_stage == "receipt_body":
            statement = "UPDATE receipts SET response_body_json = '{}' WHERE rowid = NEW.rowid;"
        elif mutation_stage == "receipt_meta":
            statement = "UPDATE receipts SET response_meta_json = '{}' WHERE rowid = NEW.rowid;"
        else:
            statement = (
                "UPDATE projects SET acknowledged_knowledge_revision = "
                "acknowledged_knowledge_revision + 1 WHERE id = NEW.project_id;"
            )
        conn.execute(
            "CREATE TRIGGER distort_apply_persistence AFTER INSERT ON receipts "
            "WHEN NEW.path LIKE '%/apply' BEGIN " + statement + " END"
            if mutation_stage != "event"
            else "CREATE TRIGGER distort_apply_persistence AFTER INSERT ON events "
            "WHEN NEW.type IN ('decision.applied', 'decision.incomplete') BEGIN "
            + statement + " END"
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(client, project_id, claim, {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "persistence trigger must roll back",
        }
    }, f"fresh-{mutation_stage}-fence-apply")

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("scenario", ["candidate_free", "all_new", "all_redundant"])
def test_fresh_apply_cas_allows_forward_knowledge_and_event_gaps(
    client, scenario: str,
) -> None:
    project_id, claim, body = _fresh_cas_scenario(client, scenario)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision = knowledge_revision + 1, "
            "event_seq = event_seq + 1 WHERE id = ?",
            (project_id,),
        )

    first = _apply(client, project_id, claim, body, f"fresh-cas-{scenario}-forward")
    replay = _apply(client, project_id, claim, body, f"fresh-cas-{scenario}-forward")

    assert first.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == first.content


@pytest.mark.parametrize("scenario", ["new", "mixed", "redundant"])
def test_fresh_proposals_reject_relation_anchor_above_frozen_basis(
    client, scenario: str,
) -> None:
    project_id, claim, body = _proposal_anchor_fixture(client, scenario)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    _advance_live_knowledge_and_optionally_corrupt_relation_anchor(
        project_id, corrupt_anchor=True
    )
    before = _fresh_apply_state(project_id, execution_id)

    response = _apply(
        client, project_id, claim, body, f"anchor-{scenario}-corrupt-apply"
    )

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_candidate_free_apply_blocks_corrupt_frozen_relation_anchor(client) -> None:
    project_id, claim, _candidate_body = _proposal_anchor_fixture(client, "redundant")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    _advance_live_knowledge_and_optionally_corrupt_relation_anchor(
        project_id, corrupt_anchor=True,
    )
    before = _fresh_apply_state(project_id, execution_id)

    response = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "corrupt_frozen_anchor",
                "description": "must remain blocked without new candidates",
            }
        },
        "candidate-free-corrupt-anchor-apply",
    )

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_corrupt_frozen_anchor_precedes_post_basis_relation_at_dispatcher_boundary(
    client, tmp_path,
) -> None:
    project_id = _create_project(client, title="corrupt anchor plus post-basis relation")
    condition = _record_condition_only_anchor(
        client, project_id, "combined-anchor-condition"
    )
    claim = _claim(client, project_id, "combined-anchor-claim")
    identity = DecisionIdentity(
        execution_id=claim.headers["X-Rabbit-Execution-Id"],
        project_epoch=int(claim.headers["X-Rabbit-Project-Epoch"]),
        generation=int(claim.headers["X-Rabbit-Generation"]),
        lease_expires_at=claim.headers["X-Rabbit-Lease-Expires-At"],
        knowledge_revision=int(claim.headers["X-Rabbit-Knowledge-Revision"]),
        planning_revision=int(claim.headers["X-Rabbit-Planning-Revision"]),
        event_seq=int(claim.headers["X-Rabbit-Event-Seq"]),
        snapshot_sha256=claim.headers["X-Rabbit-Snapshot-SHA256"],
    )
    frozen_snapshot = _snapshot(client, project_id, claim).content
    project = ProjectDetail.model_validate(client.get(f"/projects/{project_id}").json())

    hint = client.post(
        f"/projects/{project_id}/hints",
        headers={"Idempotency-Key": "combined-anchor-hint"},
        json={"content": "legitimate post-basis hint", "creator": "operator"},
    )
    assert hint.status_code == 201, hint.text
    _install_candidate_fact(project_id, "replacement")
    relation, _, _ = command_evidence(
        project_id=project_id,
        command=SupersedesCommand(
            command="supersedes",
            expected_project_epoch=0,
            reason="legitimate post-basis relation",
            replaced_fact_id="origin",
            replacement_fact_id="replacement",
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="combined-anchor-relation",
    )
    assert condition["event_seq"] < identity.event_seq < relation.event_seq

    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        stored = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND event_seq = ?",
            (project_id, condition["event_seq"]),
        ).fetchone()
        payload = json.loads(stored["payload_json"])
        payload["knowledge_revision"] = identity.knowledge_revision + 1
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(payload, separators=(",", ":")),
                project_id,
                condition["event_seq"],
            ),
        )

    exact_delta = PlanDeltaRequest.model_validate({
        "basis": identity.basis(),
        "no_op": {
            "kind": "terminal_limitation",
            "code": "combined_corruption",
            "description": "retain this exact blocked plan",
        },
    }, strict=True).model_dump(mode="json", by_alias=True)
    exact_key = "combined-anchor-apply"
    store = DecisionRecoveryStore(tmp_path / "combined-anchor-recovery")
    record = store.new_record(
        project.project, make_config().workers[0], "graph_changed", "worker-identity"
    )
    record.update(
        version=1,
        status="commit_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=frozen_snapshot.decode(),
        commit_key=exact_key,
        plan_delta=exact_delta,
    )
    store.save(record)
    releases: list[str] = []

    class RecoveryClient:
        def apply_plan(self, target_project_id, target_identity, delta, key):
            response = client.post(
                f"/projects/{target_project_id}/decisions/"
                f"{target_identity.execution_id}/apply",
                headers=target_identity.request_headers() | {"Idempotency-Key": key},
                json=delta.model_dump(mode="json", by_alias=True),
            )
            return ApiResult(
                response.status_code,
                response.json() if response.content else None,
                response.text,
                response.headers,
            )

        def release_decision(self, *_args, **_kwargs):
            releases.append("release")
            raise AssertionError("blocked invalid history must not release the Decision")

    before = _fresh_apply_state(project_id, identity.execution_id)
    outcome = decide.run_decision_receipt_recovery(
        RecoveryClient(), store, store.load(project_id)
    )

    assert outcome == "needs_attention"
    saved = store.load(project_id)
    assert saved["status"] == "needs_attention"
    assert saved["reason"] == "apply_blocked:INVALID_EVIDENCE_HISTORY"
    assert saved["plan_delta"] == exact_delta
    assert saved["commit_key"] == exact_key
    assert releases == []
    assert _fresh_apply_state(project_id, identity.execution_id) == before


def test_corrupt_condition_materialization_precedes_post_basis_relation_stale(client) -> None:
    project_id = _create_project(client, title="corrupt condition plus post-basis relation")
    condition = _record_condition_only_anchor(
        client, project_id, "combined-material-condition"
    )
    claim = _claim(client, project_id, "combined-material-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    _install_candidate_fact(project_id, "material-replacement")
    relation, _, _ = command_evidence(
        project_id=project_id,
        command=SupersedesCommand(
            command="supersedes",
            expected_project_epoch=0,
            reason="legitimate post-basis relation",
            replaced_fact_id="origin",
            replacement_fact_id="material-replacement",
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key="combined-material-relation",
    )
    assert condition["event_seq"] < int(claim.headers["X-Rabbit-Event-Seq"]) < relation.event_seq
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
        conn.execute(
            "UPDATE evidence_condition_versions SET scope_label = ? "
            "WHERE project_id = ? AND event_seq = ?",
            ("corrupt materialized label", project_id, condition["event_seq"]),
        )
    before = _fresh_apply_state(project_id, execution_id)

    rejected = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "combined_material_corruption",
                "description": "material corruption must remain blocked",
            }
        },
        "combined-material-apply",
    )

    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY", rejected.text
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_proposal_allows_valid_knowledge_and_event_gap_and_replays(client) -> None:
    project_id, claim, body = _proposal_anchor_fixture(client, "redundant-valid-gap")
    _advance_live_knowledge_and_optionally_corrupt_relation_anchor(
        project_id, corrupt_anchor=False
    )
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?",
            (project_id,),
        )

    first = _apply(client, project_id, claim, body, "anchor-valid-gap-apply")
    replay = _apply(client, project_id, claim, body, "anchor-valid-gap-apply")

    assert first.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == first.content


def test_all_redundant_replay_rejects_impossible_knowledge_revision(client) -> None:
    project_id, claim, body = _proposal_anchor_fixture(client, "redundant")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    key = "redundant-impossible-revision-apply"
    first = _apply(client, project_id, claim, body, key)
    assert first.status_code == 200, first.text
    assert first.json()["conflict_candidate_results"][0]["status"] == "already_recorded"

    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        response_body = json.loads(receipt["response_body_json"])
        metadata = json.loads(receipt["response_meta_json"])
        basis = metadata["input_basis"]
        impossible_knowledge_revision = (
            basis["knowledge_revision"]
            + metadata["applied_event_seq"]
            - basis["event_seq"]
        )
        response_body["knowledge_revision"] = impossible_knowledge_revision
        metadata["result_knowledge_revision"] = impossible_knowledge_revision
        response_sha256 = hashlib.sha256(
            automation.canonical_json_bytes(response_body)
        ).hexdigest()
        metadata["response_sha256"] = response_sha256
        terminal = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND execution_id = ? AND type IN ('decision.applied', 'decision.incomplete')",
            (project_id, execution_id),
        ).fetchone()
        terminal_payload = json.loads(terminal["payload_json"])
        assert "model_conflict_batch" not in terminal_payload
        terminal_payload["response_sha256"] = response_sha256
        conn.execute("DROP TRIGGER IF EXISTS evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(terminal_payload, separators=(",", ":")),
                project_id,
                terminal["event_seq"],
            ),
        )
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = ?",
            (
                json.dumps(response_body, separators=(",", ":")),
                json.dumps(metadata, separators=(",", ":")),
                project_id,
                key,
            ),
        )

    replay = _apply(client, project_id, claim, body, key)

    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_APPLY_RECEIPT"


def test_candidate_free_apply_blocks_invalid_frozen_anchor_after_live_change(client) -> None:
    project_id, claim, _ = _proposal_anchor_fixture(client, "candidate-free")
    _advance_live_knowledge_and_optionally_corrupt_relation_anchor(
        project_id, corrupt_anchor=True
    )
    with db.get_conn() as conn:
        next_event_seq = conn.execute(
            "SELECT event_seq + 1 FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = ?",
            (next_event_seq, project_id),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, "
            "payload_json) VALUES (?, ?, 'step.finished', 'test', ?, '{}')",
            (project_id, next_event_seq, utcnow()),
        )
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "candidate-free apply does not consume proposal authority",
        }
    }

    response = _apply(client, project_id, claim, body, "candidate-free-anchor-apply")

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


def _condition_only_candidate_fixture(client, suffix: str):
    project_id = _create_project(client, title=f"condition-only candidate {suffix}")
    condition = _record_condition_only_anchor(
        client, project_id, f"condition-only-anchor-{suffix}"
    )
    for fact_id in ("candidate-a", "candidate-b"):
        _install_candidate_fact(project_id, fact_id)
    claim = _claim(client, project_id, f"condition-only-{suffix}-claim")
    body = {
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "condition-only anchor candidate batch",
        },
        "conflict_candidates": [
            {
                "fact_ids": [fact_id, "origin"],
                "evidence_ref": {"kind": "fact", "fact_id": "origin"},
                "reason": f"all-new conflict {fact_id}",
            }
            for fact_id in ("candidate-a", "candidate-b")
        ],
        "candidate_model": {"driver": "mock", "configured_model_id": None},
    }
    return project_id, condition, claim, body


def test_fresh_all_new_candidates_reject_corrupt_condition_only_revision_anchor(
    client,
) -> None:
    project_id, condition, claim, body = _condition_only_candidate_fixture(
        client, "corrupt"
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    above_basis = int(claim.headers["X-Rabbit-Knowledge-Revision"]) + 1
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        row = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND event_seq = ?",
            (project_id, condition["event_seq"]),
        ).fetchone()
        payload = json.loads(row["payload_json"])
        payload["knowledge_revision"] = above_basis
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(payload, separators=(",", ":")),
                project_id,
                condition["event_seq"],
            ),
        )
        conn.execute(
            "UPDATE projects SET knowledge_revision = ?, event_seq = event_seq + 1 "
            "WHERE id = ?",
            (above_basis, project_id),
        )
    before = _fresh_apply_state(project_id, execution_id)

    response = _apply(
        client, project_id, claim, body, "condition-only-corrupt-anchor-apply"
    )

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


def test_fresh_all_new_candidates_accept_valid_condition_only_revision_anchor(
    client,
) -> None:
    project_id, _condition, claim, body = _condition_only_candidate_fixture(
        client, "valid"
    )

    response = _apply(
        client, project_id, claim, body, "condition-only-valid-anchor-apply"
    )

    assert response.status_code == 200, response.text
    assert [
        result["status"] for result in response.json()["conflict_candidate_results"]
    ] == ["recorded", "recorded"]


def test_candidate_graph_and_child_staging_roll_back_when_receipt_fails(
    client, monkeypatch,
) -> None:
    project_id = _create_project(client, title="candidate staged rollback")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "candidate-rollback-claim")
    body = _candidate_apply_body(claim)
    body.pop("no_op")
    body["steps"] = [{
        "client_key": "rolled-back",
        "from": ["origin"],
        "description": "must roll back",
        "priority": 0,
    }]

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("injected candidate receipt failure")

    monkeypatch.setattr(automation, "record_receipt", fail_receipt)
    blocked = _apply(client, project_id, claim, body, "candidate-rollback-apply")
    assert blocked.status_code == 409
    assert blocked.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT 1 FROM steps WHERE project_id = ?", (project_id,)
        ).fetchone() is None
        assert conn.execute(
            "SELECT 1 FROM events WHERE project_id = ? AND "
            "type = 'evidence.relation.model_conflict_candidate'",
            (project_id,),
        ).fetchone() is None
        assert conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == "claimed"


def test_candidate_relation_capacity_returns_stable_blocked_code_and_rolls_back(
    client, monkeypatch,
) -> None:
    project_id = _create_project(client, title="candidate relation capacity")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "candidate-capacity-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = _fresh_apply_state(project_id, execution_id)
    monkeypatch.setattr(automation, "MAX_EVIDENCE_RELATION_EVENTS", 0)

    response = _apply(
        client, project_id, claim, _candidate_apply_body(claim),
        "candidate-capacity-apply",
    )

    assert response.status_code == 409
    assert response.json() == {
        "detail": {
            "code": "EVIDENCE_RELATION_LIMIT",
            "message": "Evidence relation history exceeds its limit",
        }
    }
    assert _fresh_apply_state(project_id, execution_id) == before


def test_invalid_relation_history_returns_stable_blocked_code_without_internal_text(
    client, monkeypatch,
) -> None:
    from cairn.server import evidence as evidence_service

    project_id = _create_project(client, title="invalid relation history apply")
    claim = _claim(client, project_id, "invalid-history-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = _fresh_apply_state(project_id, execution_id)

    def fail_history(*_args, **_kwargs):
        raise ValueError("SECRET-INTERNAL-EVIDENCE-TEXT")

    monkeypatch.setattr(evidence_service, "_load_relation_history", fail_history)
    response = _apply(
        client,
        project_id,
        claim,
        {
            "no_op": {
                "kind": "terminal_limitation",
                "code": "blocked",
                "description": "preserve exact apply",
            }
        },
        "invalid-history-apply",
    )

    assert response.status_code == 409
    assert response.json()["detail"] == {
        "code": "INVALID_EVIDENCE_HISTORY",
        "message": "Stored evidence history cannot be projected safely",
    }
    assert "SECRET-INTERNAL-EVIDENCE-TEXT" not in response.text
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize(
    ("failure", "status_code", "expected_code"),
    [
        (
            {"code": "INVALID_EVIDENCE_HISTORY", "message": "internal model text"},
            409,
            "INVALID_EVIDENCE_HISTORY",
        ),
        (
            {"code": "EVIDENCE_PROJECTION_TOO_LARGE", "message": "internal model text"},
            413,
            "EVIDENCE_PROJECTION_TOO_LARGE",
        ),
        ("Project snapshot exceeds 8 MiB", 413, "DECISION_SNAPSHOT_TOO_LARGE"),
        ("Project snapshot cannot be canonicalized", 422, "INVALID_PROSPECTIVE_PROJECTION"),
    ],
)
def test_prospective_projection_failure_returns_stable_code_and_rolls_back(
    client, monkeypatch, failure, status_code, expected_code,
) -> None:
    from fastapi import HTTPException

    project_id = _create_project(client, title=f"prospective blocked {expected_code}")
    claim = _claim(client, project_id, f"prospective-{expected_code}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = _fresh_apply_state(project_id, execution_id)

    def fail_projection(*_args, **_kwargs):
        raise HTTPException(status_code, failure)

    monkeypatch.setattr(automation, "build_decision_snapshot", fail_projection)
    response = _apply(
        client,
        project_id,
        claim,
        {
            "steps": [{
                "client_key": "rolled-back-projection-step",
                "from": ["origin"],
                "description": "must roll back",
                "priority": 0,
            }]
        },
        f"prospective-{expected_code}-apply",
    )

    assert response.status_code == status_code
    assert response.json()["detail"]["code"] == expected_code
    assert "internal model text" not in response.text
    assert _fresh_apply_state(project_id, execution_id) == before


def test_real_response_loss_recovery_replays_exact_candidate_apply_and_next_snapshot(
    client, monkeypatch, tmp_path,
) -> None:
    project_id = _create_project(client, title="real candidate response loss recovery")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "real-loss-claim")
    assert claim.status_code == 200, claim.text
    identity = DecisionIdentity.from_headers(claim.headers)
    snapshot_response = _snapshot(client, project_id, claim)
    snapshot = ProjectDetail.model_validate_json(snapshot_response.content, strict=True)
    delta = PlanDeltaRequest.model_validate(_candidate_apply_body(claim), strict=True)
    config = make_config()
    store = DecisionRecoveryStore(tmp_path / "real-response-loss")
    record = store.new_record(
        snapshot.project, config.workers[0], "initial", "worker-identity",
    )
    record.update(
        version=2,
        status="commit_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot_response.content.decode("utf-8"),
        context_policy="rabbit:decision-context:full-v1",
        context_sha256="b" * 64,
        plan_delta=delta.model_dump(mode="json", by_alias=True),
    )
    store.save(record)
    outbound: list[tuple[bytes, str]] = []

    class InProcessSession:
        def request(self, method, url, *, data, headers, **_kwargs):
            prepared = requests.Request(method, url, data=data, headers=headers).prepare()
            body = prepared.body
            assert isinstance(body, bytes)
            outbound.append((body, prepared.headers["Idempotency-Key"]))
            forwarded = client.request(
                method,
                urlsplit(url).path,
                headers=dict(prepared.headers),
                content=body,
            )
            if len(outbound) == 1:
                # Commit reached the real route; only its response was lost.
                raise requests.ConnectionError("injected response loss")
            assert forwarded.headers["X-Rabbit-Receipt-Replayed"] == "true"
            response = requests.Response()
            response.status_code = forwarded.status_code
            response.headers = requests.structures.CaseInsensitiveDict(forwarded.headers)
            response._content = forwarded.content
            response.url = url
            response.request = prepared
            return response

        def close(self):
            return None

    recovery_client = CairnClient("http://in-process.invalid", internal_token=TEST_INTERNAL_TOKEN)
    recovery_client._local.session = InProcessSession()
    monkeypatch.setattr(
        decide,
        "get_driver",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("worker reran")),
    )

    outcome = decide.run_decision_receipt_recovery(
        recovery_client, store, store.load(project_id),
    )

    expected_body = json.dumps(
        delta.model_dump(mode="json", by_alias=True),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    assert outcome == "success"
    assert outbound == [
        (expected_body, record["commit_key"]),
        (expected_body, record["commit_key"]),
    ]
    assert store.load(project_id)["status"] == "done"

    # A separate graph mutation legitimately triggers a later frozen Decision.
    created_step = client.post(
        f"/projects/{project_id}/steps",
        json={
            "from": ["origin"],
            "description": "independently trigger review snapshot",
            "creator": "operator",
        },
    )
    assert created_step.status_code == 201, created_step.text
    next_claim = _claim(
        client, project_id, "post-candidate-review-claim", trigger="graph_changed",
    )
    assert next_claim.status_code == 200, next_claim.text
    next_snapshot_response = _snapshot(client, project_id, next_claim)
    next_identity_headers = dict(next_claim.headers)
    next_identity_headers.update(next_snapshot_response.headers)
    next_identity = DecisionIdentity.from_headers(next_identity_headers)
    next_pin = derive_decision_context_pin(
        next_snapshot_response.content,
        next_identity,
        project_id=project_id,
        project_created_at=snapshot.project.created_at,
    )
    assert next_pin.context.evidence is not None
    model_relation = next_pin.context.evidence.relations[-1]
    assert model_relation.fact_ids == ["candidate-peer", "origin"]
    assert model_relation.audit.actor_kind == "model"
    assessments = {
        assessment.fact_id: assessment
        for assessment in next_pin.context.evidence.fact_assessments
    }
    assert assessments["candidate-peer"].status == "needs_review"
    assert "conflict_candidate" in assessments["candidate-peer"].reason_codes


@pytest.mark.parametrize(
    "content_type",
    [
        b"application/octet-stream",
        b"application/x y+json",
        b"application/+json",
        b"application/vnd.rabbit+json; charset",
        b"application/json; charset = utf-8",
        b'application/json; profile="unterminated',
        b'application/json; profile="caf\x01"',
        b'application/json; profile="caf\\\x01"',
        b"application/json; profile=\xe9",
        b"application/vnd.rabbit+json; charset=utf-8\x01",
    ],
)
def test_apply_route_never_consumes_unsupported_media_stream(
    content_type: bytes,
) -> None:
    route = next(
        candidate
        for candidate in automation_router.router.routes
        if candidate.path.endswith("/apply") and "POST" in candidate.methods
    )
    consumed = False

    async def receive():
        nonlocal consumed
        consumed = True
        raise AssertionError("non-JSON apply stream must not be consumed")

    async def invoke():
        request = Request(
            {
                "type": "http",
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/projects/p/decisions/e/apply",
                "raw_path": b"/projects/p/decisions/e/apply",
                "query_string": b"",
                "headers": [
                    (b"content-type", content_type),
                    (b"content-length", str(1024 * 1024 + 1).encode("ascii")),
                ],
                "client": ("test", 1),
                "server": ("testserver", 80),
            },
            receive,
        )
        return await route.get_route_handler()(request)

    response = asyncio.run(invoke())
    assert response.status_code == 415
    assert consumed is False


def test_apply_media_parser_rejects_many_empty_slots_linearly_before_receive() -> None:
    content_type = b"application/json" + b"; " * 100_000 + b"broken"
    parser = automation_router._MediaTypeParser(content_type)

    assert parser.uses_json_body() is False
    assert parser.character_inspections <= 4 * len(content_type) + 32

    route = next(
        candidate
        for candidate in automation_router.router.routes
        if candidate.path.endswith("/apply") and "POST" in candidate.methods
    )
    consumed = False

    async def receive():
        nonlocal consumed
        consumed = True
        raise AssertionError("malformed media stream must not be consumed")

    async def invoke():
        request = Request(
            {
                "type": "http",
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/projects/p/decisions/e/apply",
                "raw_path": b"/projects/p/decisions/e/apply",
                "query_string": b"",
                "headers": [(b"content-type", content_type)],
                "client": ("test", 1),
                "server": ("testserver", 80),
            },
            receive,
        )
        return await route.get_route_handler()(request)

    response = asyncio.run(invoke())
    assert response.status_code == 415
    assert consumed is False


def test_apply_content_type_normalization_refreshes_cached_headers() -> None:
    request = Request({
        "type": "http",
        "method": "POST",
        "path": "/projects/p/decisions/e/apply",
        "headers": [(b"Content-Type", b"application/json")],
    })
    _ = request.headers

    content_type = automation_router._normalize_apply_content_type(request)

    assert content_type == b"application/json"
    assert request.scope["headers"] == [(b"content-type", b"application/json")]
    assert request.headers["content-type"] == "application/json"


def test_apply_route_never_consumes_multiple_content_type_fields() -> None:
    route = next(
        candidate
        for candidate in automation_router.router.routes
        if candidate.path.endswith("/apply") and "POST" in candidate.methods
    )
    consumed = False

    async def receive():
        nonlocal consumed
        consumed = True
        raise AssertionError("ambiguous apply stream must not be consumed")

    async def invoke():
        request = Request(
            {
                "type": "http",
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/projects/p/decisions/e/apply",
                "raw_path": b"/projects/p/decisions/e/apply",
                "query_string": b"",
                "headers": [
                    (b"Content-Type", b"application/json"),
                    (b"content-TYPE", b"application/x y+json"),
                ],
                "client": ("test", 1),
                "server": ("testserver", 80),
            },
            receive,
        )
        return await route.get_route_handler()(request)

    response = asyncio.run(invoke())
    assert response.status_code == 415
    assert consumed is False


@pytest.mark.parametrize(
    "content_type",
    [
        "application/octet-stream",
        "application/x y+json",
        "application/+json",
        "application/vnd.rabbit+json; charset",
        "application/json; charset = utf-8",
        'application/vnd.rabbit+json; charset="unterminated',
        "text/vnd.rabbit+json",
    ],
)
def test_apply_rejects_invalid_json_media_type_before_typed_parsing(
    client, content_type: str,
) -> None:
    project_id = _create_project(client, title="non-json apply boundary")
    claim = _claim(client, project_id, "non-json-claim")
    response = client.post(
        f"/projects/{project_id}/decisions/{claim.headers['X-Rabbit-Execution-Id']}/apply",
        headers=_identity_headers(claim, key="non-json-apply") | {
            "Content-Type": content_type
        },
        content=b"x" * (1024 * 1024 + 1),
    )
    assert response.status_code == 415
    assert response.json() == {
        "detail": {
            "code": "INVALID_PLAN_DELTA",
            "message": "PlanDelta request requires a JSON media type",
        }
    }


def test_apply_accepts_json_body_without_content_type(client) -> None:
    project_id = _create_project(client, title="missing apply media type")
    claim = _claim(client, project_id, "missing-media-type-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    raw = json.dumps(
        {
            "basis": _basis(claim),
            "steps": [{
                "client_key": "missing-media-type-step",
                "from": ["origin"],
                "description": "Run without an explicit media type",
                "priority": 0,
            }],
        },
        separators=(",", ":"),
    ).encode("utf-8")

    response = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/apply",
        headers=_identity_headers(claim, key="missing-media-type-apply"),
        content=raw,
    )

    assert response.status_code == 200, response.text
    assert response.json()["outcome"] == "planned"
    assert "missing-media-type-step" in response.json()["created_steps"]


@pytest.mark.parametrize(
    ("raw_name", "content_type", "suffix"),
    [
        (b"Content-Type", b"application/json", "mixed-case-name"),
        (
            b"content-type",
            b'application/json; profile="caf\xe9"',
            "obs-text-quoted-string",
        ),
        (
            b"content-type",
            b'application/json; profile="caf\\\xe9"',
            "obs-text-quoted-pair",
        ),
    ],
)
def test_apply_accepts_raw_content_type_name_and_obs_text_parameter(
    client: TestClient,
    raw_name: bytes,
    content_type: bytes,
    suffix: str,
) -> None:
    project_id = _create_project(client, title=f"raw media type {suffix}")
    claim = _claim(client, project_id, f"{suffix}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    body = json.dumps(
        {
            "basis": _basis(claim),
            "steps": [{
                "client_key": f"{suffix}-step",
                "from": ["origin"],
                "description": "Accept the raw media type field",
                "priority": 0,
            }],
        },
        separators=(",", ":"),
    ).encode("utf-8")

    async def raw_header_app(scope, receive, send):
        if scope["type"] == "http":
            scope = dict(scope)
            scope["headers"] = [
                (raw_name if name.lower() == b"content-type" else name, value)
                for name, value in scope["headers"]
            ]
        await app(scope, receive, send)

    async def send_apply() -> httpx.Response:
        raw_headers = [
            (name.encode("ascii"), value.encode("ascii"))
            for name, value in _identity_headers(
                claim, key=f"{suffix}-apply"
            ).items()
        ] + [
            (b"content-type", content_type),
            (b"x-cairn-internal-token", TEST_INTERNAL_TOKEN.encode("ascii")),
        ]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=raw_header_app),
            base_url="http://testserver",
        ) as raw_client:
            return await raw_client.post(
                f"/projects/{project_id}/decisions/{execution_id}/apply",
                headers=raw_headers,
                content=body,
            )

    response = asyncio.run(send_apply())

    assert response.status_code == 200, response.text
    assert response.json()["outcome"] == "planned"
    assert f"{suffix}-step" in response.json()["created_steps"]


@pytest.mark.parametrize(
    "content_type",
    [
        "application/json;",
        "application/json; ; charset=utf-8;;",
        "application/json; charset=utf-8",
        'Application/Vnd.Rabbit+JSON; charset="utf-8"; version=1',
    ],
)
def test_apply_accepts_valid_json_media_type_parameters(
    client, content_type: str,
) -> None:
    project_id = _create_project(client, title="parameterized apply media type")
    claim = _claim(client, project_id, "parameterized-media-type-claim")
    body = {
        "basis": _basis(claim),
        "steps": [{
            "client_key": "parameterized-media-type-step",
            "from": ["origin"],
            "description": "Run with valid media type parameters",
            "priority": 0,
        }],
    }

    response = client.post(
        f"/projects/{project_id}/decisions/"
        f"{claim.headers['X-Rabbit-Execution-Id']}/apply",
        headers=_identity_headers(claim, key="parameterized-media-type-apply") | {
            "Content-Type": content_type
        },
        content=json.dumps(body, separators=(",", ":")).encode("utf-8"),
    )

    assert response.status_code == 200, response.text
    assert response.json()["outcome"] == "planned"


def test_apply_rejects_recursive_duplicate_json_members_without_echo(client) -> None:
    project_id = _create_project(client, title="duplicate candidate JSON")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "duplicate-json-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    basis = json.dumps(_basis(claim), separators=(",", ":"))
    raw = (
        '{"basis":' + basis
        + ',"no_op":{"kind":"work_remains"},'
        '"conflict_candidates":[{"fact_ids":["origin","candidate-peer"],'
        '"evidence_ref":{"kind":"fact","fact_id":"origin","fact_id":"secret"},'
        '"reason":"safe"}],'
        '"candidate_model":{"driver":"mock","configured_model_id":null}}'
    )
    response = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/apply",
        headers=_identity_headers(claim, key="duplicate-json-apply") | {
            "Content-Type": "application/json"
        },
        content=raw,
    )
    assert response.status_code == 422
    assert response.json() == {
        "detail": {"code": "INVALID_PLAN_DELTA", "message": "Invalid PlanDelta request"}
    }
    assert "secret" not in response.text


@pytest.mark.parametrize(
    ("confirmed", "expected_status"),
    [(False, "already_recorded"), (True, "already_confirmed")],
)
def test_redundant_model_candidate_returns_authoritative_operator_event_without_marker(
    client, confirmed: bool, expected_status: str,
) -> None:
    project_id = _create_project(client, title=f"redundant candidate {confirmed}")
    _install_candidate_fact(project_id)
    candidate, _, _ = command_evidence(
        project_id=project_id,
        command=ConflictCandidateCommand(
            command="conflict_candidate",
            expected_project_epoch=0,
            reason="operator observed a possible conflict",
            fact_ids=["origin", "candidate-peer"],
            evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
        ),
        actor_id="user:test",
        submission_key=f"operator-candidate-{confirmed}",
    )
    authoritative_event_seq = candidate.event_seq
    if confirmed:
        confirmation, _, _ = command_evidence(
            project_id=project_id,
            command=ConfirmConflictCommand(
                command="confirm_conflict",
                expected_project_epoch=0,
                reason="operator confirmed the conflict",
                fact_ids=["candidate-peer", "origin"],
                candidate_event_seq=authoritative_event_seq,
                evidence_ref=FactEvidenceRef(kind="fact", fact_id="origin"),
            ),
            actor_id="user:test",
            submission_key="operator-confirmation",
        )
        authoritative_event_seq = confirmation.event_seq

    claim = _claim(client, project_id, f"redundant-claim-{confirmed}")
    applied = client.post(
        f"/projects/{project_id}/decisions/{claim.headers['X-Rabbit-Execution-Id']}/apply",
        headers=_identity_headers(claim, key=f"redundant-apply-{confirmed}"),
        json=_candidate_apply_body(claim),
    )
    assert applied.status_code == 200, applied.text
    assert applied.json()["conflict_candidate_results"] == [{
        "fact_ids": ["candidate-peer", "origin"],
        "status": expected_status,
        "event_seq": authoritative_event_seq,
    }]
    with db.get_conn() as conn:
        terminal = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND execution_id = ? "
            "AND type IN ('decision.applied', 'decision.incomplete')",
            (project_id, claim.headers["X-Rabbit-Execution-Id"]),
        ).fetchone()
        model_count = conn.execute(
            "SELECT count(*) FROM events WHERE project_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate'",
            (project_id,),
        ).fetchone()[0]
    assert "model_conflict_batch" not in json.loads(terminal["payload_json"])
    assert model_count == 0


def test_model_candidate_rejects_post_claim_endpoint_even_when_current_project_has_it(client) -> None:
    project_id = _create_project(client, title="post claim candidate endpoint")
    _install_candidate_fact(project_id)
    claim = _claim(client, project_id, "post-claim-candidate-claim")
    _install_candidate_fact(project_id, "post-claim")
    body = _candidate_apply_body(claim, fact_id="post-claim")
    response = client.post(
        f"/projects/{project_id}/decisions/{claim.headers['X-Rabbit-Execution-Id']}/apply",
        headers=_identity_headers(claim, key="post-claim-candidate-apply"),
        json=body,
    )
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_PLAN_DELTA"


@pytest.mark.parametrize("mutation", ["rewrite_priority", "delete_goal", "abort"])
def test_apply_graph_triggers_cannot_change_or_abort_requested_mutations(
    client, mutation: str,
) -> None:
    project_id = _create_project(client, title=f"graph trigger {mutation}")
    root = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    target = client.post(
        f"/projects/{project_id}/goals",
        json={"description": "target", "parent_goal_id": root, "priority": 0, "creator": "operator"},
    ).json()
    claim = _claim(client, project_id, f"graph-trigger-{mutation}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        if mutation == "rewrite_priority":
            body = "UPDATE steps SET priority = 99 WHERE rowid = NEW.rowid;"
        elif mutation == "delete_goal":
            body = f"DELETE FROM goals WHERE id = '{target['id']}';"
        else:
            body = "SELECT RAISE(ABORT, 'blocked by test trigger');"
        conn.execute(
            "CREATE TRIGGER mutate_requested_step AFTER INSERT ON steps BEGIN "
            + body + " END"
        )
    before = _fresh_apply_state(project_id, execution_id)
    rejected = _apply(
        client, project_id, claim,
        {"steps": [{
            "client_key": "triggered-step", "from": ["origin"],
            "description": "must survive exactly", "goal_id": target["id"], "priority": 3,
        }]},
        f"graph-trigger-{mutation}-apply",
    )
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "GRAPH_WRITE_BLOCKED"
    assert _fresh_apply_state(project_id, execution_id) == before
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT 1 FROM steps WHERE project_id = ? AND description = 'must survive exactly'",
            (project_id,),
        ).fetchone() is None


_STEP_TEST_METADATA = {
    "test_key": "fixture-ready", "test_question": "Is the fixture ready?",
    "test_method": "Read fixture status", "test_condition_fact_ids": ["origin"],
}


@pytest.mark.parametrize("metadata", [
    pytest.param({}, id="legacy"),
    pytest.param(_STEP_TEST_METADATA, id="nonempty-conditions"),
    pytest.param(_STEP_TEST_METADATA | {"test_condition_fact_ids": []}, id="empty-conditions"),
])
def test_step_to_model_round_trips_decision_test_metadata(client, metadata: dict) -> None:
    project_id = _create_project(client, title="Step test metadata readback")
    claim = _claim(client, project_id)
    assert claim.status_code == 200, claim.text
    applied = _apply(client, project_id, claim, {"steps": [{
        "client_key": "check-fixture", "from": ["origin"], "description": "Check fixture status",
        **metadata,
    }]})
    assert applied.status_code == 200, applied.text
    step_id = applied.json()["created_steps"]["check-fixture"]

    detail = client.get(f"/projects/{project_id}")
    later_claim = _claim(client, project_id, "readback-claim")
    assert later_claim.status_code == 200, later_claim.text
    snapshot = _snapshot(client, project_id, later_claim)
    for readback in (detail, snapshot):
        assert readback.status_code == 200, readback.text
        [step] = [row for row in readback.json()["steps"] if row["id"] == step_id]
        assert {name: step[name] for name in _STEP_TEST_METADATA if name in step} == metadata


@pytest.mark.parametrize(("column", "replacement"), [
    ("test_key", "other-fixture"),
    ("test_question", "Different question?"),
    ("test_method", "Different method"),
    ("test_condition_fact_ids", "[]"),
])
def test_apply_rejects_rewritten_step_test_metadata(client, column: str, replacement: str) -> None:
    project_id = _create_project(client, title="Step test metadata verification")
    claim = _claim(client, project_id)
    assert claim.status_code == 200, claim.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER rewrite_step_test_metadata AFTER INSERT ON steps BEGIN "
            f"UPDATE steps SET {column} = '{replacement}' WHERE rowid = NEW.rowid; END"
        )
    before = _fresh_apply_state(project_id, execution_id)
    rejected = _apply(client, project_id, claim, {"steps": [{
        "client_key": "check-fixture", "from": ["origin"], "description": "Check fixture status",
        **_STEP_TEST_METADATA,
    }]})
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"] == {
        "code": "GRAPH_WRITE_BLOCKED", "message": "Stored Project graph differs from the PlanDelta",
    }
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("mutation", ["partial_display", "cleanup_attestation"])
def test_apply_receipt_trigger_cannot_mutate_raw_authority_storage(
    client, mutation: str,
) -> None:
    project_id = _create_project(client, title=f"receipt authority {mutation}")
    claim = _claim(client, project_id, f"receipt-authority-{mutation}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    statement = (
        "UPDATE projects SET decide_trigger = 'forged' WHERE id = NEW.project_id;"
        if mutation == "partial_display"
        else "UPDATE executions SET cleanup_confirmed = 1 WHERE execution_id = NEW.execution_id;"
    )
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER mutate_apply_authority AFTER INSERT ON receipts "
            "WHEN NEW.path LIKE '%/apply' BEGIN " + statement + " END"
        )
    before = _fresh_apply_state(project_id, execution_id)
    rejected = _apply(
        client, project_id, claim,
        {"no_op": {"kind": "terminal_limitation", "code": "bounded", "description": "raw authority check"}},
        f"receipt-authority-{mutation}-apply",
    )
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("corruption", ["bool_knowledge", "bool_planning", "title"])
def test_claim_replay_uses_exact_claim_commitment(client, corruption: str) -> None:
    project_id = _create_project(client, title=f"claim replay exact {corruption}")
    key = f"claim-replay-exact-{corruption}"
    claim = _claim(client, project_id, key)
    assert claim.status_code == 200
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        body = json.loads(row["response_body_json"])
        meta = json.loads(row["response_meta_json"])
        if corruption == "bool_knowledge":
            meta["knowledge_revision"] = False
        elif corruption == "bool_planning":
            meta["planning_revision"] = False
        else:
            body["title"] = "modified title"
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = ?",
            (json.dumps(body), json.dumps(meta), project_id, key),
        )
    replay = _claim(client, project_id, key)
    assert replay.status_code == 409, replay.text


@pytest.mark.parametrize("mutation", ["status", "body", "meta"])
def test_fresh_claim_revalidates_trigger_mutated_receipt_and_rolls_back(
    client, mutation: str,
) -> None:
    project_id = _create_project(client, title=f"fresh claim receipt {mutation}")
    if mutation == "status":
        statement = "UPDATE receipts SET status_code = 201 WHERE rowid = NEW.rowid;"
    elif mutation == "body":
        statement = (
            "UPDATE receipts SET response_body_json = "
            "json_set(response_body_json, '$.title', 'trigger title') WHERE rowid = NEW.rowid;"
        )
    else:
        statement = "UPDATE receipts SET response_meta_json = '{}' WHERE rowid = NEW.rowid;"
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER mutate_claim_receipt AFTER INSERT ON receipts "
            "WHEN NEW.path LIKE '%/decisions/claim' BEGIN " + statement + " END"
        )
    rejected = _claim(client, project_id, f"fresh-claim-trigger-{mutation}")
    assert rejected.status_code == 409, rejected.text
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT 1 FROM executions WHERE project_id = ?", (project_id,)
        ).fetchone() is None
        assert conn.execute(
            "SELECT 1 FROM receipts WHERE project_id = ? AND path LIKE '%/decisions/claim'",
            (project_id,),
        ).fetchone() is None


def test_claim_first_lookup_bounds_overlong_json_integer(client) -> None:
    project_id = _create_project(client, title="claim overlong integer")
    key = "claim-overlong-integer"
    assert _claim(client, project_id, key).status_code == 200
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE project_id = ? AND submission_key = ?",
            (project_id, key),
        ).fetchone()
        meta = json.loads(row["response_meta_json"])
        encoded = json.dumps(meta, separators=(",", ":"))
        encoded = encoded.replace(
            f'"knowledge_revision":{meta["knowledge_revision"]}',
            '"knowledge_revision":' + "9" * 5000,
        )
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? AND submission_key = ?",
            (encoded, project_id, key),
        )
    replay = _claim(client, project_id, key)
    assert replay.status_code == 409, replay.text


def test_fresh_claim_partial_display_trigger_rolls_back(client) -> None:
    project_id = _create_project(client, title="claim partial display")
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER partial_claim_display AFTER INSERT ON receipts "
            "WHEN NEW.path LIKE '%/decisions/claim' BEGIN "
            "UPDATE projects SET decide_worker = NULL WHERE id = NEW.project_id; END"
        )
    rejected = _claim(client, project_id, "claim-partial-display")
    assert rejected.status_code == 409, rejected.text
    with db.get_conn() as conn:
        project = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        assert project["decide_worker"] is None and project["decide_trigger"] is None
        assert conn.execute(
            "SELECT 1 FROM executions WHERE project_id = ?", (project_id,)
        ).fetchone() is None


def test_fresh_heartbeat_revalidates_status_and_raw_state(client) -> None:
    project_id = _create_project(client, title="heartbeat final commitment")
    claim = _claim(client, project_id, "heartbeat-final-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    before = _fresh_apply_state(project_id, execution_id)
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER mutate_heartbeat_receipt AFTER INSERT ON receipts "
            "WHEN NEW.path LIKE '%/heartbeat' BEGIN "
            "UPDATE receipts SET status_code = 201 WHERE rowid = NEW.rowid; "
            "UPDATE projects SET decide_trigger = 'forged' WHERE id = NEW.project_id; END"
        )
    response = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/heartbeat",
        headers=_identity_headers(claim, key="heartbeat-final-key"),
        json={"worker": "planner"},
    )
    assert response.status_code == 409, response.text
    assert _fresh_apply_state(project_id, execution_id) == before


@pytest.mark.parametrize("field", ["knowledge_revision", "planning_revision"])
def test_heartbeat_replay_rejects_boolean_integer_metadata(client, field: str) -> None:
    project_id = _create_project(client, title=f"heartbeat bool {field}")
    claim = _claim(client, project_id, f"heartbeat-bool-{field}-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    key = f"heartbeat-bool-{field}"
    first = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/heartbeat",
        headers=_identity_headers(claim, key=key), json={"worker": "planner"},
    )
    assert first.status_code == 200, first.text
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE submission_key = ?", (key,),
        ).fetchone()
        meta = json.loads(row["response_meta_json"])
        meta[field] = False
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE submission_key = ?",
            (json.dumps(meta, separators=(",", ":")), key),
        )
    replay = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/heartbeat",
        headers=_identity_headers(claim, key=key), json={"worker": "planner"},
    )
    assert replay.status_code == 409, replay.text


def test_historical_heartbeat_replays_after_newer_heartbeat(client) -> None:
    project_id = _create_project(client, title="historical heartbeat replay")
    claim = _claim(client, project_id, "historical-heartbeat-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"
    first = client.post(
        path, headers=_identity_headers(claim, key="historical-heartbeat-1"),
        json={"worker": "planner"},
    )
    assert first.status_code == 200, first.text
    second = client.post(
        path, headers=_identity_headers(claim, key="historical-heartbeat-2"),
        json={"worker": "planner"},
    )
    assert second.status_code == 200, second.text
    replay = client.post(
        path, headers=_identity_headers(claim, key="historical-heartbeat-1"),
        json={"worker": "planner"},
    )
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


def test_terminal_decision_accepts_same_second_identical_compatibility_display(client) -> None:
    project_id = _create_project(client, title="identical compatibility display")
    claim = _claim(client, project_id, "identical-display-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    released = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/release",
        headers=_identity_headers(claim, key="identical-display-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    with db.get_conn() as conn:
        claimed = conn.execute(
            "SELECT created_at, payload_json FROM events WHERE execution_id = ? "
            "AND type = 'decision.claimed'", (execution_id,),
        ).fetchone()
        trigger = json.loads(claimed["payload_json"])["trigger"]
        conn.execute(
            "UPDATE projects SET decide_worker = 'planner', decide_trigger = ?, "
            "decide_started_at = ?, decide_last_heartbeat_at = ? WHERE id = ?",
            (trigger, claimed["created_at"], claimed["created_at"], project_id),
        )
    response = _apply(
        client, project_id, claim,
        {"no_op": {"kind": "terminal_limitation", "code": "late", "description": "late result"}},
        "identical-display-apply",
    )
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "STALE_DECISION_FENCE"


def test_terminal_decision_rejects_stopped_status_without_epoch_transition(client) -> None:
    project_id = _create_project(client, title="stopped without epoch")
    claim = _claim(client, project_id, "stopped-no-epoch-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    released = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/release",
        headers=_identity_headers(claim, key="stopped-no-epoch-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET status = 'stopped' WHERE id = ?", (project_id,))
    response = _apply(
        client, project_id, claim,
        {"no_op": {"kind": "terminal_limitation", "code": "late", "description": "late result"}},
        "stopped-no-epoch-apply",
    )
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"


@pytest.mark.parametrize("terminal", ["release", "expiry"])
def test_decision_cannot_update_execute_from_frozen_snapshot_after_lifecycle_change(
    client, monkeypatch, terminal: str,
) -> None:
    project_id = _create_project(client, title=f"execute lifecycle {terminal}")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "target", "priority": 0, "creator": "operator"},
    ).json()
    client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "backup", "priority": 0, "creator": "operator"},
    )
    execute = _claim_execute(client, project_id, step["id"], f"lifecycle-{terminal}-execute")
    decision = _claim_historical_overlap(client, project_id, execute, f"lifecycle-{terminal}-decision")
    if terminal == "release":
        assert _release_execute(
            client, project_id, step["id"], execute, f"lifecycle-{terminal}-terminal"
        ).status_code == 200
    else:
        monkeypatch.setattr("cairn.server.services.utcnow", lambda: "2099-01-01T00:00:00Z")
        with db.get_conn() as conn:
            from cairn.server.services import expire_workers
            expire_workers(conn, project_id)
    rejected = _apply(
        client, project_id, decision,
        {"step_updates": [{"id": step["id"], "priority": 4}]},
        f"lifecycle-{terminal}-apply",
    )
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PLAN_DELTA"


def test_apply_rejects_terminal_decision_reason_swapped_from_release(client) -> None:
    project_id = _create_project(client, title="terminal reason commitment")
    claim = _claim(client, project_id, "terminal-reason-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    released = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/release",
        headers=_identity_headers(claim, key="terminal-reason-release"),
        json={"worker": "planner"},
    )
    assert released.status_code == 200, released.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET reason = 'project_stopped' WHERE execution_id = ?",
            (execution_id,),
        )
    rejected = _apply(client, project_id, claim, {
        "no_op": {
            "kind": "terminal_limitation", "code": "blocked",
            "description": "must not treat a reason swap as stale",
        }
    }, "terminal-reason-apply")
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_PROJECT_HISTORY"


def test_decision_heartbeat_rejects_uncommitted_extended_lease(client) -> None:
    project_id = _create_project(client, title="forged heartbeat bootstrap")
    claim = _claim(client, project_id, "forged-heartbeat-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2099-12-31T23:59:59Z' "
            "WHERE execution_id = ?", (execution_id,),
        )
    response = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/heartbeat",
        headers=_identity_headers(claim, key="forged-heartbeat-key"),
        json={"worker": "planner"},
    )
    assert response.status_code == 409, response.text
    assert response.json()["detail"] == "Decision heartbeat receipt is invalid"


@pytest.mark.parametrize("tamper", ["middle_receipt", "split_tip", "competing_embedded_tip"])
def test_decision_heartbeat_rejects_tampered_chain_before_renewal_and_replay(client, tamper) -> None:
    project_id = _create_project(client, title="committed history")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"

    def beat(key):
        return client.post(path, headers=_identity_headers(claim, key=key), json={"worker": "planner"})

    for key in ("first", "middle", "last"):
        response = beat(key)
        assert response.status_code == 200, response.text
    with db.get_conn() as conn:
        if tamper == "middle_receipt":
            # Still a valid ProjectMeta; only the committed digest distinguishes it.
            conn.execute(
                "UPDATE receipts SET response_body_json = json_set(response_body_json, '$.title', 'changed') "
                "WHERE execution_id = ? AND submission_key = 'middle'", (execution_id,),
            )
        else:
            snapshot, tip = conn.execute(
                "SELECT input_snapshot_json, decision_heartbeat_tip_json FROM executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            tip = json.loads(tip)
            if tamper == "split_tip":
                tip["chain_sha256"] = "0" * 64
                conn.execute(
                    "UPDATE executions SET decision_heartbeat_tip_json = ? WHERE execution_id = ?",
                    (automation.canonical_json_bytes(tip).decode(), execution_id),
                )
            else:
                envelope = {"version": 1, "heartbeat_chain": tip, "snapshot": json.loads(snapshot)}
                conn.execute(
                    "UPDATE executions SET input_snapshot_json = ? WHERE execution_id = ?",
                    (automation.canonical_json_bytes(envelope).decode(), execution_id),
                )
        state_query = "SELECT * FROM executions WHERE execution_id = ?"
        before = tuple(conn.execute(state_query, (execution_id,)).fetchone())
    for key in ("fresh", "last"):
        rejected = beat(key)
        assert rejected.status_code == 409, rejected.text
        assert rejected.json()["detail"] == "Decision heartbeat receipt is invalid"
    with db.get_conn() as conn:
        assert tuple(conn.execute(state_query, (execution_id,)).fetchone()) == before
        assert conn.execute(
            "SELECT 1 FROM receipts WHERE execution_id = ? AND submission_key = 'fresh'", (execution_id,),
        ).fetchone() is None


def test_decision_multi_heartbeat_chain_preserves_historical_replay(client) -> None:
    project_id = _create_project(client, title="heartbeat lease chain")
    claim = _claim(client, project_id, "heartbeat-chain-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"
    first_headers = _identity_headers(claim, key="heartbeat-chain-first")
    first = client.post(path, headers=first_headers, json={"worker": "planner"})
    assert first.status_code == 200, first.text
    second = client.post(
        path,
        headers=_identity_headers(first, key="heartbeat-chain-second"),
        json={"worker": "planner"},
    )
    assert second.status_code == 200, second.text
    replay = client.post(path, headers=first_headers, json={"worker": "planner"})
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


def test_release_verifies_just_written_receipt_status(client) -> None:
    project_id = _create_project(client, title="release receipt status")
    claim = _claim(client, project_id, "release-status-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER mutate_release_receipt AFTER INSERT ON receipts "
            "WHEN NEW.path LIKE '%/release' BEGIN "
            "UPDATE receipts SET status_code = 201 WHERE rowid = NEW.rowid; END"
        )
    response = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/release",
        headers=_identity_headers(claim, key="release-status-key"),
        json={"worker": "planner"},
    )
    assert response.status_code == 409, response.text
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()["status"] == "claimed"


def test_fresh_apply_rejects_phantom_event_above_project_tip(client) -> None:
    project_id = _create_project(client, title="phantom apply event")
    claim = _claim(client, project_id, "phantom-event-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER add_phantom_goal_event AFTER INSERT ON events "
            "WHEN NEW.type = 'decision.incomplete' BEGIN "
            "INSERT INTO events(project_id,event_seq,type,execution_id,actor_id,created_at,payload_json) "
            "VALUES(NEW.project_id,NEW.event_seq + 1,'goal.created',NEW.execution_id,NEW.actor_id,NEW.created_at,'{}'); END"
        )
    before = _fresh_apply_state(project_id, execution_id)
    response = _apply(client, project_id, claim, {
        "no_op": {
            "kind": "terminal_limitation", "code": "blocked",
            "description": "phantom scheduling event must roll back",
        }
    }, "phantom-event-apply")
    assert response.status_code == 409, response.text
    assert _fresh_apply_state(project_id, execution_id) == before


def test_apply_rolls_back_step_generation_trigger(client) -> None:
    project_id = _create_project(client, title="generation trigger")
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "reprioritize", "creator": "operator"},
    ).json()
    claim = _claim(client, project_id, "generation-trigger-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER mutate_step_generation AFTER UPDATE OF priority ON steps BEGIN "
            "UPDATE steps SET generation = generation + 1 WHERE project_id = NEW.project_id AND id = NEW.id; END"
        )
    before = _fresh_apply_state(project_id, execution_id)
    response = _apply(
        client, project_id, claim,
        {"step_updates": [{"id": step["id"], "priority": 9}]},
        "generation-trigger-apply",
    )
    assert response.status_code == 409, response.text
    assert _fresh_apply_state(project_id, execution_id) == before
