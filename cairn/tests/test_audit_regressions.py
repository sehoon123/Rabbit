from __future__ import annotations

import base64
from concurrent.futures import Future
import json
import logging
import os
from pathlib import Path
import tarfile
import io
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests
from fastapi.testclient import TestClient

from cairn.dispatcher.config import LocalConfig, WorkerConfig
from cairn.dispatcher.contracts import validate_execute_payload
from cairn.dispatcher.output_parser import (
    apply_closing_delimiters,
    extract_json_object,
    required_closing_delimiters,
)
from cairn.dispatcher.prompting import (
    build_decision_context,
    render_prompt,
    serialize_graph,
)
from cairn.dispatcher.protocol.client import (
    ApiResult,
    CairnClient,
    DecisionIdentity,
    ExecuteIdentity,
    ProtocolError,
)
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.process import ManagedProcess, ProcessResult
from cairn.dispatcher.scheduler import loop as loop_module
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.tasks import execute as execute_task
from cairn.dispatcher.workers.adapters.mock import MockDriver
from cairn.dispatcher.workers.adapters.pi import PiDriver
from cairn.server import db
from cairn.server.app import app
from cairn.server.models import Fact, Finding, Goal, ProjectDetail, ProjectMeta, Step
from cairn.server.routers import auth as auth_router
from cairn.server.routers import web_api
from conftest import configure_authenticated_test_client


@pytest.fixture
def api_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "audit-regressions.db")
    with TestClient(app, headers=configure_authenticated_test_client(monkeypatch)) as client:
        yield client


def _make_project(api_client: TestClient, **extra) -> dict:
    payload = {"title": "Audit Test", "origin": "https://target.example", "goal": "Verify audit fixes", **extra}
    resp = api_client.post("/projects", json=payload)
    assert resp.status_code == 201, resp.text
    return resp.json()


# ── Server regressions ───────────────────────────────────────────────


def test_create_project_persists_hints_and_working_count_excludes_abandoned(api_client: TestClient) -> None:
    detail = _make_project(api_client, hints=["  Check /admin  ", "", "Check /api"])
    pid = detail["project"]["id"]
    assert [h["content"] for h in detail["hints"]] == ["Check /admin", "Check /api"]

    # Frontend buildProjectCreateBody submits hint objects {content, creator}; backend must accept
    # both string hints and object hints (skipping blank entries, normalizing creator, zero masking).
    ui_detail = _make_project(
        api_client,
        hints=[
            {"content": "  Check /internal  ", "creator": "  Operator  "},
            {"content": "   ", "creator": "Human"},
            {"content": "Check /metrics", "creator": None},
            {"content": "Check /debug", "creator": "   "},
            {"content": "API_KEY=sk-live-secret123"},
            "Raw string hint",
        ],
    )
    assert [(h["content"], h["creator"]) for h in ui_detail["hints"]] == [
        ("Check /internal", "Operator"),
        ("Check /metrics", "Human"),
        ("Check /debug", "Human"),
        ("API_KEY=sk-live-secret123", "Human"),
        ("Raw string hint", "Human"),
    ]
    for bad_hints in (None, [123], [{}], [{"content": None}]):
        bad_resp = api_client.post(
            "/projects",
            json={"title": "Bad", "origin": "https://t.example", "goal": "Test", "hints": bad_hints},
        )
        assert bad_resp.status_code == 422

    ui_pid = ui_detail["project"]["id"]
    for req_body, expected_content, expected_creator in (
        ({"content": "  Follow-up hint  "}, "Follow-up hint", "Human"),
        ({"content": "Null creator hint", "creator": None}, "Null creator hint", "Human"),
        ({"content": "Blank creator hint", "creator": "   "}, "Blank creator hint", "Human"),
        ({"content": "Bearer tok_raw_secret_999", "creator": "  Operator  "}, "Bearer tok_raw_secret_999", "Operator"),
    ):
        added_hint = api_client.post(f"/projects/{ui_pid}/hints", json=req_body)
        assert added_hint.status_code == 201
        assert added_hint.json()["content"] == expected_content
        assert added_hint.json()["creator"] == expected_creator
    assert api_client.post(f"/projects/{ui_pid}/hints", json={"content": "   "}).status_code == 422

    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Scan", "creator": "planner"},
    ).json()
    claim = api_client.post(f"/projects/{pid}/steps/{step['id']}/claim", json={"worker": "w1"})
    assert claim.status_code == 200

    # Abandon the claimed step: working_step_count must drop to 0.
    patch = api_client.patch(f"/projects/{pid}/steps/{step['id']}", json={"abandoned": True})
    assert patch.status_code == 200
    summaries = api_client.get("/projects").json()
    summary = next(s for s in summaries if s["id"] == pid)
    assert summary["working_step_count"] == 0


def test_update_step_if_unclaimed_ignores_claimed_step(api_client: TestClient) -> None:
    detail = _make_project(api_client)
    pid = detail["project"]["id"]
    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Scan", "creator": "planner"},
    ).json()
    claim = api_client.post(f"/projects/{pid}/steps/{step['id']}/claim", json={"worker": "w1"})
    assert claim.status_code == 200

    # Conditional abandon is a no-op once a worker has claimed the step.
    patched = api_client.patch(
        f"/projects/{pid}/steps/{step['id']}",
        json={"abandoned": True, "if_unclaimed": True},
    )
    assert patched.status_code == 200
    assert patched.json()["abandoned"] is False

    # An unclaimed step is abandoned normally with the same guard.
    step2 = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Scan 2", "creator": "planner"},
    ).json()
    patched2 = api_client.patch(
        f"/projects/{pid}/steps/{step2['id']}",
        json={"abandoned": True, "if_unclaimed": True},
    )
    assert patched2.status_code == 200
    assert patched2.json()["abandoned"] is True


def test_reopen_project_restores_root_goal_and_adds_hint(api_client: TestClient) -> None:
    detail = _make_project(api_client)
    pid = detail["project"]["id"]

    complete = api_client.post(
        f"/projects/{pid}/goals/g001/complete",
        json={"from": ["origin"], "description": "Done", "worker": "planner"},
    )
    assert complete.status_code == 200
    assert api_client.get(f"/projects/{pid}").json()["project"]["status"] == "completed"

    reopen = api_client.post(
        f"/projects/{pid}/reopen",
        json={"description": "Check port 8443 too", "creator": "Operator"},
    )
    assert reopen.status_code == 200

    reopened = api_client.get(f"/projects/{pid}").json()
    assert reopened["project"]["status"] == "active"
    assert reopened["goals"][0]["status"] == "active"
    assert reopened["goals"][0]["completed_at"] is None
    assert reopened["goals"][0]["from"] == []
    assert any(h["content"] == "Check port 8443 too" for h in reopened["hints"])


def test_export_supports_json_yaml_timeline_and_rejects_unknown(api_client: TestClient) -> None:
    pid = _make_project(api_client)["project"]["id"]

    json_resp = api_client.get(f"/projects/{pid}/export?format=json")
    assert json_resp.status_code == 200
    assert "capabilities" in json_resp.json()

    yaml_resp = api_client.get(f"/projects/{pid}/export?format=yaml")
    assert yaml_resp.status_code == 200
    assert "text/yaml" in yaml_resp.headers["content-type"]
    assert pid in yaml_resp.text

    tl_resp = api_client.get(f"/api/projects/{pid}/export?format=timeline")
    assert tl_resp.status_code == 200
    assert isinstance(tl_resp.json()["events"], list)

    bad_resp = api_client.get(f"/projects/{pid}/export?format=xml")
    assert bad_resp.status_code == 422


def test_conclude_step_api_is_atomic_sequential_and_bumps_revisions(api_client: TestClient) -> None:
    pid = _make_project(api_client)["project"]["id"]
    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Probe", "creator": "planner"},
    ).json()
    claim = api_client.post(f"/projects/{pid}/steps/{step['id']}/claim", json={"worker": "w1"})
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }

    conclude = api_client.post(
        f"/api/projects/{pid}/steps/{step['id']}/conclude",
        json={"description": "Found banner", "worker": "w1"},
        headers=headers,
    )
    assert conclude.status_code == 200, conclude.text
    assert conclude.json()["to"] == "f001"
    assert conclude.headers["X-Rabbit-Knowledge-Revision"] == "1"


def test_expire_stale_clears_decide_claim_and_release_decide_checks_generation(
    api_client: TestClient,
) -> None:
    pid = _make_project(api_client)["project"]["id"]
    claim = api_client.post(
        f"/projects/{pid}/decisions/claim",
        json={"worker": "planner-1", "trigger": "initial"},
    )
    assert claim.status_code == 200
    exec_id = claim.headers["X-Rabbit-Execution-Id"]
    gen = claim.headers["X-Rabbit-Generation"]

    # Wrong generation must be rejected with 409.
    stale_release = api_client.post(
        f"/projects/{pid}/decide/release",
        json={"worker": "planner-1", "status": "succeeded"},
        headers={"X-Rabbit-Execution-Id": exec_id, "X-Rabbit-Generation": "999"},
    )
    assert stale_release.status_code == 409

    # Valid release records status='succeeded'.
    ok_release = api_client.post(
        f"/projects/{pid}/decide/release",
        json={"worker": "planner-1", "status": "succeeded"},
        headers={"X-Rabbit-Execution-Id": exec_id, "X-Rabbit-Generation": gen},
    )
    assert ok_release.status_code == 200
    with db.get_conn() as conn:
        row = conn.execute("SELECT status FROM executions WHERE id=?", (exec_id,)).fetchone()
        assert row["status"] == "succeeded"

    # Re-claim and forcibly expire lease -> expire-stale must clear projects.decide_worker.
    claim2 = api_client.post(
        f"/projects/{pid}/decisions/claim",
        json={"worker": "planner-1", "trigger": "graph"},
    )
    exec_id2 = claim2.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?",
            (exec_id2,),
        )
    expired = api_client.post("/executions/expire-stale")
    assert expired.status_code == 200
    assert expired.json()["expired"] == 1
    assert api_client.get(f"/projects/{pid}").json()["project"]["decide"] is None


def test_delete_goal_reparents_and_complete_goal_rejects_duplicate(api_client: TestClient) -> None:
    pid = _make_project(api_client)["project"]["id"]
    sub = api_client.post(
        f"/projects/{pid}/goals",
        json={"description": "Sub-goal", "parent_goal_id": "g001"},
    ).json()
    child = api_client.post(
        f"/projects/{pid}/goals",
        json={"description": "Grandchild", "parent_goal_id": sub["id"]},
    ).json()
    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Sub step", "creator": "planner", "goal_id": sub["id"]},
    ).json()

    deleted = api_client.delete(f"/projects/{pid}/goals/{sub['id']}")
    assert deleted.status_code == 204
    detail = api_client.get(f"/projects/{pid}").json()
    reparented_child = next(g for g in detail["goals"] if g["id"] == child["id"])
    reparented_step = next(s for s in detail["steps"] if s["id"] == step["id"])
    assert reparented_child["parent_goal_id"] == "g001"
    assert reparented_step["goal_id"] == "g001"

    # Complete child goal twice -> second attempt must be 409.
    first = api_client.post(
        f"/projects/{pid}/goals/{child['id']}/complete",
        json={"from": ["origin"], "description": "Done", "worker": "planner"},
    )
    assert first.status_code == 200
    second = api_client.post(
        f"/projects/{pid}/goals/{child['id']}/complete",
        json={"from": ["origin"], "description": "Again", "worker": "planner"},
    )
    assert second.status_code == 409


def test_artifact_empty_provenance_and_sandbox_headers(api_client: TestClient) -> None:
    pid = _make_project(api_client)["project"]["id"]
    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Check", "creator": "planner"},
    ).json()
    claim = api_client.post(f"/projects/{pid}/steps/{step['id']}/claim", json={"worker": "w1"})
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    reg = api_client.post(
        f"/projects/{pid}/artifacts",
        json={
            "kind": "tool_output",
            "media_type": "text/html",
            "content_base64": base64.b64encode(b"<script>alert(1)</script>").decode("ascii"),
            "redaction": "none",
            "provenance": {},
        },
        headers=headers,
    )
    assert reg.status_code == 201
    assert reg.json()["provenance"] == {}
    art_id = reg.json()["artifact_id"]
    content = api_client.get(f"/projects/{pid}/artifacts/{art_id}/content")
    assert content.status_code == 200
    assert content.headers.get("content-security-policy") == "sandbox"
    assert content.headers.get("x-content-type-options") == "nosniff"


def test_registration_flag_and_session_cookie(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "auth.db")
    monkeypatch.setenv("CAIRN_ALLOW_REGISTRATION", "0")
    with TestClient(app) as client:
        captcha = client.get("/api/auth/captcha").json()
        # Look up the answer directly from module state for deterministic verification.
        answer = auth_router._CAPTCHAS[captcha["captcha_id"]][0]
        blocked = client.post(
            "/api/auth/register",
            json={
                "username": "alice",
                "password": "password123",
                "captcha_id": captcha["captcha_id"],
                "captcha_answer": answer,
            },
        )
        assert blocked.status_code == 403

        monkeypatch.setenv("CAIRN_ALLOW_REGISTRATION", "1")
        captcha2 = client.get("/api/auth/captcha").json()
        answer2 = auth_router._CAPTCHAS[captcha2["captcha_id"]][0]
        ok = client.post(
            "/api/auth/register",
            json={
                "username": "alice",
                "password": "password123",
                "captcha_id": captcha2["captcha_id"],
                "captcha_answer": answer2,
            },
        )
        assert ok.status_code == 200
        assert "rabbit_session" in ok.cookies


def test_worker_session_clears_pending_call_on_empty_tool_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cairn.server import db

    db_path = tmp_path / "worker-empty.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    session_file = tmp_path / "worker-empty" / "sessions" / "s1.jsonl"
    session_file.parent.mkdir(parents=True)
    records = [
        {"type": "session", "timestamp": "2026-12-10T12:00:00", "cwd": "/tmp"},
        {
            "type": "message",
            "timestamp": "2026-12-10T12:00:01Z",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "toolCall", "id": "call-empty", "name": "bash", "arguments": {"command": "true"}},
                ],
            },
        },
        {
            "type": "message",
            "timestamp": "2026-12-10T12:00:02Z",
            "message": {
                "role": "toolResult",
                "toolCallId": "call-empty",
                "toolName": "bash",
                "content": [{"type": "text", "text": ""}],
            },
        },
    ]
    session_file.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
    result = web_api.worker_session("worker-empty")
    assert result["phase"] == "thinking"
    assert result["current_action"]["kind"] == "generation"


def test_update_workers_config_preserves_secrets_and_expands_copy_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path = tmp_path / "dispatch.yaml"
    monkeypatch.setenv("CAIRN_DISPATCH_CONFIG", str(cfg_path))
    monkeypatch.setenv("TEST_API_KEY", "real-secret-from-env")
    raw_yaml = (
        "server: http://127.0.0.1:8000\n"
        "runtime:\n"
        "  max_workers: 2\n"
        "  max_running_projects: 1\n"
        "  max_project_workers: 2\n"
        "  interval: 2\n"
        "  execution: local\n"
        "  prompt_group: default\n"
        "tasks:\n"
        "  decide: {timeout: 60, max_steps: 3}\n"
        "  execute: {timeout: 120}\n"
        "workers:\n"
        "  - name: w1\n"
        "    type: pi\n"
        "    enabled: true\n"
        "    task_types: [decide, execute]\n"
        "    max_running: 1\n"
        "    priority: 0\n"
        "    env:\n"
        "      PI_API_KEY: ${TEST_API_KEY}\n"
    )
    cfg_path.write_text(raw_yaml, encoding="utf-8")

    updated = web_api.update_workers_config(
        web_api.WorkersConfigUpdate(
            workers=[
                web_api.WorkerEntry(
                    name="w1",
                    type="pi",
                    enabled=True,
                    task_types=["decide", "execute"],
                    max_running=2,
                    priority=0,
                    env={"PI_API_KEY": "***"},
                )
            ]
        )
    )
    assert updated["accepted"] is True
    on_disk = cfg_path.read_text(encoding="utf-8")
    assert "${TEST_API_KEY}" in on_disk
    assert "real-secret-from-env" not in on_disk


# ── Dispatcher Core regressions ──────────────────────────────────────


def test_cairn_client_uses_thread_local_session_on_worker_threads() -> None:
    client = CairnClient("http://cairn.example")
    owner_session = client._session()
    assert owner_session is client._http

    worker_sessions: list[object] = []

    def worker() -> None:
        worker_sessions.append(client._session())

    t = threading.Thread(target=worker)
    t.start()
    t.join()
    assert len(worker_sessions) == 1
    assert worker_sessions[0] is not client._http
    client.close()


def test_cairn_client_wraps_request_exception_on_snapshot_and_artifact() -> None:
    client = CairnClient("http://cairn.example")
    client._http.get = Mock(side_effect=requests.ConnectionError("boom"))
    identity = DecisionIdentity("e1", 0, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "sha")
    with pytest.raises(ProtocolError) as snap_exc:
        client.get_decision_snapshot("proj_001", identity)
    assert snap_exc.value.status_code == 599

    with pytest.raises(ProtocolError) as art_exc:
        client.get_artifact_content("proj_001", "art_1")
    assert art_exc.value.status_code == 599
    client.close()


def test_prompting_compacts_tight_decision_budget_and_evicts_findings() -> None:
    project = ProjectDetail(
        project=ProjectMeta(
            id="proj_001", title="Big", status="active", created_at="2026-01-01T00:00:00Z",
        ),
        facts=[
            Fact(id="origin", description="A" * 1000),
            Fact(id="f001", description="B" * 2000),
        ],
        steps=[
            Step(
                id="s001", from_=["origin", "f001"], description="Work",
                creator="planner", created_at="2026-01-01T00:00:00Z",
            )
        ],
        goals=[Goal(id="g001", description="Test", created_at="2026-01-01T00:00:00Z")],
        findings=[
            Finding(
                id=f"v{i:03d}", project_id="proj_001", title=f"Vuln {i}",
                description="D" * 300, created_at="2026-01-01T00:00:00Z",
            )
            for i in range(10)
        ],
        hints=[],
    )
    compact = build_decision_context(project, byte_limit=1200)
    assert len(compact.encode("utf-8")) <= 1200

    graph = serialize_graph(project, byte_limit=1500)
    assert len(graph.encode("utf-8")) <= 1500

    assert render_prompt("{a} {b}", {"a": "\x00b\x00 {b}", "b": "OK"}) == "\x00b\x00 {b} OK"


def test_output_parser_handles_crlf_fences_and_apply_closing_delimiters() -> None:
    crlf_fenced = '```json\r\n{"accepted": true, "data": {"description": "ok"}}\r\n```'
    assert extract_json_object(crlf_fenced)["data"]["description"] == "ok"

    truncated_fenced = '```json\r\n{"accepted": true, "data": {"description": "ok"}\r\n```'
    suffix = required_closing_delimiters(truncated_fenced)
    assert suffix == "}"
    repaired = apply_closing_delimiters(truncated_fenced, suffix)
    assert extract_json_object(repaired)["data"]["description"] == "ok"


def test_contracts_strips_condition_ids_and_allows_explicit_nulls() -> None:
    kind, data = validate_execute_payload({
        "accepted": True,
        "data": {
            "description": "Checked endpoint",
            "test_result": None,
            "test": None,
            "finding": {
                "title": "Info leak",
                "description": "Verbose banner",
                "severity": None,
                "kind": None,
                "data": None,
            },
        },
    })
    assert kind == "fact"
    assert data["finding"]["severity"] == "info"
    assert data["finding"]["kind"] == "security_vulnerability"
    assert data["finding"]["data"] == {}

    kind2, data2 = validate_execute_payload({
        "accepted": True,
        "data": {
            "description": "Checked",
            "test_result": "supported",
            "test": {
                "key": "k1",
                "question": "q1",
                "method": None,
                "condition_fact_ids": ["f001", " f001 "],
            },
        },
    })
    assert kind2 == "fact"
    assert data2["test"]["condition_fact_ids"] == ["f001"]


def test_scheduler_isolates_step_retries_per_project_and_cancels_stale_future(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_execute_context", lambda *args, **kwargs: "ctx")
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(
        runtime=SimpleNamespace(max_workers=2, max_running_projects=2, max_project_workers=2),
        workers=[SimpleNamespace(name="w1", enabled=True, task_types=["execute"], max_running=2, priority=0)],
        tasks=SimpleNamespace(execute=SimpleNamespace(recovery_attempts=3)),
    )
    proj_a = SimpleNamespace(
        project=SimpleNamespace(id="proj_a"),
        facts=[SimpleNamespace(id="origin", description="a")],
        steps=[SimpleNamespace(id="s001", to=None, abandoned=False, worker=None, goal_id="g001", priority=1, created_at="2026-01-01T00:00:00Z", failure_count=0)],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
        findings=[],
    )
    proj_b = SimpleNamespace(
        project=SimpleNamespace(id="proj_b"),
        facts=[SimpleNamespace(id="origin", description="b")],
        steps=[SimpleNamespace(id="s001", to=None, abandoned=False, worker=None, goal_id="g001", priority=1, created_at="2026-01-01T00:00:00Z", failure_count=0)],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
        findings=[],
    )
    claimed: list[tuple[str, str]] = []
    loop.client = SimpleNamespace(
        list_projects=lambda: [
            SimpleNamespace(id="proj_a", status="active"),
            SimpleNamespace(id="proj_b", status="active"),
        ],
        get_project=lambda pid: proj_a if pid == "proj_a" else proj_b,
        list_capabilities=lambda pid: [],
        claim_step=lambda pid, sid, w, key: (claimed.append((pid, sid)) or ApiResult(200, headers={
            "X-Rabbit-Execution-Id": "e1", "X-Rabbit-Project-Epoch": "0",
            "X-Rabbit-Generation": "1", "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
        })),
        report_scheduler_state=lambda state: ApiResult(200),
    )
    loop.manager = object()
    loop.executor = SimpleNamespace(submit=lambda *args, **kwargs: Future())
    loop.futures = {}
    loop._step_retry_count = {("proj_a", "s001"): 1}
    loop._step_retry_at = {("proj_a", "s001"): loop_module.time.monotonic() + 60.0}
    loop._retry_cap_warned_steps = set()

    # Stale in-flight future for proj_b/s001 while server shows worker=None must be cancelled, not duplicated.
    stale_cancel = TaskCancellation()
    loop.futures[Future()] = RunningTask("proj_b", "execute", "w1", stale_cancel, step_id="s001")
    loop._dispatch()
    assert stale_cancel.is_cancelled is True
    assert claimed == []

    # Once reaped, proj_b/s001 dispatches even while proj_a/s001 is in backoff.
    loop.futures.clear()
    loop._dispatch()
    assert claimed == [("proj_b", "s001")]


def test_execute_filters_unknown_condition_ids_and_handles_driver_runtime_error(
    monkeypatch, caplog: pytest.LogCaptureFixture,
) -> None:
    published_calls: list[dict] = []
    released_reasons: list[str | None] = []

    class _Client:
        def heartbeat_step(self, *args, **kwargs):
            return ApiResult(200)

        def publish_fact(self, project_id, step_id, desc, kind, source_ids, art_ids, ident, key, **kwargs):
            published_calls.append({"source_ids": source_ids, "test": kwargs.get("test")})
            return ApiResult(201, data=SimpleNamespace(id="f002"))

        def create_finding(self, *args, **kwargs):
            return ApiResult(201)

        def create_capability(self, *args, **kwargs):
            return ApiResult(201)

        def finish_step(self, *args, **kwargs):
            return ApiResult(200)

        def release_step(self, project_id, step_id, worker, ident, key, failure_reason=None):
            released_reasons.append(failure_reason)
            return ApiResult(200)

    class _Manager:
        def ensure_running(self, pid):
            return pid

        def build_exec_process(self, *args, **kwargs):
            return SimpleNamespace(
                start=lambda: None,
                communicate=lambda timeout: ProcessResult(returncode=0, stdout="ok", stderr=""),
            )

    project = ProjectDetail(
        project=ProjectMeta(id="proj_1", title="T", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="target")],
        goals=[Goal(id="g001", description="Test", created_at="2026-01-01T00:00:00Z")],
        steps=[],
        hints=[],
    )
    step = Step(id="s001", from_=["origin"], description="Check", creator="planner", created_at="2026-01-01T00:00:00Z")
    worker = SimpleNamespace(type="mock", env={}, name="w1")
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=10)),
    )
    identity = ExecuteIdentity("e1", 0, 1, "2099-01-01T00:00:00Z")

    # 1) Unknown condition_fact_ids are filtered out instead of causing 404.
    driver_ok = SimpleNamespace(
        prepare_session=lambda: None,
        build_execute=lambda *a: SimpleNamespace(argv=["mock"]),
        extract_response_text=lambda out, err: json.dumps({
            "accepted": True,
            "data": {
                "description": "Done",
                "test_result": "not_observed",
                "test": {
                    "key": "sqli",
                    "question": "SQLi?",
                    "method": "Bounded SQL probe with origin condition baseline.",
                    "condition_fact_ids": ["origin", "f999_hallucinated"],
                },
            },
        }),
    )
    monkeypatch.setattr(execute_task, "get_driver", lambda *a: driver_ok)
    outcome = execute_task.run_execute_task(
        config, _Client(), _Manager(), project, "ctx", step, worker, identity=identity,
    )
    assert outcome == "success"
    assert published_calls[0]["source_ids"] == ["origin"]
    assert published_calls[0]["test"]["condition_fact_ids"] == ["origin"]

    # 2) Driver RuntimeError is classified as process_error without leaking provider error text.
    sentinel = "secret-provider-error-token-123"
    driver_err = SimpleNamespace(
        prepare_session=lambda: None,
        build_execute=lambda *a: SimpleNamespace(argv=["mock"]),
        extract_response_text=lambda out, err: (_ for _ in ()).throw(RuntimeError(sentinel)),
    )
    monkeypatch.setattr(execute_task, "get_driver", lambda *a: driver_err)
    with caplog.at_level(logging.WARNING, logger=execute_task.__name__):
        outcome2 = execute_task.run_execute_task(
            config, _Client(), _Manager(), project, "ctx", step, worker, identity=identity,
        )
    assert outcome2 == "failed"
    assert released_reasons[-1] == "process_error"
    assert sentinel not in caplog.text


# ── Runtime & Adapter regressions ────────────────────────────────────


def test_task_cancellation_fires_process_cancel_once_with_first_reason() -> None:
    calls: list[str] = []
    proc = SimpleNamespace(cancel=lambda reason: calls.append(reason))
    cancel = TaskCancellation()
    cancel.attach_process(proc)
    assert cancel.cancel("first") is True
    assert cancel.cancel("second") is False
    assert calls == ["first"]


def test_managed_process_decodes_split_utf8_and_sets_done_on_resolve_error() -> None:
    euro = "€".encode("utf-8")
    api = SimpleNamespace(
        exec_create=lambda *a, **kw: {"Id": "exec-1"},
        exec_start=lambda *a, **kw: iter([(euro[:2], None), (euro[2:], None)]),
        exec_inspect=lambda eid: (_ for _ in ()).throw(RuntimeError("socket broken")),
    )
    container = SimpleNamespace(id="c1", name="c1", client=SimpleNamespace(api=api))
    proc = ManagedProcess(container, ["echo"], {})
    proc.start()
    result = proc.communicate(timeout=2.0)
    assert result.stdout == "€"
    assert result.returncode == 1


def test_container_text_file_archive_preserves_var_tmp_and_rejects_trailing_slash() -> None:
    with pytest.raises(ValueError):
        ContainerManager._text_file_archive("/tmp/dir/", "x")

    archive_path, raw = ContainerManager._text_file_archive("/var/tmp/sub/file.txt", "hello")
    assert archive_path == "/var/tmp"
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r") as tf:
        names = tf.getnames()
    assert "tmp" not in names
    assert "sub/file.txt" in names


def test_local_backend_workspace_path_and_mode_kwarg(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    workspace = backend.ensure_running("proj_001")
    for bad in ("", ".", "/etc/passwd", "../escape"):
        with pytest.raises(ValueError):
            backend.workspace_file_path(workspace, bad)
    target = backend.workspace_file_path(workspace, "artifact/test.txt")
    backend.write_text_file(workspace, target, "data", mode=0o600)
    assert Path(target).read_text(encoding="utf-8") == "data"


def test_pi_driver_sets_agent_dir_env_and_handles_cli_command_json(tmp_path: Path) -> None:
    worker = WorkerConfig(
        name="pi-local",
        type="pi",
        task_types=["decide", "execute"],
        max_running=1,
        priority=0,
        env={
            "PI_MODEL": "m1",
            "PI_BASE_URL": "https://api.example/v1",
            "PI_API_KEY": "k1",
            "PI_PROVIDER_API": "openai-completions",
            "PI_CODING_AGENT_DIR": str(tmp_path / "agent"),
            "PI_CLI_COMMAND_JSON": '["npx", "pi"]',
            "PI_MODEL_CONTEXT_WINDOW": "   ",
        },
    )
    driver = PiDriver(local=True)
    assert driver.local_binary(worker) == "npx"
    res = driver.build_execute(worker, "hello", None)
    assert res.env == {"PI_CODING_AGENT_DIR": str(tmp_path / "agent")}
    assert (tmp_path / "agent" / "models.json").is_file()


def test_mock_driver_evaluates_rules_before_choices_and_supports_invalid_payload() -> None:
    import subprocess
    worker = WorkerConfig(
        name="mock-1",
        type="mock",
        task_types=["decide", "execute"],
        max_running=1,
        priority=0,
        env={
            "MOCK_DECIDE": json.dumps({
                "delay": [0, 0],
                "outcomes": {
                    "complete": "0", "steps": "0", "noop": "1",
                    "rejected": "0", "invalid_json": "0", "invalid_payload": "0", "command_fail": "0",
                },
                "rules": [{"open_steps_empty": True, "force": "invalid_payload"}],
            })
        },
    )
    driver = MockDriver(local=True)
    prompt = json.dumps({"phase": "decide", "fact_ids": ["origin"], "open_steps": []})
    res = driver.build_execute(worker, prompt, None)
    proc = subprocess.run(res.argv, capture_output=True, text=True, check=True)
    parsed = json.loads(proc.stdout)
    assert parsed["data"] == {"unexpected_key": 1}


# ── P0 / P1 / P2 Unshackling & Architecture Regressions ──────────────


def test_execute_context_preserves_artifact_pointer_capabilities_and_findings() -> None:
    from cairn.dispatcher.prompting import (
        MAX_EVIDENCE_DESCRIPTION,
        build_decision_context,
        build_execute_context,
        detect_goal_mode,
    )
    from cairn.server.models import Capability

    art_id = "art_" + "a" * 32
    long_body = "비밀번호 유출 발견: " + ("X" * (MAX_EVIDENCE_DESCRIPTION + 500)) + f"\n[Full output: artifact/{art_id}]"
    cap_fact = Fact(id="f002", description="admin:SuperSecret123 acquired from /etc/shadow", created_at="2026-01-01T00:00:02Z")
    project = ProjectDetail(
        project=ProjectMeta(
            id="proj_ctx", title="Context", status="active", mode="pentest", created_at="2026-01-01T00:00:00Z",
        ),
        facts=[
            Fact(id="origin", description="https://target.example", created_at="2026-01-01T00:00:00Z"),
            Fact(id="f001", description=long_body, artifact_ids=[art_id], created_at="2026-01-01T00:00:01Z"),
            cap_fact,
        ],
        steps=[
            Step(
                id="s000", from_=["origin"], to="f001", description="Old recon",
                creator="planner", created_at="2026-01-01T00:00:00Z", concluded_at="2026-01-01T00:01:00Z",
            ),
            Step(
                id="s001", from_=["f001"], description="Exploit next",
                creator="planner", created_at="2026-01-01T00:02:00Z",
            ),
        ],
        goals=[Goal(id="g001", description="Find all vulnerabilities", created_at="2026-01-01T00:00:00Z")],
        findings=[
            Finding(
                id="v001", project_id="proj_ctx", fact_id="f001", severity="critical",
                title="SQLi in /login", description="Stacked queries confirmed", location="/login",
                created_at="2026-01-01T00:00:01Z",
            )
        ],
        hints=[],
    )
    caps = [
        Capability(
            id="c001", project_id="proj_ctx", type="credential",
            value_ref="f002", scope="ssh", source_fact_id="f002", acquired_at="2026-01-01T00:00:02Z",
        )
    ]

    exec_ctx = build_execute_context(project, project.steps[1], capabilities=caps)
    assert f"[Full output: artifact/{art_id}]" in exec_ctx
    assert "admin:SuperSecret123" in exec_ctx
    assert "# Confirmed Findings (1):" in exec_ctx
    assert "[critical] SQLi in /login @ /login" in exec_ctx

    dec_ctx = build_decision_context(project, capabilities=caps)
    assert "# Mode: PENTEST" in dec_ctx
    assert "# Recent Completed / Abandoned Steps" in dec_ctx
    assert "s000 (-> f001)" in dec_ctx
    assert "[critical] SQLi in /login @ /login" in dec_ctx

    # Goal mode does not misclassify "flag critical vulnerabilities" as CTF.
    assert detect_goal_mode("Comprehensive pentest and flag critical vulnerabilities") == "pentest"
    assert detect_goal_mode("웹 서비스 모의해킹 수행") == "pentest"
    assert detect_goal_mode("루트 플래그 획득") == "ctf"
    assert detect_goal_mode("Anything", explicit_mode="ctf") == "ctf"


def test_forgiving_parser_multi_findings_and_lossless_raw_fallback(monkeypatch) -> None:
    # Multiple fences + prose braces extract the final envelope cleanly.
    mixed = 'Note: checked {old} endpoint.\n```bash\necho {1}\n```\nFinal:\n```json\n{"accepted": true, "data": {"description": "Found two issues", "findings": [{"title": "XSS", "severity": "MEDIUM", "endpoint": "/search"}, {"title": "IDOR", "severity": "high", "location": "/users/1"}]}}\n```'
    parsed = extract_json_object(mixed)
    kind, data = validate_execute_payload(parsed)
    assert kind == "fact"
    assert len(data["findings"]) == 2
    assert data["findings"][0]["severity"] == "medium"
    assert data["findings"][0]["data"]["endpoint"] == "/search"

    # Lossless raw narrative fallback preserves non-JSON exploitation writeup.
    published_descriptions: list[str] = []

    class _Client:
        def heartbeat_step(self, *a, **kw):
            return ApiResult(200)

        def publish_fact(self, pid, sid, desc, *a, **kw):
            published_descriptions.append(desc)
            return ApiResult(201, data=SimpleNamespace(id="f010"))

        def finish_step(self, *a, **kw):
            return ApiResult(200)

        def release_step(self, *a, **kw):
            return ApiResult(200)

    raw_narrative = (
        "Confirmed RCE via /api/eval using payload `id` returning uid=0(root). "
        "Extracted /root/flag.txt = FLAG{demo_verified_chain}."
    )
    timeouts_seen: list[int | None] = []

    class _Manager:
        def ensure_running(self, pid):
            return pid

        def build_exec_process(self, *a, **kw):
            timeouts_seen.append(kw.get("timeout_seconds"))
            return SimpleNamespace(
                start=lambda: None,
                communicate=lambda timeout: ProcessResult(returncode=0, stdout=raw_narrative, stderr=""),
            )

    driver = SimpleNamespace(
        prepare_session=lambda: None,
        build_execute=lambda *a: SimpleNamespace(argv=["mock"], watch_dir="/tmp/watch"),
        extract_response_text=lambda out, err: out,
    )
    monkeypatch.setattr(execute_task, "get_driver", lambda *a: driver)
    project = ProjectDetail(
        project=ProjectMeta(id="proj_raw", title="Raw", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="target")],
        goals=[Goal(id="g001", description="RCE", created_at="2026-01-01T00:00:00Z")],
        steps=[],
        hints=[],
    )
    step = Step(id="s001", from_=["origin"], description="Exploit", creator="planner", created_at="2026-01-01T00:00:00Z")
    worker = SimpleNamespace(type="mock", env={}, name="w1")
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1234)),
    )
    outcome = execute_task.run_execute_task(
        config, _Client(), _Manager(), project, "ctx", step, worker,
        identity=ExecuteIdentity("e1", 0, 1, "2099-01-01T00:00:00Z"),
    )
    assert outcome == "success"
    assert published_descriptions == [raw_narrative]
    # Local mode with watch_dir must still enforce configured execute timeout.
    assert timeouts_seen == [1234]


def test_pi_driver_enables_context_files_on_execute_and_protects_tmux_on_kill() -> None:
    worker = WorkerConfig(
        name="pi-1",
        type="pi",
        task_types=["decide", "execute"],
        max_running=1,
        priority=0,
        env={
            "PI_MODEL": "m1",
            "PI_BASE_URL": "https://api.example/v1",
            "PI_API_KEY": "k1",
            "PI_PROVIDER_API": "openai-completions",
        },
    )
    driver = PiDriver(local=False)
    exec_cmd = driver.build_execute(worker, "attack", None, project_id="proj_test", execution_id="exec_test")
    decide_cmd = driver.build_decide(worker, "plan", None, project_id="proj_test", execution_id="exec_test")

    assert "--no-context-files" not in exec_cmd.argv
    assert "--no-skills" not in exec_cmd.argv
    assert "[ -f /opt/cairn/pi_tool_timeout.mjs ]" in exec_cmd.argv[2]
    assert "--no-context-files" in decide_cmd.argv
    assert "--no-skills" in decide_cmd.argv

    # Verify _kill_tagged_tree explicitly skips tmux processes.
    captured_cmds: list[list[str]] = []

    class _FakeContainer:
        id = "c1"
        name = "c1"
        client = SimpleNamespace(api=SimpleNamespace())

        def exec_run(self, cmd, **kwargs):
            captured_cmds.append(cmd)
            return SimpleNamespace(exit_code=0)

    proc = ManagedProcess(_FakeContainer(), ["echo"], {})
    assert proc._kill_tagged_tree() is True
    assert "tmux*" in captured_cmds[0][2]


def test_atomic_decide_commit_expire_increments_failure_and_config_masks_secrets(
    api_client: TestClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    detail = _make_project(api_client, mode="pentest")
    pid = detail["project"]["id"]
    assert detail["project"]["mode"] == "pentest"

    claim = api_client.post(
        f"/projects/{pid}/decisions/claim",
        json={"worker": "planner-1", "trigger": "initial"},
    )
    assert claim.status_code == 200
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    commit = api_client.post(
        f"/projects/{pid}/decide/commit",
        json={
            "worker": "planner-1",
            "steps": [{"from": ["origin"], "description": "Enumerate", "goal_id": "g001", "priority": 2}],
            "sub_goals": [{"action": "create", "description": "Escalate", "parent_goal_id": "g001", "priority": 1}],
        },
        headers=headers,
    )
    assert commit.status_code == 200, commit.text
    step_id = commit.json()["created_steps"][0]

    # Claim step, forcibly expire lease, and verify expire-stale increments failure_count.
    s_claim = api_client.post(f"/projects/{pid}/steps/{step_id}/claim", json={"worker": "w1"})
    s_exec_id = s_claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute("UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?", (s_exec_id,))
    exp = api_client.post("/executions/expire-stale")
    assert exp.status_code == 200 and exp.json()["expired"] >= 1
    proj = api_client.get(f"/projects/{pid}").json()
    step_after = next(s for s in proj["steps"] if s["id"] == step_id)
    assert step_after["worker"] is None
    assert step_after["failure_count"] == 1
    assert step_after["failure_reason"] == "lease_expired"

    # Delete a concluded step's fact: step must not become a zombie (to_fact_id=NULL & concluded_at!=NULL).
    s_claim2 = api_client.post(f"/projects/{pid}/steps/{step_id}/claim", json={"worker": "w1"})
    s_headers2 = {
        "X-Rabbit-Execution-Id": s_claim2.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": s_claim2.headers["X-Rabbit-Generation"],
    }
    concluded = api_client.post(
        f"/projects/{pid}/steps/{step_id}/conclude",
        json={"description": "Temp observation"},
        headers=s_headers2,
    ).json()
    del_fact = api_client.delete(f"/projects/{pid}/facts/{concluded['to']}")
    assert del_fact.status_code == 204
    proj2 = api_client.get(f"/projects/{pid}").json()
    step_deleted = next(s for s in proj2["steps"] if s["id"] == step_id)
    assert step_deleted["to"] is None
    assert step_deleted["concluded_at"] is None
    assert step_deleted["abandoned"] is True

    # GET /api/workers/config masks plaintext API keys and preserves them on PUT.
    cfg_path = tmp_path / "mask.yaml"
    monkeypatch.setenv("CAIRN_DISPATCH_CONFIG", str(cfg_path))
    cfg_path.write_text(
        "server: http://127.0.0.1:8000\n"
        "common_env:\n"
        "  PI_API_KEY: sk-super-secret-plaintext\n"
        "runtime:\n"
        "  max_workers: 2\n"
        "  max_running_projects: 1\n"
        "  max_project_workers: 2\n"
        "  interval: 2\n"
        "  execution: local\n"
        "  prompt_group: default\n"
        "tasks:\n"
        "  decide: {timeout: 60, max_steps: 3}\n"
        "  execute: {timeout: 120}\n"
        "workers:\n"
        "  - name: w1\n"
        "    type: pi\n"
        "    enabled: true\n"
        "    task_types: [decide, execute]\n"
        "    max_running: 1\n"
        "    priority: 0\n"
        "    env: {}\n",
        encoding="utf-8",
    )
    got = web_api.workers_config()
    assert "sk-super-secret-plaintext" not in got["config"]
    assert "***" in got["config"]
    saved = web_api.update_workers_config(web_api.WorkersConfigUpdate(config=got["config"]))
    assert saved["accepted"] is True
    assert "sk-super-secret-plaintext" in cfg_path.read_text(encoding="utf-8")


def test_backoff_step_does_not_block_decide_dispatch(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *a, **kw: "graph")
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(
        runtime=SimpleNamespace(max_workers=2, max_running_projects=1, max_project_workers=2),
        workers=[SimpleNamespace(name="w1", enabled=True, task_types=["decide", "execute"], max_running=2, priority=0)],
        tasks=SimpleNamespace(execute=SimpleNamespace(recovery_attempts=3)),
    )
    proj = SimpleNamespace(
        project=SimpleNamespace(id="proj_backoff"),
        facts=[SimpleNamespace(id="origin", description="t")],
        steps=[SimpleNamespace(id="s001", to=None, abandoned=False, worker=None, goal_id="g001", priority=1, created_at="2026-01-01T00:00:00Z", failure_count=1)],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
        findings=[],
    )
    decide_claims = []
    loop.client = SimpleNamespace(
        list_projects=lambda: [SimpleNamespace(id="proj_backoff", status="active")],
        get_project=lambda pid: proj,
        list_capabilities=lambda pid: [],
        claim_decide=lambda pid, w, trig: (decide_claims.append(pid) or ApiResult(200, headers={
            "X-Rabbit-Execution-Id": "d1", "X-Rabbit-Project-Epoch": "0",
            "X-Rabbit-Generation": "1", "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
            "X-Rabbit-Knowledge-Revision": "0", "X-Rabbit-Planning-Revision": "0", "X-Rabbit-Event-Seq": "1",
        })),
        report_scheduler_state=lambda state: ApiResult(200),
    )
    loop.manager = object()
    loop.executor = SimpleNamespace(submit=lambda *a, **kw: Future())
    loop.futures = {}
    loop._step_retry_count = {("proj_backoff", "s001"): 1}
    loop._step_retry_at = {("proj_backoff", "s001"): loop_module.time.monotonic() + 60.0}
    loop._retry_cap_warned_steps = set()

    loop._dispatch()
    assert decide_claims == ["proj_backoff"]


# ── Pre-Commit Gate Audit Blocking Regressions (B-1 .. B-5) ──────────


def test_b1_decide_payload_rejects_broken_json_when_open_steps_exist() -> None:
    from cairn.dispatcher.contracts import validate_decide_payload

    # Explicit empty noop is valid when open_steps is non-empty.
    assert validate_decide_payload({"accepted": True, "data": {}}, open_steps_empty=False, max_steps=3) == ("noop", None)

    # Broken/unrecognized/typo/empty-after-filter payloads must NOT silently become noop.
    for bad in (
        {"host": "10.0.0.1", "port": 8080},
        {"accepted": True, "data": {"unexpected_key": 1}},
        {"accepted": True, "data": {"complete_goal": {"goal_id": "g001"}}},
        {"accepted": True, "data": {"steps": [{"desc": "missing description key"}]}},
        {"accepted": True, "data": {"step_updates": [{"step_id": "s001"}]}},
        {"accepted": True, "data": {"sub_goals": [{"action": "bogus"}]}},
    ):
        with pytest.raises(ValueError):
            validate_decide_payload(bad, open_steps_empty=False, max_steps=3)

    # Valid mutation WITH extra metadata key like reasoning is still accepted.
    kind, data = validate_decide_payload(
        {
            "accepted": True,
            "data": {
                "reasoning": "Pivot to admin panel",
                "steps": [{"from": ["origin"], "description": "Check /admin"}],
            },
        },
        open_steps_empty=False,
        max_steps=3,
    )
    assert kind == "steps"
    assert len(data["steps"]) == 1


def test_b2_output_parser_preserves_truncated_outer_envelope_and_survives_earlier_broken_fence() -> None:
    # 1) Leading prose + truncated outer Execute envelope must NOT steal the inner `finding` dict.
    truncated_with_prose = (
        'Summary:\n'
        '{"accepted": true, "data": {"description": "Found root password=abc and RCE in /api/exec", '
        '"finding": {"title": "RCE in /api/exec", "severity": "critical", '
        '"description": "Executed id as root", "data": {"endpoint": "/api/exec", '
        '"acquired": {"type": "host_access", "scope": "root"}}}'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(truncated_with_prose)
    suffix = required_closing_delimiters(truncated_with_prose)
    assert suffix == "}}"
    repaired = extract_json_object(apply_closing_delimiters(truncated_with_prose, suffix))
    kind, data = validate_execute_payload(repaired)
    assert kind == "fact"
    assert "Found root password=abc" in data["description"]
    assert data["finding"]["title"] == "RCE in /api/exec"
    assert data["finding"]["data"]["acquired"]["type"] == "host_access"

    # 2) Earlier truncated fenced snippet must NOT abort parsing of a later valid envelope fence.
    earlier_broken_fence = (
        "Target returned truncated body:\n"
        '```json\n{"error": "truncated"\n```\n'
        "Final result:\n"
        '```json\n{"accepted": true, "data": {"description": "Parsed final envelope"}}\n```'
    )
    parsed = extract_json_object(earlier_broken_fence)
    assert parsed["data"]["description"] == "Parsed final envelope"


def test_b3_kill_tagged_tree_walks_ancestors_for_tmux_panes() -> None:
    captured_cmds: list[list[str]] = []

    class _FakeContainer:
        id = "c1"
        name = "c1"
        client = SimpleNamespace(api=SimpleNamespace())

        def exec_run(self, cmd, **kwargs):
            captured_cmds.append(cmd)
            return SimpleNamespace(exit_code=0)

    proc = ManagedProcess(_FakeContainer(), ["echo"], {})
    assert proc._kill_tagged_tree() is True
    script = captured_cmds[0][2]
    assert "is_in_tmux()" in script
    assert "PPid:*" in script
    assert 'is_in_tmux "$pid" && continue' in script
    if os.name == "posix" and Path("/bin/sh").exists():
        import subprocess
        syntax = subprocess.run(["/bin/sh", "-n"], input=script, text=True, capture_output=True)
        assert syntax.returncode == 0, syntax.stderr
        dry = subprocess.run(
            ["/bin/sh", "-c", script, "--", "nonexistent-exec-tag-0000"],
            text=True, capture_output=True,
        )
        assert dry.returncode == 1 and dry.stderr == "", (dry.returncode, dry.stderr)


def test_b4_decision_context_recent_closed_steps_sorted_chronologically_not_by_priority() -> None:
    from cairn.dispatcher.prompting import build_decision_context

    # Server returns steps ordered by priority DESC (high priority first, low priority last).
    steps = [
        Step(
            id="s_newest_high", from_=["origin"], to="f001", description="Newest high priority exploit",
            priority=5, creator="planner", created_at="2026-01-01T00:00:00Z",
            concluded_at="2026-01-01T00:20:00Z",
        ),
        *[
            Step(
                id=f"s_old_{i:02d}", from_=["origin"], to="f001", description=f"Old low priority recon {i}",
                priority=0, creator="planner", created_at=f"2026-01-01T00:{i:02d}:00Z",
                concluded_at=f"2026-01-01T00:{i:02d}:30Z",
            )
            for i in range(1, 13)
        ],
    ]
    project = ProjectDetail(
        project=ProjectMeta(id="proj_chrono", title="Chrono", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[
            Fact(id="origin", description="target", created_at="2026-01-01T00:00:00Z"),
            Fact(id="f001", description="obs", created_at="2026-01-01T00:01:00Z"),
        ],
        steps=steps,
        goals=[Goal(id="g001", description="Test", created_at="2026-01-01T00:00:00Z")],
        hints=[],
    )
    ctx = build_decision_context(project)
    assert "s_newest_high" in ctx
    assert "s_old_01" not in ctx
    assert "s_old_02" not in ctx


def test_b5_cancelled_repair_does_not_publish_fact_and_stopped_project_blocks_publish(
    monkeypatch, api_client: TestClient,
) -> None:
    # 1) Cancellation during Pi session format repair must NOT fall back to publishing a Fact.
    published: list[str] = []
    released_reasons: list[str | None] = []
    cancellation = TaskCancellation()

    class _Client:
        def heartbeat_step(self, *a, **kw):
            return ApiResult(200)

        def publish_fact(self, *a, **kw):
            published.append("published")
            return ApiResult(201, data=SimpleNamespace(id="f999"))

        def finish_step(self, *a, **kw):
            return ApiResult(200)

        def release_step(self, pid, sid, w, ident, key, failure_reason=None):
            released_reasons.append(failure_reason)
            return ApiResult(200)

    call_count = [0]

    class _Manager:
        def ensure_running(self, pid):
            return pid

        def build_exec_process(self, *a, **kw):
            call_count[0] += 1
            if call_count[0] == 1:
                return SimpleNamespace(
                    start=lambda: None,
                    communicate=lambda timeout: ProcessResult(
                        returncode=0,
                        stdout="Long non-JSON narrative output with plenty of findings to normally trigger fallback.",
                        stderr="",
                    ),
                )

            def _cancelled_repair(timeout):
                cancellation.cancel("project stopped")
                return ProcessResult(returncode=137, stdout="", stderr="", cancelled=True)

            return SimpleNamespace(start=lambda: None, communicate=_cancelled_repair)

    driver = SimpleNamespace(
        type_name="pi",
        prepare_session=lambda: None,
        extract_session=lambda s, out, err: "sess-123",
        build_execute=lambda *a: SimpleNamespace(argv=["pi"], session=None),
        build_decide=lambda *a: SimpleNamespace(argv=["pi", "--session", "sess-123"]),
        extract_response_text=lambda out, err: out,
    )
    monkeypatch.setattr(execute_task, "get_driver", lambda *a: driver)
    project = ProjectDetail(
        project=ProjectMeta(id="proj_cancel", title="Cancel", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="target")],
        goals=[Goal(id="g001", description="Test", created_at="2026-01-01T00:00:00Z")],
        steps=[],
        hints=[],
    )
    step = Step(id="s001", from_=["origin"], description="Run", creator="planner", created_at="2026-01-01T00:00:00Z")
    worker = SimpleNamespace(type="pi", env={}, name="w1")
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=60)),
    )
    outcome = execute_task.run_execute_task(
        config, _Client(), _Manager(), project, "ctx", step, worker, cancellation,
        identity=ExecuteIdentity("e1", 0, 1, "2099-01-01T00:00:00Z"),
    )
    assert outcome == "failed"
    assert published == []
    assert released_reasons == [None]

    # 2) Server-side publish_fact and finish_step reject mutations on a stopped project.
    pid = _make_project(api_client)["project"]["id"]
    created_step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Scan", "creator": "planner"},
    ).json()
    claim = api_client.post(f"/projects/{pid}/steps/{created_step['id']}/claim", json={"worker": "w1"})
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    assert api_client.put(f"/projects/{pid}/status?status=stopped").status_code == 200
    pub = api_client.post(
        f"/projects/{pid}/steps/{created_step['id']}/facts",
        json={"description": "Late fact", "kind": "observation", "source_fact_ids": [], "artifact_ids": []},
        headers=headers,
    )
    assert pub.status_code == 403


def test_blocking1_parser_refuses_to_steal_nested_finding_or_target_api_json() -> None:
    # 1) Mid-string truncation inside findings array must raise so recovery/fallback runs.
    mid_string = (
        '{"accepted": true, "data": {"description": "Found root creds admin:P@ss123 and SQLi", '
        '"findings": [{"title": "SQLi in /login", "severity": "critical", '
        '"description": "UNION SELECT dumped users", "data": {"endpoint": "/login", '
        '"acquired": {"type": "credential", "scope": "admin"}}}, '
        '{"title": "Weak pass", "description": "Truncated mid-string'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(mid_string)

    # 2) Unescaped quote inside description must raise instead of stealing inner finding.
    unescaped_quote = (
        '{"accepted": true, "data": {"description": "Ran curl -H "Cookie: a=1" and got RCE", '
        '"finding": {"title": "RCE", "severity": "critical", "description": "Command execution via /eval"}}}'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(unescaped_quote)

    # 3) Prose + unclosed markdown fence with mid-string cut must raise instead of stealing finding.
    fenced_mid_string = (
        'Result:\n```json\n{"accepted": true, "data": {"description": "Full narrative", '
        '"finding": {"title": "SSRF", "severity": "high", "description": "Internal metadata read"}, '
        '"note": "cut off mid-string'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(fenced_mid_string)

    # 4) Prose report quoting a target API JSON response must NOT mistake target JSON for a Fact.
    prose_with_target_json = (
        'I exploited /api/admin using leaked JWT.\n'
        'Response: {"result": "ok", "message": "flag{super_secret}"}\n'
        'Also dumped /etc/shadow: root:hash'
    )
    with pytest.raises(ValueError, match="no JSON object found"):
        extract_json_object(prose_with_target_json)

    # 5) Valid prose mentioning /users/{id} before a complete {"accepted": true, ...} envelope still works!
    prose_then_valid = (
        'Checked /users/{id} successfully.\n'
        '{"accepted": true, "data": {"description": "Confirmed IDOR on /users/2"}}'
    )
    assert extract_json_object(prose_then_valid)["data"]["description"] == "Confirmed IDOR on /users/2"


def test_blocking2_completing_subgoal_abandons_claimed_steps_and_excludes_inactive_goal_from_open_steps(
    api_client: TestClient,
) -> None:
    from cairn.dispatcher.prompting import build_decision_context

    pid = _make_project(api_client)["project"]["id"]
    sub = api_client.post(
        f"/projects/{pid}/goals",
        json={"description": "Sub-goal", "parent_goal_id": "g001"},
    ).json()
    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "In-flight sub-goal step", "creator": "planner", "goal_id": sub["id"]},
    ).json()
    claim = api_client.post(f"/projects/{pid}/steps/{step['id']}/claim", json={"worker": "w1"})
    assert claim.status_code == 200
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }

    # Complete the sub-goal while the step is still claimed -> step must become abandoned=True.
    comp = api_client.post(
        f"/projects/{pid}/goals/{sub['id']}/complete",
        json={"from": ["origin"], "description": "Sub-goal done", "worker": "planner"},
    )
    assert comp.status_code == 200

    # Simulate cancelled worker releasing the step.
    rel = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/release",
        json={"worker": "w1"},
        headers=headers,
    )
    assert rel.status_code == 200
    assert rel.json()["abandoned"] is True
    assert rel.json()["worker"] is None

    # Project summary must report 0 unclaimed open steps.
    summaries = api_client.get("/projects").json()
    summary = next(s for s in summaries if s["id"] == pid)
    assert summary["unclaimed_step_count"] == 0

    # Defense-in-depth: even a legacy non-abandoned step pointing to a completed goal
    # is excluded from Decide's open steps context.
    legacy_project = ProjectDetail(
        project=ProjectMeta(id="proj_legacy", title="Legacy", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="target")],
        goals=[
            Goal(id="g001", description="Root", status="active", created_at="2026-01-01T00:00:00Z"),
            Goal(id="g002", description="Done sub", status="completed", parent_goal_id="g001", created_at="2026-01-01T00:00:00Z"),
        ],
        steps=[
            Step(
                id="s_zombie", from_=["origin"], description="Should not show as available",
                goal_id="g002", creator="planner", created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )
    dec_ctx = build_decision_context(legacy_project)
    assert "s_zombie" not in dec_ctx


def test_round3_b1_fenced_target_api_json_never_shadows_cairn_envelope_or_prose_report() -> None:
    # Scenario A: fenced target API JSON followed by valid unfenced Cairn envelope
    scenario_a = (
        'Target returned:\n```json\n{"result": "ok", "message": "user created"}\n```\n'
        '{"accepted": true, "data": {"description": "Confirmed RCE and extracted FLAG{real}", '
        '"findings": [{"title": "RCE", "severity": "critical", "description": "Executes shell"}]}}'
    )
    parsed_a = extract_json_object(scenario_a)
    assert parsed_a["accepted"] is True
    assert "FLAG{real}" in parsed_a["data"]["description"]
    assert len(parsed_a["data"]["findings"]) == 1

    # Scenario B: fenced target API JSON followed by truncated unclosed Cairn envelope -> must raise for recovery
    scenario_b = (
        'Login worked:\n```json\n{"result": "ok", "message": "logged in"}\n```\n'
        '```json\n{"accepted": true, "data": {"description": "Dumped DB admin:secret123", '
        '"finding": {"title": "SQLi"'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(scenario_b)

    # Scenario C: prose report with fenced target API JSON and NO Cairn envelope -> must raise for repair/raw fallback
    scenario_c = (
        'Exploited /api/admin and got root flag FLAG{preserved}.\n'
        '```json\n{"result": "ok", "message": "Welcome admin", "token": "jwt_abc123"}\n```\n'
        'Credentials: admin:P@ss123'
    )
    with pytest.raises(ValueError, match="no JSON object found"):
        extract_json_object(scenario_c)

    # Sole fenced unwrapped JSON without surrounding prose still works
    sole_fenced = '```json\n{"summary": "Port 80 open"}\n```'
    assert extract_json_object(sole_fenced) == {"summary": "Port 80 open"}


def test_round3_b2_b3_workers_config_422_never_leaks_secrets_and_test_accepts_ui_fields(
    api_client: TestClient, tmp_path: Path, monkeypatch,
) -> None:
    cfg_path = tmp_path / "dispatch.yaml"
    cfg_path.write_text(
        "server: http://127.0.0.1:8000\n"
        "common_env:\n"
        "  PI_API_KEY: sk-LEAKED-KEY-9876543210\n"
        "  PI_MODEL: gpt-4o\n"
        "workers:\n"
        "  - name: worker-1\n"
        "    type: pi\n"
        "    enabled: true\n"
        "    task_types: [decide, execute]\n"
        "    max_running: 1\n"
        "    priority: 0\n"
        "    env:\n"
        "      PI_API_KEY: sk-WORKER-SECRET-55555\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CAIRN_DISPATCH_CONFIG", str(cfg_path))

    # [B-2] Validation error on PUT /api/workers/config must NEVER leak restored plaintext API keys
    bad_yaml = (
        "server: http://127.0.0.1:8000\n"
        "common_env:\n"
        "  PI_API_KEY: '***'\n"
        "  PI_MODEL_CONTEXT_WINDOW: not-an-int\n"
        "workers:\n"
        "  - name: worker-1\n"
        "    type: pi\n"
        "    enabled: true\n"
        "    task_types: [decide, execute]\n"
        "    max_running: 1\n"
        "    priority: 0\n"
    )
    resp_422 = api_client.put("/api/workers/config", json={"config": bad_yaml})
    assert resp_422.status_code == 422
    assert "sk-LEAKED-KEY-9876543210" not in resp_422.text
    assert "sk-WORKER-SECRET-55555" not in resp_422.text

    # [B-3] POST /api/workers/config/test must accept UI metadata fields + masked secret
    ui_worker_payload = {
        "worker": {
            "name": "worker-1",
            "type": "pi",
            "enabled": True,
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "pi_execute_backend": "cli",
            "secret_env_keys": ["PI_API_KEY"],
            "env": {
                "PI_API_KEY": "***",
                "PI_MODEL": "gpt-4o",
            },
        }
    }
    test_resp = api_client.post("/api/workers/config/test", json=ui_worker_payload)
    assert test_resp.status_code == 200
    assert test_resp.json()["ok"] is True
    assert test_resp.json()["worker_name"] == "worker-1"


def test_coerce_int_handles_double_minus_and_unicode_digits() -> None:
    from cairn.dispatcher.contracts import _coerce_int

    assert _coerce_int("--1", default=5) == 5
    assert _coerce_int("²", default=7) == 7
    assert _coerce_int("①", default=3) == 3
    assert _coerce_int("-2", default=0) == -2
    assert _coerce_int(" 42 ", default=0) == 42


def test_heartbeat_rejects_abandoned_step_and_finish_is_idempotent_on_retry(
    api_client: TestClient,
) -> None:
    pid = _make_project(api_client)["project"]["id"]
    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Active step", "creator": "planner"},
    ).json()
    claim = api_client.post(f"/projects/{pid}/steps/{step['id']}/claim", json={"worker": "w1"})
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    fact = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/facts",
        headers=headers,
        json={"description": "Confirmed evidence", "kind": "observation", "source_fact_ids": ["origin"], "artifact_ids": []},
    )
    assert fact.status_code == 201
    fid = fact.json()["id"]

    # First finish succeeds; idempotent retry with same execution + outcome_fact_id also returns 200.
    fin1 = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/finish",
        headers=headers,
        json={"outcome_fact_id": fid},
    )
    assert fin1.status_code == 200
    fin2 = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/finish",
        headers=headers,
        json={"outcome_fact_id": fid},
    )
    assert fin2.status_code == 200
    assert fin2.json()["to"] == fid

    # Heartbeat on an abandoned step must immediately return 409 so worker cancels cleanly.
    step2 = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Step to abandon", "creator": "planner"},
    ).json()
    claim2 = api_client.post(f"/projects/{pid}/steps/{step2['id']}/claim", json={"worker": "w2"})
    headers2 = {
        "X-Rabbit-Execution-Id": claim2.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim2.headers["X-Rabbit-Generation"],
    }
    assert api_client.patch(f"/projects/{pid}/steps/{step2['id']}", json={"abandoned": True}).status_code == 200
    hb = api_client.post(
        f"/projects/{pid}/steps/{step2['id']}/heartbeat",
        headers=headers2,
        json={"worker": "w2"},
    )
    assert hb.status_code == 409


def test_decide_protects_healthy_in_flight_workers_from_premature_abandon(monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ApiResult, DecisionIdentity
    from cairn.dispatcher.tasks import decide as decide_module

    project = ProjectDetail(
        project=ProjectMeta(id="proj_guard", title="Guard", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="10.10.10.10")],
        goals=[Goal(id="g001", description="Get root flag", status="active", created_at="2026-01-01T00:00:00Z")],
        steps=[
            Step(
                id="s001", from_=["origin"], description="Healthy active RCE worker",
                goal_id="g001", priority=1, creator="planner", worker="worker-6",
                failure_count=0, created_at="2026-01-01T00:00:00Z",
            ),
            Step(
                id="s002", from_=["origin"], description="Repeatedly failing worker",
                goal_id="g001", priority=2, creator="planner", worker="worker-4",
                failure_count=2, created_at="2026-01-01T00:00:01Z",
            ),
            Step(
                id="s003", from_=["origin"], description="Unclaimed obsolete step",
                goal_id="g001", priority=3, creator="planner", worker=None,
                failure_count=0, created_at="2026-01-01T00:00:02Z",
            ),
        ],
        hints=[],
    )

    committed: list[dict] = []

    class FakeClient:
        def heartbeat_decide(self, *a, **kw):
            return ApiResult(200)

        def commit_decide(self, project_id, worker_name, mutations, identity=None):
            committed.append(mutations)
            return ApiResult(200, data={"accepted": True})

        def release_decide(self, *a, **kw):
            return ApiResult(200)

    class FakeDriver:
        def prepare_session(self):
            return None

        def build_decide(self, worker, prompt, session):
            return SimpleNamespace(argv=["fake"], env={}, files={}, watch_dir=None)

        def extract_response_text(self, stdout, stderr):
            return stdout

    monkeypatch.setattr(decide_module, "get_driver", lambda *a, **kw: FakeDriver())
    monkeypatch.setattr(
        decide_module,
        "_invoke",
        lambda *a, **kw: ProcessResult(
            returncode=0,
            stdout=json.dumps({
                "accepted": True,
                "data": {
                    "step_updates": [
                        {"id": "s001", "action": "abandon"},
                        {"id": "s002", "action": "abandon"},
                        {"id": "s003", "action": "abandon"},
                    ]
                },
            }),
            stderr="",
        ),
    )

    cfg = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="default", execution="container"),
        tasks=SimpleNamespace(
            decide=SimpleNamespace(max_steps=8, timeout=300),
            execute=SimpleNamespace(recovery_attempts=3),
        ),
    )
    worker = SimpleNamespace(name="planner-1", type="pi", env={})
    identity = DecisionIdentity(
        execution_id="dec-1", project_epoch=0, generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
        knowledge_revision=1, planning_revision=1, event_seq=1, snapshot_sha256="x",
    )

    outcome = decide_module.run_decide_task(
        cfg, FakeClient(), object(), project, "graph", worker, identity=identity,
    )
    assert outcome == "success"
    assert len(committed) == 1
    abandoned_ids = [u["id"] for u in committed[0]["step_updates"]]
    # Healthy running worker s001 MUST NOT be abandoned; failing s002 & unclaimed s003 ARE allowed.
    assert "s001" not in abandoned_ids
    assert abandoned_ids == ["s002", "s003"]


def test_retry_cap_blocks_decide_noop_and_marks_stalled_steps_in_context(monkeypatch) -> None:
    from cairn.dispatcher.prompting import build_decision_context
    from cairn.dispatcher.protocol.client import ApiResult, DecisionIdentity
    from cairn.dispatcher.tasks import decide as decide_module

    project = ProjectDetail(
        project=ProjectMeta(id="proj_cap", title="Capped", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="target")],
        goals=[Goal(id="g001", description="Exploit target", status="active", created_at="2026-01-01T00:00:00Z")],
        steps=[
            Step(
                id="s001", from_=["origin"], description="Timed out 3x",
                goal_id="g001", priority=1, creator="planner", worker=None,
                failure_count=3, failure_reason="timeout", created_at="2026-01-01T00:00:00Z",
            ),
        ],
        hints=[],
    )

    # Prompting: retry-capped step goes under Stalled Steps; liveness stays quiet at 350s and shows at 900s.
    ctx_early = build_decision_context(project, graph_age_seconds=350)
    assert "# Stalled Steps (retry cap exhausted" in ctx_early
    assert "# Liveness:" not in ctx_early

    ctx_late = build_decision_context(project, graph_age_seconds=920)
    assert "# Liveness:" in ctx_late

    # Decide must REJECT empty {} noop when all remaining open steps are retry-capped (none running/dispatchable).
    class FakeClient:
        def heartbeat_decide(self, *a, **kw):
            return ApiResult(200)

        def release_decide(self, *a, **kw):
            return ApiResult(200)

    class FakeDriver:
        def prepare_session(self):
            return None

        def build_decide(self, worker, prompt, session):
            return SimpleNamespace(argv=["fake"], env={}, files={}, watch_dir=None)

        def extract_response_text(self, stdout, stderr):
            return stdout

    monkeypatch.setattr(decide_module, "get_driver", lambda *a, **kw: FakeDriver())
    monkeypatch.setattr(
        decide_module,
        "_invoke",
        lambda *a, **kw: ProcessResult(returncode=0, stdout='{"accepted": true, "data": {}}', stderr=""),
    )
    cfg = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="default", execution="container"),
        tasks=SimpleNamespace(
            decide=SimpleNamespace(max_steps=8, timeout=300),
            execute=SimpleNamespace(recovery_attempts=3),
        ),
    )
    worker = SimpleNamespace(name="planner-1", type="pi", env={})
    identity = DecisionIdentity(
        execution_id="dec-2", project_epoch=0, generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
        knowledge_revision=1, planning_revision=1, event_seq=1, snapshot_sha256="x",
    )
    outcome = decide_module.run_decide_task(
        cfg, FakeClient(), object(), project, "graph", worker, identity=identity,
    )
    assert outcome == "failed"


def test_execute_outer_timeout_salvages_session_via_readonly_wrapup(monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ApiResult, ExecuteIdentity
    from cairn.dispatcher.tasks import execute as execute_module

    project = ProjectDetail(
        project=ProjectMeta(id="proj_to", title="Timeout", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="10.10.10.20")],
        goals=[Goal(id="g001", description="Get root flag", status="active", created_at="2026-01-01T00:00:00Z")],
        steps=[
            Step(
                id="s010", from_=["origin"], description="Deep RCE exploitation",
                goal_id="g001", priority=1, creator="planner", worker="worker-1",
                created_at="2026-01-01T00:00:00Z",
            ),
        ],
        hints=[],
    )
    published_facts: list[str] = []
    finished_steps: list[str] = []
    released: list[str | None] = []
    exec_calls: list[list[str]] = []

    class FakeClient:
        def heartbeat_step(self, *a, **kw):
            return ApiResult(200)

        def publish_fact(self, project_id, step_id, description, *a, **kw):
            published_facts.append(description)
            return ApiResult(201, data=SimpleNamespace(id="f099"))

        def create_finding(self, *a, **kw):
            return ApiResult(201)

        def create_capability(self, *a, **kw):
            return ApiResult(201)

        def finish_step(self, project_id, step_id, fact_id, *a, **kw):
            finished_steps.append(f"{step_id}->{fact_id}")
            return ApiResult(200)

        def release_step(self, project_id, step_id, worker_name, identity, key, failure_reason=None):
            released.append(failure_reason)
            return ApiResult(200)

    class FakeProc:
        def __init__(self, res: ProcessResult):
            self._res = res

        def start(self):
            pass

        def communicate(self, timeout=None):
            return self._res

        def cancel(self, reason: str):
            pass

    class FakeManager:
        def ensure_running(self, pid):
            return "ctr-1"

        def write_text_file(self, *a, **kw):
            pass

        def build_exec_process(self, container, env, argv, **kw):
            exec_calls.append(list(argv))
            if len(exec_calls) == 1:
                # Main execute hits GNU timeout exit code 124 after 30 minutes of real work.
                return FakeProc(ProcessResult(returncode=124, stdout='{"type":"session","id":"sess-abc"}', stderr=""))
            # Wrap-up call synthesizes all confirmed work cleanly.
            return FakeProc(ProcessResult(
                returncode=0,
                stdout=json.dumps({
                    "accepted": True,
                    "data": {
                        "description": "Achieved RCE via Handlebars SSTI and opened SOCKS5 on :1080 before timeout",
                        "test_result": "supported",
                        "findings": [{
                            "kind": "security_vulnerability",
                            "title": "Handlebars SSTI RCE",
                            "severity": "critical",
                            "description": "RCE on campaign_message",
                            "data": {"endpoint": "/campaign"},
                        }],
                    },
                }),
                stderr="",
            ))

    class FakePiDriver:
        type_name = "pi"

        def prepare_session(self):
            return None

        def build_execute(self, worker, prompt, session):
            return SimpleNamespace(argv=["pi", "--execute"], env={}, files={}, watch_dir=None, session=session)

        def build_decide(self, worker, prompt, session):
            return SimpleNamespace(argv=["pi", "--session", session, "--tools", "read"], env={}, files={}, watch_dir=None)

        def extract_session(self, session, stdout, stderr):
            return "sess-abc"

        def extract_response_text(self, stdout, stderr):
            return stdout

    monkeypatch.setattr(execute_module, "get_driver", lambda *a, **kw: FakePiDriver())
    cfg = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="default", execution="container"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1800, recovery_attempts=3)),
    )
    worker = SimpleNamespace(name="worker-1", type="pi", env={})
    identity = ExecuteIdentity(
        execution_id="exec-1", project_epoch=0, generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )

    outcome = execute_module.run_execute_task(
        cfg, FakeClient(), FakeManager(), project, "graph", project.steps[0], worker, identity=identity,
    )
    assert outcome == "success"
    assert len(exec_calls) == 2
    assert "--tools" in exec_calls[1] and "read" in exec_calls[1]
    assert len(published_facts) == 1 and "SOCKS5" in published_facts[0]
    assert finished_steps == ["s010->f099"]
    assert released == []


def test_container_manager_passes_init_true_to_reap_zombies() -> None:
    from cairn.dispatcher.config import ContainerConfig

    captured: list[dict] = []

    class _WorkerContainer:
        def __init__(self) -> None:
            self.id = "cid-1"
            self.attrs = {
                "Mounts": [],
                "HostConfig": {"Binds": None, "Mounts": None, "Tmpfs": None},
                "Config": {"Env": ["CAIRN_PI_SESSION_MODE=container"], "Volumes": None},
                "State": {"Status": "running"},
            }

        def reload(self) -> None:
            return None

    class FakeContainers:
        def get(self, name):
            from docker.errors import NotFound
            raise NotFound("missing")

        def run(self, image, command, **kwargs):
            captured.append(kwargs)
            return _WorkerContainer()

    manager = ContainerManager.__new__(ContainerManager)
    manager._config = ContainerConfig(
        image="rabbit:test",
        name_prefix="test-",
        network_mode="host",
        completed_action="stop",
    )
    manager._client = SimpleNamespace(containers=FakeContainers())
    manager._ensure_running_locks = {}
    manager._ensure_running_locks_guard = threading.Lock()
    manager._container_owners = {}
    manager._container_owners_lock = threading.Lock()

    manager.ensure_running("proj_init")
    manager.create_startup_container()
    assert len(captured) == 2
    assert all(call.get("init") is True for call in captured)


def test_round4_output_parser_delimiter_completion_and_description_target_json() -> None:
    from cairn.dispatcher.output_parser import apply_closing_delimiters, required_closing_delimiters

    # Blocking #1A: earlier closed target JSON fence + trailing truncated Cairn envelope
    earlier_fence_then_truncated = (
        'Login worked:\n```json\n{"result": "ok", "message": "logged in"}\n```\n'
        '```json\n{"accepted": true, "data": {"description": "Dumped DB admin:secret123", '
        '"finding": {"title": "SQLi"}'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(earlier_fence_then_truncated)
    suffix_a = required_closing_delimiters(earlier_fence_then_truncated)
    assert suffix_a == "}}"
    recovered_a = extract_json_object(apply_closing_delimiters(earlier_fence_then_truncated, suffix_a))
    assert recovered_a["accepted"] is True
    assert recovered_a["data"]["description"] == "Dumped DB admin:secret123"

    # Blocking #1B: leading prose containing {id} + trailing truncated Cairn envelope
    prose_brace_then_truncated = (
        'Checked /users/{id} successfully.\n'
        '{"accepted": true, "data": {"description": "Confirmed IDOR on /users/2"'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(prose_brace_then_truncated)
    suffix_b = required_closing_delimiters(prose_brace_then_truncated)
    assert suffix_b == "}}"
    recovered_b = extract_json_object(apply_closing_delimiters(prose_brace_then_truncated, suffix_b))
    assert recovered_b == {"accepted": True, "data": {"description": "Confirmed IDOR on /users/2"}}

    # Blocking #2A: prose report with fenced target API JSON containing "description" must NOT hijack Fact
    prose_with_desc_target = (
        'I probed /api/products and got:\n'
        '```json\n{"id": 1, "description": "Red Widget"}\n```\n'
        'Then I found critical RCE in /api/eval and extracted root flag FLAG{secret_root}.'
    )
    with pytest.raises(ValueError, match="no JSON object found"):
        extract_json_object(prose_with_desc_target)

    # Blocking #2B: fenced target JSON with "description" + trailing unfenced {"data": ..., "accepted": true}
    data_first_envelope = (
        'Target API error:\n'
        '```json\n{"error": "404", "description": "Item not found"}\n```\n'
        '{"data": {"description": "Confirmed RCE and FLAG{real}"}, "accepted": true}'
    )
    parsed_df = extract_json_object(data_first_envelope)
    assert parsed_df["accepted"] is True
    assert "FLAG{real}" in parsed_df["data"]["description"]

    # Sole fenced {"description": "..."} without surrounding prose still works
    sole_desc = '```json\n{"description": "Port 80 open"}\n```'
    assert extract_json_object(sole_desc) == {"description": "Port 80 open"}


def test_round4_timeout_salvage_rejects_tooluse_narration_handles_137_and_heartbeats_first(monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ApiResult, ExecuteIdentity
    from cairn.dispatcher.runtime.cancellation import TaskCancellation
    from cairn.dispatcher.tasks import execute as execute_module
    from cairn.dispatcher.workers.adapters.pi import PiDriver

    project = ProjectDetail(
        project=ProjectMeta(id="proj_to2", title="Timeout2", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="10.10.10.21")],
        goals=[Goal(id="g001", description="Get root flag", status="active", created_at="2026-01-01T00:00:00Z")],
        steps=[
            Step(
                id="s011", from_=["origin"], description="Deep exploitation",
                goal_id="g001", priority=1, creator="planner", worker="worker-1",
                created_at="2026-01-01T00:00:00Z",
            ),
        ],
        hints=[],
    )

    tooluse_jsonl = (
        '{"type":"session","id":"sess-tooluse"}\n'
        '{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse",'
        '"content":[{"type":"text","text":"Let me now test the extracted admin credentials against SSH on port 2222."}]}}\n'
    )

    # Case 1: GNU timeout -k SIGKILL (rc=137 after step_timeout elapsed), wrap-up fails,
    # and stdout only has stopReason=="toolUse" narration -> MUST fail with failure_reason="timeout"
    # rather than concluding with useless pre-tool narration.
    heartbeats = [0]
    released_reasons: list[str | None] = []
    published: list[str] = []

    class FakeClient1:
        def heartbeat_step(self, *a, **kw):
            heartbeats[0] += 1
            return ApiResult(200)

        def publish_fact(self, *a, **kw):
            published.append("should-not-publish")
            return ApiResult(201, data=SimpleNamespace(id="f001"))

        def finish_step(self, *a, **kw):
            return ApiResult(200)

        def release_step(self, project_id, step_id, worker_name, identity, key, failure_reason=None):
            released_reasons.append(failure_reason)
            return ApiResult(200)

    class FakeProc:
        def __init__(self, res: ProcessResult):
            self._res = res

        def start(self):
            pass

        def communicate(self, timeout=None):
            return self._res

        def cancel(self, reason: str):
            pass

    call_count = [0]

    class FakeManager1:
        def ensure_running(self, pid):
            return "ctr-1"

        def write_text_file(self, *a, **kw):
            pass

        def build_exec_process(self, container, env, argv, **kw):
            call_count[0] += 1
            if call_count[0] == 1:
                return FakeProc(ProcessResult(returncode=137, stdout=tooluse_jsonl, stderr=""))
            # Wrap-up fails transiently
            return FakeProc(ProcessResult(returncode=1, stdout="", stderr="503"))

    fake_times = iter([100.0, 2000.0, 2000.0, 2001.0])
    monkeypatch.setattr(execute_module.time, "perf_counter", lambda: next(fake_times))
    monkeypatch.setattr(execute_module, "get_driver", lambda *a, **kw: PiDriver(local=False))
    cfg = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="default", execution="container"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1800, recovery_attempts=3)),
    )
    worker = SimpleNamespace(
        name="worker-1",
        type="pi",
        env={
            "PI_MODEL": "test",
            "PI_BASE_URL": "https://api.example.test/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
        },
    )
    identity = ExecuteIdentity(
        execution_id="exec-2", project_epoch=0, generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    outcome = execute_module.run_execute_task(
        cfg, FakeClient1(), FakeManager1(), project, "graph", project.steps[0], worker,
        TaskCancellation(), identity=identity,
    )
    assert outcome == "failed"
    assert heartbeats[0] == 1  # Proactive heartbeat fired before wrap-up
    assert call_count[0] == 2  # rc=137 at >= 1800s entered timeout salvage
    assert published == []  # toolUse pre-tool narration was NOT published as a Fact
    assert released_reasons == ["timeout"]

    # Case 2: Proactive heartbeat returns 409 (step was abandoned right before timeout)
    # -> wrap-up subprocess MUST NOT even be spawned!
    spawned = [0]

    class FakeClient409(FakeClient1):
        def heartbeat_step(self, *a, **kw):
            return ApiResult(409)

    class FakeManager2(FakeManager1):
        def build_exec_process(self, container, env, argv, **kw):
            spawned[0] += 1
            return FakeProc(ProcessResult(returncode=124, stdout=tooluse_jsonl, stderr=""))

    fake_times2 = iter([100.0, 1950.0, 1950.0, 1951.0])
    monkeypatch.setattr(execute_module.time, "perf_counter", lambda: next(fake_times2))
    cancel2 = TaskCancellation()
    outcome2 = execute_module.run_execute_task(
        cfg, FakeClient409(), FakeManager2(), project, "graph", project.steps[0], worker,
        cancel2, identity=identity,
    )
    assert outcome2 == "failed"
    assert cancel2.is_cancelled is True
    assert spawned[0] == 1  # Wrap-up was skipped immediately after 409 heartbeat!


def test_round4_decision_context_honors_custom_recovery_attempts() -> None:
    from cairn.dispatcher.prompting import build_decision_context

    project = ProjectDetail(
        project=ProjectMeta(id="proj_ra", title="RA", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="target")],
        goals=[Goal(id="g001", description="Goal", status="active", created_at="2026-01-01T00:00:00Z")],
        steps=[
            Step(
                id="s001", from_=["origin"], description="Failed twice",
                goal_id="g001", priority=1, creator="planner", worker=None,
                failure_count=2, failure_reason="timeout", created_at="2026-01-01T00:00:00Z",
            ),
            Step(
                id="s002", from_=["origin"], description="Failed three times",
                goal_id="g001", priority=1, creator="planner", worker=None,
                failure_count=3, failure_reason="timeout", created_at="2026-01-01T00:00:01Z",
            ),
        ],
        hints=[],
    )
    # With recovery_attempts=2, both s001 and s002 are stalled
    ctx2 = build_decision_context(project, recovery_attempts=2)
    assert "# Open Steps (unclaimed" not in ctx2
    assert "# Stalled Steps (retry cap exhausted" in ctx2
    assert "s001" in ctx2 and "s002" in ctx2

    # With recovery_attempts=5, neither s001 nor s002 is stalled
    ctx5 = build_decision_context(project, recovery_attempts=5)
    assert "# Open Steps (unclaimed" in ctx5
    assert "# Stalled Steps" not in ctx5


def test_round5_output_parser_span_aware_nested_accepted_placeholder_and_data_first_recovery() -> None:
    from cairn.dispatcher.output_parser import apply_closing_delimiters, required_closing_delimiters

    # 1A: Nested {"accepted": false} inside valid {"data": ..., "accepted": true} must return OUTER dict.
    nested_accepted = (
        'Done testing the target.\n'
        '{\n'
        '  "data": {\n'
        '    "description": "API response captured",\n'
        '    "acquired": {"accepted": false, "reason": "denied"}\n'
        '  },\n'
        '  "accepted": true\n'
        '}'
    )
    parsed_1a = extract_json_object(nested_accepted)
    assert parsed_1a["accepted"] is True
    assert parsed_1a["data"]["description"] == "API response captured"

    # 1B: Earlier target API {"accepted": false} in prose before valid {"data": ..., "accepted": true}.
    earlier_target = (
        'POST /api/orders returned {"accepted": false, "error": "unauthorized"}.\n'
        '{"data": {"description": "POST /api/orders rejected unauthenticated order", '
        '"test_result": "not_observed"}, "accepted": true}'
    )
    parsed_1b = extract_json_object(earlier_target)
    assert parsed_1b["accepted"] is True
    assert parsed_1b["data"]["test_result"] == "not_observed"

    # 1C: Earlier prose snippet with broken {"accepted": ... before valid fenced Decide JSON.
    prose_snippet_before_fence = (
        'Previous step had malformed output starting with {"accepted": true, "data": ...\n'
        'Here are the next steps:\n'
        '```json\n'
        '{"steps": [{"from": ["f1"], "description": "retry probe"}]}\n'
        '```'
    )
    parsed_1c = extract_json_object(prose_snippet_before_fence)
    assert parsed_1c["steps"][0]["description"] == "retry probe"

    # 2A: Leading prose with {id} + truncated {"data": ..., "accepted": true recovers cleanly.
    prose_id_data_first = (
        'Checked /users/{id} successfully.\n'
        '{"data": {"description": "Confirmed IDOR on /users/2"}, "accepted": true'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(prose_id_data_first)
    suf_2a = required_closing_delimiters(prose_id_data_first)
    assert suf_2a == "}"
    rec_2a = extract_json_object(apply_closing_delimiters(prose_id_data_first, suf_2a))
    assert rec_2a == {"data": {"description": "Confirmed IDOR on /users/2"}, "accepted": True}

    # 2B: Non-truncated output starting with a {target} placeholder before valid envelope.
    leading_placeholder = (
        '{target}/api/login returned 200.\n'
        '{"accepted": true, "data": {"description": "Found SQLi"}}'
    )
    assert extract_json_object(leading_placeholder)["data"]["description"] == "Found SQLi"

    # 2C: Earlier closed fence + trailing unfenced truncated {"data": ..., "accepted": true recovers cleanly.
    fence_then_data_first_trunc = (
        'Response:\n```json\n{"result": "ok"}\n```\n'
        '{"data": {"description": "Confirmed IDOR"}, "accepted": true'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(fence_then_data_first_trunc)
    suf_2c = required_closing_delimiters(fence_then_data_first_trunc)
    assert suf_2c == "}"
    rec_2c = extract_json_object(apply_closing_delimiters(fence_then_data_first_trunc, suf_2c))
    assert rec_2c == {"data": {"description": "Confirmed IDOR"}, "accepted": True}


def test_round6_output_parser_unified_region_analyzer_all_blocking_cases() -> None:
    from cairn.dispatcher.output_parser import apply_closing_delimiters, required_closing_delimiters

    # Blocking #1 (1..4): Damaged outer envelope with nested {"accepted": false} MUST raise, never return {"accepted": False}.
    for damaged in (
        '```json\n{"accepted": true, "data": {"description": "tested", "api_resp": {"accepted": false}, "findings": [{"title": "Auth Bypass',
        'Done testing the target.\n{\n  "data": {\n    "description": "API response captured",\n    "acquired": {"accepted": false, "reason": "denied"}',
        '```json\n{"result": "ok"}\n```\n{"accepted": true, "data": {"description": "tested", "api_resp": {"accepted": false}',
        'Result:\n{"accepted": true, "data": {"description": "said "hi"", "api_resp": {"accepted": false}, "findings": [{"title": "RCE", "description": "rce"}]}}',
    ):
        with pytest.raises(ValueError, match="invalid JSON response"):
            extract_json_object(damaged)

    # Blocking #2: Inner {"data": ...} inside truncated outer envelope must NOT hijack delimiter repair.
    nested_data_trunc = (
        'Result:\n'
        '{"accepted": true, "data": {"description": "Extracted admin:SuperSecret123", '
        '"finding": {"data": {"endpoint": "/api"}, "title": "SQLi", "description": "SQLi on /api"'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(nested_data_trunc)
    suffix = required_closing_delimiters(nested_data_trunc)
    assert suffix == "}}}"
    recovered = extract_json_object(apply_closing_delimiters(nested_data_trunc, suffix))
    assert recovered["accepted"] is True
    assert recovered["data"]["description"] == "Extracted admin:SuperSecret123"
    assert recovered["data"]["finding"]["title"] == "SQLi"

    # Blocking #3: Multi-object single fenced block must parse all objects and select Cairn envelope.
    multi_obj_fence = (
        '```json\n'
        '{"result": "ok"}\n'
        '{"accepted": true, "data": {"description": "SQLi found", "findings": [{"title": "SQLi", "severity": "high", "description": "sqli"}]}}\n'
        '```'
    )
    parsed_multi = extract_json_object(multi_obj_fence)
    assert parsed_multi["accepted"] is True
    assert parsed_multi["data"]["description"] == "SQLi found"
    assert len(parsed_multi["data"]["findings"]) == 1

    # Blocking #4 (1 & 2): Trailing prose footnote quoting target {"accepted": false} must NOT override valid full envelope.
    fenced_plus_footnote = (
        '```json\n'
        '{"accepted": true, "data": {"description": "Bypassed auth"}}\n'
        '```\n'
        'Note: unauthenticated baseline returned {"accepted": false}.'
    )
    bare_plus_footnote = (
        '{"accepted": true, "data": {"description": "Bypassed auth"}}\n'
        'Note: unauthenticated baseline returned {"accepted": false}.'
    )
    for sample in (fenced_plus_footnote, bare_plus_footnote):
        parsed = extract_json_object(sample)
        assert parsed["accepted"] is True
        assert parsed["data"]["description"] == "Bypassed auth"

    # Standalone explicit rejection with no full accepted envelope still parses as rejection.
    explicit_reject = 'Cannot proceed.\n{"accepted": false, "reason": "out of scope"}'
    assert extract_json_object(explicit_reject) == {"accepted": False, "reason": "out of scope"}


def test_round7_output_parser_damaged_strings_trailing_footnotes_and_prose_punctuation() -> None:
    from cairn.dispatcher.output_parser import apply_closing_delimiters, required_closing_delimiters

    # Blocking #1 (1..6): Damaged outer envelope quoting {"accepted": false} or example full envelope inside a string MUST raise.
    for damaged in (
        '```json\n{"accepted": true, "data": {"description": "Ran curl -H "Cookie: a=1" and API returned {"accepted": false} on POST", "findings": [{"title": "SQLi", "severity": "critical", "description": "Dumped users"}]}}',
        'Done testing:\n{"accepted": true, "data": {"description": "Ran curl -H "Cookie: a=1" and API returned {"accepted": false} on POST", "findings": [{"title": "SQLi", "severity": "critical", "description": "Dumped users"}]}}',
        '```json\n{"result": "ok"}\n{"accepted": true, "data": {"description": "Ran curl -H "Cookie: a=1" and API returned {"accepted": false} on POST"}}\n```',
        'Report:\n{"data": {"description": "Ran curl -H "X: 1" and API returned {"accepted": false}"}, "accepted": true}',
        'Report:\n{"accepted": true, "data": {"description": "Found RCE" "note": "baseline returned {"accepted": false} before bypass"}}',
        'Result:\n{"accepted": true, "data": {"description": "Ran curl -H "X: 1" and docs showed {"accepted": true, "data": {"description": "example"}} then found RCE root:hunter2"}}',
    ):
        with pytest.raises(ValueError, match="invalid JSON response"):
            extract_json_object(damaged)

    # Blocking #2: Truncated outer envelope followed by prose footnote quoting {"accepted": false} MUST raise.
    trunc_then_footnote = (
        'Result:\n'
        '{"accepted": true, "data": {"description": "Found critical SQLi and dumped admin:Pass123"\n'
        'Note: unauthenticated baseline returned {"accepted": false}.'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(trunc_then_footnote)

    # Blocking #3 (1 & 2): Earlier malformed prose snippet followed by prose comma/label + valid final envelope MUST succeed.
    prose_comma_valid = (
        'Previous attempt produced malformed {"accepted": true, "data":\n'
        'So, {"accepted": true, "data": {"description": "Confirmed SQLi on /login"}}'
    )
    assert extract_json_object(prose_comma_valid)["data"]["description"] == "Confirmed SQLi on /login"

    prose_label_valid = (
        'Previous attempt produced malformed {"accepted": true, "data":\n'
        'Here is the corrected "output":\n'
        '{"accepted": true, "data": {"description": "Confirmed SQLi on /login"}}'
    )
    assert extract_json_object(prose_label_valid)["data"]["description"] == "Confirmed SQLi on /login"

    # Blocking #3 (3): Earlier malformed prose snippet followed by prose comma + truncated final envelope recovers cleanly.
    prose_comma_trunc = (
        'Previous attempt produced malformed {"accepted": true, "data":\n'
        'So, {"accepted": true, "data": {"description": "Confirmed SQLi on /login"'
    )
    suf = required_closing_delimiters(prose_comma_trunc)
    assert suf == "}}"
    recovered = extract_json_object(apply_closing_delimiters(prose_comma_trunc, suf))
    assert recovered == {"accepted": True, "data": {"description": "Confirmed SQLi on /login"}}

    # Companion hardening: bare truncated outer envelope with orphan trailing closing fence recovers cleanly.
    orphan_fence = '{"accepted": true, "data": {"description": "ok"\n```'
    assert required_closing_delimiters(orphan_fence) == "}}"
    assert extract_json_object(apply_closing_delimiters(orphan_fence, "}}")) == {
        "accepted": True, "data": {"description": "ok"},
    }


def test_round8_output_parser_sequential_fences_and_lexical_nesting() -> None:
    from cairn.dispatcher.output_parser import apply_closing_delimiters, required_closing_delimiters

    # Blocking #1 (1..4): Damaged/truncated outer envelope quoting example full envelope or literal newline MUST raise.
    for damaged in (
        'Here is my analysis:\n{\n  "accepted": true,\n  "data": {\n'
        '    "description": "The instructions showed "{"accepted": true, "data": {"description": "fake example"}}"\n'
        '    as the schema, and my real finding is SQLi at /login with admin creds"\n  }\n}',
        'Here is my analysis:\n{"accepted": true, "data": {"description": "Prompt says "{"accepted": true, "data": {"description": "fake example"}}" and my real finding is RCE',
        'Result:\n{"accepted": true, "data": {"description": "Saw example:\n{"accepted": true, "data": {"description": "fake"}}\nReal finding: SQLi root creds"}}',
        'Result:\n{\n  "accepted": true,\n  "data": {\n'
        '    "description": "Ran curl -H "Cookie: a=1" and docs showed {"accepted": true, "data": {"description": "example"}}\n'
        '    then found RCE root:hunter2"\n  }\n}',
    ):
        with pytest.raises(ValueError, match="invalid JSON response"):
            extract_json_object(damaged)

    # Blocking #2 (1..4 & 6): Earlier malformed prose snippets MUST NOT reject valid final envelope.
    for valid_after_prose in (
        'Earlier draft {"accepted": true, "data": ... was wrong, {"accepted": true, "data": {"description": "Real valid finding"}}',
        'Ignore malformed {"accepted": true, "data": ...},\n{"accepted": true, "data": {"description": "Real valid finding"}}',
        'Draft: {"accepted": true, "data": ...\n"result":\n{"accepted": true, "data": {"description": "Real valid finding"}}',
        'Oops {"accepted": true, "data": broken -> fixed: {"accepted": true, "data": {"description": "Real valid finding"}}',
        'Note: broken {"accepted": true, "data": ...\nReal output:\n{"accepted": true, "data": {"description": "Real valid finding"}} (fixed missing })',
    ):
        parsed = extract_json_object(valid_after_prose)
        assert parsed["accepted"] is True
        assert parsed["data"]["description"] == "Real valid finding"

    # Blocking #2 (5): Earlier malformed prose snippet + truncated final envelope recovers cleanly.
    prose_then_trunc = (
        'Earlier draft {"accepted": true, "data": ... was wrong,\n'
        '{"accepted": true, "data": {"description": "Real finding"'
    )
    assert required_closing_delimiters(prose_then_trunc) == "}}"
    assert extract_json_object(apply_closing_delimiters(prose_then_trunc, "}}")) == {
        "accepted": True, "data": {"description": "Real finding"},
    }

    # Blocking #3 (1): ```bash block + prose unmatched quote + truncated ```json recovers cleanly.
    bash_then_trunc = (
        'Ran:\n```bash\ncurl -s http://target/api\n```\n'
        'Note: target header had "unmatched\n'
        '```json\n{"accepted": true, "data": {"description": "Found SQLi"\n```'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(bash_then_trunc)
    assert required_closing_delimiters(bash_then_trunc) == "}}"
    assert extract_json_object(apply_closing_delimiters(bash_then_trunc, "}}")) == {
        "accepted": True, "data": {"description": "Found SQLi"},
    }

    # Blocking #3 (2): ```bash block + unlabeled fence with truncated unwrapped Decide payload.
    bash_then_unlabeled = (
        'Ran:\n```bash\necho ok\n```\nFinal:\n```\n'
        '{"steps": [{"from": ["origin"], "description": "next"}]\n```'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(bash_then_unlabeled)
    assert required_closing_delimiters(bash_then_unlabeled) == "}"
    assert extract_json_object(apply_closing_delimiters(bash_then_unlabeled, "}")) == {
        "steps": [{"from": ["origin"], "description": "next"}],
    }

    # Blocking #3 (3): Valid ```json final envelope followed by ```bash curl snippet containing broken JSON.
    json_then_bash = (
        '```json\n{"accepted": true, "data": {"description": "Found SQLi"}}\n```\n'
        'Repro:\n```bash\ncurl -X POST http://t -d \'{"accepted": true, "data": ...\n```'
    )
    assert extract_json_object(json_then_bash) == {
        "accepted": True, "data": {"description": "Found SQLi"},
    }

    # Blocking #3 (4): Two JSON fences where last fence is truncated unwrapped Decide must NOT return stale Fence 1.
    stale_then_trunc_decide = (
        'Old:\n```json\n{"steps": [{"from": ["origin"], "description": "old"}]}\n```\n'
        'New:\n```json\n{"steps": [{"from": ["origin"], "description": "new"}]\n```'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(stale_then_trunc_decide)


def test_round9_output_parser_backslash_info_fences_unclosed_decide_and_non_dict_workers(
    api_client: TestClient, tmp_path: Path, monkeypatch,
) -> None:
    from cairn.dispatcher.output_parser import apply_closing_delimiters, required_closing_delimiters

    # Blocking #1A: Unescaped Windows path backslash / regex / trailing comma / missing comma after number
    # with nested full {"accepted": true, "data": ...} MUST raise instead of silently stealing inner object.
    for damaged in (
        'Done testing:\n{\n  "accepted": true,\n  "data": {\n'
        '    "description": "Read C:\\inetpub\\wwwroot\\web.config and hit /api/submit",\n'
        '    "target_response": {"accepted": true, "data": {"message": "Request queued"}},\n'
        '    "findings": [{"title": "LFI web.config", "severity": "critical", "description": "Dumped SA creds"}]\n  }\n}',
        'Result:\n{\n  "accepted": true,\n  "data": {\n'
        '    "description": "Used regex \\d+ and docs showed {"accepted": true, "data": {"description": "example"}} then got RCE",\n'
        '    "findings": [{"title": "RCE", "severity": "critical", "description": "Root shell"}]\n  }\n}',
        'Result:\n{\n  "accepted": true,\n  "data": {\n'
        '    "meta": {"a": 1,},\n'
        '    "target_response": {"accepted": true, "data": {"message": "Request queued"}}\n  }\n}',
        'Result:\n{\n  "accepted": true,\n  "data": {\n'
        '    "status": 200\n    "target_response": {"accepted": true, "data": {"message": "Request queued"}}\n  }\n}',
    ):
        with pytest.raises(ValueError, match="invalid JSON response"):
            extract_json_object(damaged)

    # Blocking #1B: Earlier broken draft with raw newline + valid final envelope + trailing prose balanced JSON MUST succeed.
    draft_valid_trailing_prose_json = (
        'First draft had raw newline: {"accepted": true, "data": {"description": "line1\nline2"\n'
        'Final answer:\n'
        '{"accepted": true, "data": {"description": "Real finding"}}\n'
        'Target returned {"status": "ok"} earlier.'
    )
    assert extract_json_object(draft_valid_trailing_prose_json) == {
        "accepted": True, "data": {"description": "Real finding"},
    }

    # Blocking #2: CommonMark info string with spaces & 4-backtick fences must mask cleanly and never corrupt recovery.
    json_then_info_bash = (
        '```json\n{"accepted": true, "data": {"description": "Found SQLi"}}\n```\n'
        '```bash # repro\ncurl -X POST http://t -d \'{"accepted": true, "data": ...\n```'
    )
    assert extract_json_object(json_then_info_bash) == {
        "accepted": True, "data": {"description": "Found SQLi"},
    }
    json_then_4tick_bash = (
        '```json\n{"accepted": true, "data": {"description": "Found SQLi"}}\n```\n'
        '````bash\ncurl -X POST http://t -d \'{"accepted": true, "data": ...\n````'
    )
    assert extract_json_object(json_then_4tick_bash) == {
        "accepted": True, "data": {"description": "Found SQLi"},
    }
    info_bash_then_trunc_json = (
        '```bash # step 1\ncurl -s http://target/api\n```\n'
        'Note: target header had "unmatched\n'
        '```json\n{"accepted": true, "data": {"description": "Found SQLi"\n```'
    )
    assert required_closing_delimiters(info_bash_then_trunc_json) == "}}"
    assert extract_json_object(apply_closing_delimiters(info_bash_then_trunc_json, "}}")) == {
        "accepted": True, "data": {"description": "Found SQLi"},
    }

    # Blocking #3: Earlier closed Decide fence + trailing UNCLOSED truncated Decide fence MUST raise, never return stale Fence 1.
    unclosed_trailing_decide = (
        'Old:\n```json\n{"steps": [{"from": ["origin"], "description": "old"}]}\n```\n'
        'New:\n```json\n{"steps": [{"from": ["f001"], "description": "new"}]'
    )
    with pytest.raises(ValueError, match="invalid JSON response"):
        extract_json_object(unclosed_trailing_decide)
    assert required_closing_delimiters(unclosed_trailing_decide) == "}"

    # Blocking #4: Non-dict workers entry in raw YAML returns 422 / {ok: false}, NEVER HTTP 500 AttributeError.
    cfg_path = tmp_path / "dispatch.yaml"
    cfg_path.write_text(
        "server: http://127.0.0.1:8000\nworkers:\n  - name: w1\n    type: pi\n    env:\n      PI_API_KEY: sk-real\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CAIRN_DISPATCH_CONFIG", str(cfg_path))
    incomplete_yaml = "server: http://127.0.0.1:8000\nworkers:\n  - name: w1\n    type: pi\n  - \n"
    put_resp = api_client.put("/api/workers/config", json={"config": incomplete_yaml})
    assert put_resp.status_code == 422
    test_resp = api_client.post("/api/workers/config/test", json={"config": incomplete_yaml})
    assert test_resp.status_code == 200
    assert test_resp.json()["ok"] is False


def test_round10_no_server_env_exfiltration_and_no_500_on_malformed_yaml_or_commit(
    api_client: TestClient, tmp_path: Path, monkeypatch,
) -> None:
    import os

    sentinel_secret = os.environ["CAIRN_INTERNAL_TOKEN"]
    monkeypatch.setenv("PI_API_KEY", "sk-ENV-EXFIL-77777")
    cfg_path = tmp_path / "dispatch.yaml"
    cfg_path.write_text(
        "server: http://127.0.0.1:8000\n"
        "runtime:\n  execution: container\n  interval: 2\n  max_workers: 4\n  max_running_projects: 1\n"
        "  max_project_workers: 4\n  prompt_group: default\n"
        "container:\n  image: rabbit:latest\n  name_prefix: test-\n  network_mode: host\n  completed_action: stop\n"
        "tasks:\n  decide:\n    timeout: 300\n    max_steps: 4\n  execute:\n    timeout: 1800\n"
        "workers:\n  - name: w1\n    type: pi\n    enabled: true\n    task_types: [decide, execute]\n"
        "    max_running: 1\n    priority: 0\n    env:\n      PI_MODEL: gpt-4o\n"
        "      PI_BASE_URL: https://api.example.test/v1\n      PI_API_KEY: '${PI_API_KEY}'\n"
        "      PI_PROVIDER_API: openai-completions\n      PI_MODEL_CONTEXT_WINDOW: '${PI_CTX_WIN}'\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CAIRN_DISPATCH_CONFIG", str(cfg_path))

    # Blocking #1A: ${CAIRN_INTERNAL_TOKEN} in worker name MUST NOT expand server env
    probe1 = api_client.post("/api/workers/config/test", json={
        "worker": {
            "name": "${CAIRN_INTERNAL_TOKEN}",
            "type": "pi",
            "task_types": ["decide"],
            "max_running": 1,
            "priority": 0,
            "env": {"PI_MODEL_CONTEXT_WINDOW": "${PI_CTX_WIN}"},
        },
    })
    assert probe1.status_code == 200
    assert sentinel_secret not in probe1.text
    assert probe1.json()["worker_name"] == "${CAIRN_INTERNAL_TOKEN}"

    # Blocking #1B: ${CAIRN_INTERNAL_TOKEN} in MOCK_DECIDE error MUST NOT expand server env
    probe2 = api_client.post("/api/workers/config/test", json={
        "worker": {
            "name": "probe",
            "type": "mock",
            "task_types": ["decide"],
            "max_running": 1,
            "priority": 0,
            "env": {"MOCK_DECIDE": '{"delay":[0,1],"outcomes":{"${CAIRN_INTERNAL_TOKEN}":1.0}}'},
        },
    })
    assert probe2.status_code == 200
    assert probe2.json()["ok"] is False
    assert sentinel_secret not in probe2.text

    # Blocking #1C: PUT /api/workers/config 422 MUST NOT expand ${PI_API_KEY} from os.environ
    bad_put = api_client.put("/api/workers/config", json={
        "workers": [{
            "name": "${PI_API_KEY}",
            "type": "pi",
            "task_types": ["decide"],
            "max_running": 1,
            "priority": 0,
            "env": {"PI_MODEL_CONTEXT_WINDOW": "not-an-int"},
        }],
    })
    assert bad_put.status_code == 422
    assert "sk-ENV-EXFIL-77777" not in bad_put.text

    # Blocking #2A: Unhashable worker name or task_types entry in raw YAML returns 422 / {ok: false}, NOT 500
    for bad_yaml in (
        "server: http://127.0.0.1:8000\nworkers:\n  - name: [a, b]\n    type: pi\n",
        "server: http://127.0.0.1:8000\nworkers:\n  - name: w1\n    type: pi\n    task_types: [{a: 1}]\n",
        "server: http://127.0.0.1:8000\nworkers:\n  - name: w1\n    type: pi\n    task_types: 123\n",
    ):
        assert api_client.put("/api/workers/config", json={"config": bad_yaml}).status_code == 422
        r_test = api_client.post("/api/workers/config/test", json={"config": bad_yaml})
        assert r_test.status_code == 200 and r_test.json()["ok"] is False

    # Blocking #2B: Malformed non-string IDs in /decide/commit return 422, NEVER 500
    pid = _make_project(api_client)["project"]["id"]
    for bad_commit in (
        {"worker": "planner", "steps": [{"from": [["origin"]], "description": "step2"}]},
        {"worker": "planner", "steps": [{"from": ["origin"], "description": "step2", "goal_id": ["g001"]}]},
        {"worker": "planner", "step_updates": [{"id": {"bad": 1}, "action": "abandon"}]},
        {"worker": "planner", "sub_goals": [{"action": "delete", "id": ["g001"]}]},
        {"worker": "planner", "sub_goals": [{"action": "create", "description": "sub", "parent_goal_id": ["g001"]}]},
    ):
        resp = api_client.post(f"/projects/{pid}/decide/commit", json=bad_commit)
        assert resp.status_code == 422, f"expected 422 for {bad_commit}, got {resp.status_code}: {resp.text}"


def test_round11_config_non_string_keys_nan_mock_unexpanded_pi_int_and_tooluse_rc0(
    api_client: TestClient, tmp_path: Path, monkeypatch,
) -> None:
    from cairn.dispatcher.config import WorkerConfig
    from cairn.dispatcher.tasks import execute as execute_module

    cfg_path = tmp_path / "dispatch.yaml"
    cfg_path.write_text(
        "server: http://127.0.0.1:8000\n"
        "runtime:\n  execution: container\n  interval: 2\n  max_workers: 4\n  max_running_projects: 1\n"
        "  max_project_workers: 4\n  prompt_group: default\n"
        "container:\n  image: rabbit:latest\n  name_prefix: test-\n  network_mode: host\n  completed_action: stop\n"
        "tasks:\n  decide:\n    timeout: 300\n    max_steps: 4\n  execute:\n    timeout: 1800\n"
        "workers:\n  - name: w1\n    type: pi\n    enabled: true\n    task_types: [decide, execute]\n"
        "    max_running: 1\n    priority: 0\n    env:\n      PI_MODEL: gpt-4o\n"
        "      PI_BASE_URL: https://api.example.test/v1\n      PI_API_KEY: sk-x\n"
        "      PI_PROVIDER_API: openai-completions\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CAIRN_DISPATCH_CONFIG", str(cfg_path))

    # Blocking #1: Non-string YAML keys in tasks.execute return 422 / {ok: false}, NEVER HTTP 500
    bad_exec_yaml = (
        "server: http://127.0.0.1:8000\n"
        "runtime:\n  execution: container\n  interval: 2\n  max_workers: 4\n  max_running_projects: 1\n"
        "  max_project_workers: 4\n  prompt_group: default\n"
        "container:\n  image: rabbit:latest\n  name_prefix: test-\n  network_mode: host\n  completed_action: stop\n"
        "tasks:\n  decide:\n    timeout: 300\n  execute:\n    timeout: 60\n    1: 2\n    foo: 3\n"
        "workers:\n  - name: w1\n    type: mock\n    task_types: [decide]\n    max_running: 1\n    priority: 0\n"
    )
    assert api_client.put("/api/workers/config", json={"config": bad_exec_yaml}).status_code == 422
    t1 = api_client.post("/api/workers/config/test", json={"config": bad_exec_yaml})
    assert t1.status_code == 200 and t1.json()["ok"] is False

    # Blocking #2: NaN / Infinity in MOCK_DECIDE delay or probability returns 422 / {ok: false}, NEVER HTTP 500
    for bad_mock_env in (
        '{"delay":[0,1],"outcomes":{"steps":"NaN"}}',
        '{"delay":[0,1],"outcomes":{"steps":"sNaN"}}',
        '{"delay":["NaN",1],"outcomes":{"steps":1.0}}',
        '{"delay":[0,"Infinity"],"outcomes":{"steps":1.0}}',
    ):
        t_mock = api_client.post("/api/workers/config/test", json={
            "worker": {
                "name": "m1",
                "type": "mock",
                "task_types": ["decide"],
                "max_running": 1,
                "priority": 0,
                "env": {"MOCK_DECIDE": bad_mock_env},
            }
        })
        assert t_mock.status_code == 200 and t_mock.json()["ok"] is False

    # Blocking #3: Unexpanded optional ${VAR} int placeholder in PiDriver._models_json falls back cleanly without crashing
    worker_cfg = WorkerConfig(
        name="pi-placeholder",
        type="pi",
        task_types=["execute"],
        max_running=1,
        priority=0,
        env={
            "PI_MODEL": "gpt-4o",
            "PI_BASE_URL": "https://api.example.test/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
            "PI_MODEL_CONTEXT_WINDOW": "${UNSET_CTX_WIN}",
            "PI_MODEL_MAX_TOKENS": "${UNSET_MAX_TOK}",
        },
    )
    models_doc = json.loads(PiDriver._models_json(worker_cfg))
    model_entry = models_doc["providers"]["cairn"]["models"][0]
    assert "contextWindow" not in model_entry
    assert "maxTokens" not in model_entry

    # Blocking #4: Normal returncode==0 exit on stopReason=="toolUse" MUST NOT conclude Step as raw narrative Fact
    tooluse_stdout = (
        '{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse",'
        '"content":[{"type":"text","text":"Let me now scan /admin and test SQL injection payloads against the login endpoint."}]}}\n'
    )
    pi_driver = PiDriver(local=False)
    answer = pi_driver.extract_response_text(tooluse_stdout, "")
    with pytest.raises(ValueError):
        execute_module._parse_or_recover_execute_answer(
            pi_driver,
            object(),
            "ctr-1",
            worker_cfg,
            {},
            None,
            SimpleNamespace(session=None),
            ProcessResult(returncode=0, stdout=tooluse_stdout, stderr=""),
            answer,
            lambda: None,
            None,
            "proj_1",
            "s001",
        )


def test_pi_large_prompt_delivered_via_stdin_without_argv_bloat(tmp_path: Path):
    """Prompts exceeding Linux MAX_ARG_STRLEN (128 KiB) must never be passed on argv."""
    import sys

    from cairn.dispatcher.config import WorkerConfig
    from cairn.dispatcher.runtime.local_process import LocalProcess
    from cairn.dispatcher.workers.adapters.pi import PiDriver

    large_prompt = "X" * 200_000  # > 131,072 bytes Linux MAX_ARG_STRLEN
    worker_cfg = WorkerConfig(
        name="pi-large",
        type="pi",
        task_types=["decide", "execute"],
        max_running=2,
        priority=0,
        env={
            "PI_MODEL": "gpt-4o",
            "PI_BASE_URL": "https://api.example.test/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
            "PI_CODING_AGENT_DIR": str(tmp_path / "agent"),
        },
    )

    # Container mode: prompt is staged in a unique file and piped via stdin redirect.
    container_driver = PiDriver(local=False)
    cmd1 = container_driver.build_decide(worker_cfg, large_prompt, None, project_id="proj_test", execution_id="exec_test")
    cmd2 = container_driver.build_execute(worker_cfg, large_prompt, None, project_id="proj_test", execution_id="exec_test")
    for cmd in (cmd1, cmd2):
        assert cmd.stdin_text is None
        assert all(len(arg.encode("utf-8")) < 4096 for arg in cmd.argv)
        assert large_prompt not in " ".join(cmd.argv)
        assert cmd.argv[-1] == "-p"
        assert 'exec 0<"$prompt_file"' in cmd.argv[2]
        assert 'rm -f "$prompt_file"' in cmd.argv[2]
        prompt_files = [p for p in cmd.files if p.endswith(".txt")]
        assert len(prompt_files) == 1
        assert cmd.files[prompt_files[0]] == large_prompt
    prompt_path_1 = next(p for p in cmd1.files if p.endswith(".txt"))
    prompt_path_2 = next(p for p in cmd2.files if p.endswith(".txt"))
    assert prompt_path_1 != prompt_path_2

    # Local mode: prompt is passed via DriverResult.stdin_text, never on argv.
    local_driver = PiDriver(local=True)
    local_cmd = local_driver.build_decide(worker_cfg, large_prompt, None)
    assert local_cmd.stdin_text == large_prompt
    assert local_cmd.argv[-1] == "-p"
    assert all(len(arg.encode("utf-8")) < 4096 for arg in local_cmd.argv)

    # ContainerManager fails loudly if a caller passes stdin_text instead of staging files.
    from cairn.dispatcher.runtime.containers import ContainerManager
    with pytest.raises(ValueError, match="stdin_text"):
        ContainerManager.build_exec_process(
            object(), "ctr-1", {}, ["echo", "hi"], stdin_text="unsupported",
        )

    # LocalProcess end-to-end: real subprocess receives >200 KB on stdin without deadlock.
    proc = LocalProcess(
        [sys.executable, "-c", "import sys; data = sys.stdin.read(); print(len(data))"],
        cwd=str(tmp_path),
        env=dict(os.environ),
        timeout_seconds=15,
        stdin_text=large_prompt,
    )
    proc.start()
    res = proc.communicate(timeout=20)
    assert res.returncode == 0
    assert not res.timed_out
    assert res.stdout.strip() == str(len(large_prompt))


def test_execute_transient_provider_error_salvages_session_with_tool_work():
    """Mid-session provider errors salvage completed tool work via read-only wrap-up."""
    from cairn.dispatcher.config import WorkerConfig
    from cairn.dispatcher.protocol.client import ApiResult, ExecuteIdentity
    from cairn.dispatcher.runtime.process import ProcessResult
    from cairn.dispatcher.tasks import execute as execute_module

    worker = WorkerConfig(
        name="pi-exec",
        type="pi",
        task_types=["execute"],
        max_running=1,
        priority=0,
        env={
            "PI_MODEL": "gpt-4o",
            "PI_BASE_URL": "https://api.example.test/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
        },
    )
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="default", execution="container"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1800)),
    )
    project = ProjectDetail(
        project=ProjectMeta(id="proj_err", title="ErrSalvage", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="198.51.100.10")],
        goals=[Goal(id="g001", description="Assess service", status="active", created_at="2026-01-01T00:00:00Z")],
        steps=[
            Step(
                id="s010", from_=["origin"], description="Verify service behavior",
                goal_id="g001", priority=1, creator="planner", worker="pi-exec",
                created_at="2026-01-01T00:00:00Z",
            ),
        ],
        hints=[],
    )
    identity = ExecuteIdentity(
        execution_id="exec-err-1", project_epoch=0, generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )

    # Case 1: Completed tool work followed by upstream provider timeout -> wrap-up salvages work.
    mid_session_error_jsonl = (
        '{"type":"session","id":"sess-mid-err"}\n'
        '{"type":"message_end","message":{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"verified output"}]}}\n'
        '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"Request timed out.","content":[]}}\n'
    )
    wrapup_ok_jsonl = (
        '{"type":"session","id":"sess-mid-err"}\n'
        '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":'
        '"{\\"accepted\\": true, \\"data\\": {\\"description\\": \\"Confirmed service issue from prior tool output\\", '
        '\\"test_result\\": \\"inconclusive\\", \\"findings\\": [{\\"title\\": \\"Service misconfiguration\\", '
        '\\"description\\": \\"Verified in tool logs\\", \\"severity\\": \\"medium\\", \\"kind\\": \\"misconfiguration\\"}]}}"}]}}\n'
    )

    published_facts: list[str] = []
    created_findings: list[str] = []
    released_reasons: list[str | None] = []

    class FakeClient:
        def heartbeat_step(self, *a, **kw):
            return ApiResult(200)

        def publish_fact(self, project_id, step_id, description, *a, **kw):
            published_facts.append(description)
            return ApiResult(201, data=SimpleNamespace(id="f010"))

        def create_finding(self, project_id, step_id, fact_id, kind, severity, title, *a, **kw):
            created_findings.append(title)
            return ApiResult(201, data=SimpleNamespace(id="v010"))

        def finish_step(self, *a, **kw):
            return ApiResult(200)

        def release_step(self, project_id, step_id, worker_name, identity, key, failure_reason=None):
            released_reasons.append(failure_reason)
            return ApiResult(200)

    class FakeProc:
        def __init__(self, res: ProcessResult):
            self._res = res

        def start(self):
            pass

        def communicate(self, timeout=None):
            return self._res

        def cancel(self, reason: str):
            pass

    def _make_manager(results: list[ProcessResult]):
        calls = [0]

        class FakeManager:
            def ensure_running(self, pid):
                return "ctr-err"

            def write_text_file(self, container, path, content):
                pass

            def build_exec_process(self, container, env, argv, **kwargs):
                idx = calls[0]
                calls[0] += 1
                return FakeProc(results[idx])

        return FakeManager(), calls

    mgr1, calls1 = _make_manager([
        ProcessResult(returncode=0, stdout=mid_session_error_jsonl, stderr=""),
        ProcessResult(returncode=0, stdout=wrapup_ok_jsonl, stderr=""),
    ])
    outcome1 = execute_module.run_execute_task(
        config, FakeClient(), mgr1, project, "graph: {}", project.steps[0], worker, identity=identity,
    )
    assert outcome1 == "success"
    assert calls1[0] == 2
    assert published_facts == ["Confirmed service issue from prior tool output"]
    assert created_findings == ["Service misconfiguration"]
    assert released_reasons == []

    # Case 2: Turn-1 provider error with zero completed tool work -> must NOT run wrap-up.
    turn1_error_jsonl = (
        '{"type":"session","id":"sess-turn1-err"}\n'
        '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"502 Bad Gateway","content":[]}}\n'
    )
    published_facts.clear()
    released_reasons.clear()
    mgr2, calls2 = _make_manager([
        ProcessResult(returncode=0, stdout=turn1_error_jsonl, stderr=""),
    ])
    outcome2 = execute_module.run_execute_task(
        config, FakeClient(), mgr2, project, "graph: {}", project.steps[0], worker, identity=identity,
    )
    assert outcome2 == "failed"
    assert calls2[0] == 1
    assert published_facts == []
    assert released_reasons == ["process_error"]

    # Case 3: Wrap-up ending in stopReason=="toolUse" non-JSON text must NOT publish narration.
    wrapup_tooluse_jsonl = (
        '{"type":"session","id":"sess-mid-err"}\n'
        '{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse",'
        '"content":[{"type":"text","text":"Let me inspect the configuration file before summarizing the test results."}]}}\n'
    )
    published_facts.clear()
    released_reasons.clear()
    mgr3, calls3 = _make_manager([
        ProcessResult(returncode=0, stdout=mid_session_error_jsonl, stderr=""),
        ProcessResult(returncode=0, stdout=wrapup_tooluse_jsonl, stderr=""),
    ])
    outcome3 = execute_module.run_execute_task(
        config, FakeClient(), mgr3, project, "graph: {}", project.steps[0], worker, identity=identity,
    )
    assert outcome3 == "failed"
    assert calls3[0] == 2
    assert published_facts == []
    assert released_reasons == ["process_error"]

    # Case 4: Non-zero exit (returncode=1) after completed tool work also salvages via wrap-up.
    published_facts.clear()
    created_findings.clear()
    released_reasons.clear()
    mgr4, calls4 = _make_manager([
        ProcessResult(returncode=1, stdout=mid_session_error_jsonl, stderr="socket hang up"),
        ProcessResult(returncode=0, stdout=wrapup_ok_jsonl, stderr=""),
    ])
    outcome4 = execute_module.run_execute_task(
        config, FakeClient(), mgr4, project, "graph: {}", project.steps[0], worker, identity=identity,
    )
    assert outcome4 == "success"
    assert calls4[0] == 2
    assert published_facts == ["Confirmed service issue from prior tool output"]
    assert created_findings == ["Service misconfiguration"]
    assert released_reasons == []


def test_prompt_overhaul_finalize_no_tools_context_and_goal_cascade(api_client: TestClient) -> None:
    from cairn.dispatcher.config import WorkerConfig
    from cairn.dispatcher.contracts import validate_execute_payload
    from cairn.dispatcher.prompting import build_decision_context, build_execute_context
    from cairn.dispatcher.workers.adapters.pi import PiDriver

    # 1. PiDriver.build_finalize passes --no-tools (not --tools read) in container & local modes.
    wcfg = WorkerConfig(
        name="pi-fin",
        type="pi",
        task_types=["decide", "execute"],
        max_running=1,
        priority=0,
        env={
            "PI_MODEL": "gpt-4o",
            "PI_BASE_URL": "https://api.example.test/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
        },
    )
    for is_local in (False, True):
        drv = PiDriver(local=is_local)
        fin = drv.build_finalize(wcfg, "return json", "sess-1", project_id="proj_test", execution_id="exec_test")
        assert "--no-tools" in fin.argv
        assert "--tools" not in fin.argv

    # 2. contracts promotes nested finding.data.verification / verification_detail cleanly.
    _, payload = validate_execute_payload({
        "accepted": True,
        "data": {
            "description": "Verified issue",
            "findings": [{
                "title": "Auth bypass",
                "description": "Bypassed check",
                "severity": "high",
                "data": {"location": "/admin", "verification": "confirmed", "verification_detail": "HTTP 200"},
            }],
        },
    })
    assert payload["findings"][0]["verification"] == "confirmed"
    assert payload["findings"][0]["verification_detail"] == "HTTP 200"

    # 3. prompting.py: empty hints/findings omitted, goal fallback when step.goal_id is None,
    # test_result on Execute facts, source_fact_id on capabilities, and artifact pointer preserved on compaction.
    cap = SimpleNamespace(type="token", value_ref="art_abc123", source_fact_id="f001", scope="api")
    long_desc = ("A" * 2000) + "\n[Full output: artifact/art_abc123]"
    proj = ProjectDetail(
        project=ProjectMeta(id="proj_ctx", title="CtxTest", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[
            Fact(id="origin", description="198.51.100.5"),
            Fact(id="f001", description=long_desc, kind="observation", test_result="supported"),
        ],
        goals=[Goal(id="g001", description="Reach target objective", status="active", created_at="2026-01-01T00:00:00Z")],
        steps=[
            Step(id="s001", from_=["f001"], description="Active step without goal_id", goal_id=None, priority=10, creator="planner", worker="w1", created_at="2026-01-01T00:00:00Z"),
            Step(id="s002", from_=["origin"], description="Sibling running step", goal_id="g001", priority=5, creator="planner", worker="w2", created_at="2026-01-01T00:00:00Z"),
            Step(id="s003", from_=["origin"], description="Sibling queued step", goal_id="g001", priority=1, creator="planner", worker=None, created_at="2026-01-01T00:00:00Z"),
        ],
        hints=[],
    )
    exec_ctx = build_execute_context(proj, proj.steps[0], capabilities=[cap])
    assert "# Project hints" not in exec_ctx
    assert "# Goal: Reach target objective" in exec_ctx
    assert exec_ctx.index("# Goal:") < exec_ctx.index("Origin:")
    assert "[observation, supported]" in exec_ctx
    assert "(fact: f001)" in exec_ctx
    assert "s002 [in-flight]" in exec_ctx
    assert "s003 [queued]" in exec_ctx

    dec_ctx = build_decision_context(proj, byte_limit=1400, capabilities=[cap])
    assert "# Project hints" not in dec_ctx
    assert "# Findings\n" not in dec_ctx
    assert "(fact: f001)" in dec_ctx
    assert "[Full output: artifact/art_abc123]" in dec_ctx

    # 4. Completing a root goal cascades to active descendant sub-goals, leaving unrelated root goals active.
    pid = _make_project(api_client)["project"]["id"]
    sub = api_client.post(f"/projects/{pid}/goals", json={"description": "Child goal", "parent_goal_id": "g001"}).json()
    grand = api_client.post(f"/projects/{pid}/goals", json={"description": "Grandchild goal", "parent_goal_id": sub["id"]}).json()
    done = api_client.post(
        f"/projects/{pid}/goals/g001/complete",
        json={"from": ["origin"], "description": "Root satisfied", "worker": "planner"},
    )
    assert done.status_code == 200
    detail = api_client.get(f"/projects/{pid}").json()
    assert detail["project"]["status"] == "completed"
    statuses = {g["id"]: g["status"] for g in detail["goals"]}
    assert statuses["g001"] == "completed"
    assert statuses[sub["id"]] == "completed"
    assert statuses[grand["id"]] == "completed"


def test_context_budgeting_utf8_compaction_and_execute_priority_order() -> None:
    from cairn.dispatcher.prompting import (
        CAPABILITY_LEDGER_BYTE_LIMIT,
        build_decision_context,
        build_execute_context,
        capability_ledger_block,
    )

    # 1. Capability ledger deduplicates normalized (type, scope), prioritizes actionable over 'other',
    #    and caps itself independently of Decide/Execute byte limits.
    caps = [
        SimpleNamespace(type="other", value_ref=f"f{i:03d}", source_fact_id=f"f{i:03d}", scope=f"misc-note-{i} " + "x" * 120)
        for i in range(1, 220)
    ]
    caps.append(SimpleNamespace(type="credential", value_ref="f001", source_fact_id="f001", scope="app  admin"))
    caps.append(SimpleNamespace(type="credential", value_ref="f050", source_fact_id="f001", scope="APP ADMIN"))
    ledger = capability_ledger_block(caps)
    assert len(ledger.encode("utf-8")) <= CAPABILITY_LEDGER_BYTE_LIMIT
    assert "[credential] source: f050 (fact: f001) (scope: APP ADMIN)" in ledger
    assert "[credential] source: f001" not in ledger
    assert "additional capabilities omitted" in ledger
    assert ledger.index("[credential]") < ledger.index("[other]")
    for tiny in (50, 80, 100):
        assert len(capability_ledger_block(caps, byte_limit=tiny).encode("utf-8")) <= tiny

    # 2. Decide bounds # Findings, omits informational observations, and preserves multibyte Korean
    #    referenced facts + artifact pointers under tight byte budgets without popping them.
    ko_referenced_a = "가나다라마바사 " * 300 + "\n[Full output: artifact/art_11111111111111111111111111111111]"
    ko_referenced_b = "아자차카타파하 " * 300 + "\n[Full output: artifact/art_22222222222222222222222222222222]"
    findings = [
        Finding(
            id=f"v{i:03d}",
            project_id="proj_ko",
            kind="observation",
            severity="high",
            title=f"Routine observation {i}",
            description="Informational noise " * 20,
            created_at=f"2026-01-01T00:{i % 60:02d}:00Z",
        )
        for i in range(1, 30)
    ] + [
        Finding(
            id=f"v{i:03d}",
            project_id="proj_ko",
            kind="security_vulnerability",
            severity="low" if i < 60 else "critical",
            title=f"Vuln {i}",
            location=f"/endpoint/{i}",
            verification="unverified" if i == 60 else "confirmed",
            description="상세 취약점 설명 " * 25,
            created_at=f"2026-01-01T01:{i % 60:02d}:00Z",
        )
        for i in range(30, 65)
    ]
    proj = ProjectDetail(
        project=ProjectMeta(id="proj_ko", title="Scale", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[
            Fact(id="origin", description="10.0.0.1"),
            Fact(id="f100", description=ko_referenced_a, kind="negative_result"),
            Fact(id="f101", description=ko_referenced_b, kind="observation"),
        ],
        steps=[
            Step(
                id="s010",
                from_=["f100", "f101"],
                description="Inspect adjacent boundary host",
                creator="planner",
                worker="w1",
                created_at="2026-01-01T02:00:00Z",
            )
        ],
        goals=[Goal(id="g001", description="Verify boundary", created_at="2026-01-01T00:00:00Z")],
        findings=findings,
        hints=[],
    )
    dec_ctx = build_decision_context(proj, byte_limit=4096)
    assert len(dec_ctx.encode("utf-8")) <= 4096
    assert "Routine observation" not in dec_ctx
    assert "Vuln 64" in dec_ctx  # newest confirmed critical ranks first
    assert "art_11111111111111111111111111111111" in dec_ctx
    assert "art_22222222222222222222222222222222" in dec_ctx

    # 3. Execute pins # Other Open Steps and prioritized # Confirmed Findings BEFORE # Relevant Facts
    #    and packs recent facts ahead of stale capability facts.
    stale_facts = [
        Fact(id=f"f{i:03d}", description=f"Old capability fact {i} " + ("Z" * 1800), created_at=f"2026-01-01T00:{i:02d}:00Z")
        for i in range(1, 25)
    ]
    recent_fact = Fact(
        id="f099",
        description="Fresh discovery of peer host 10.10.20.1",
        created_at="2026-01-01T05:00:00Z",
    )
    exec_proj = ProjectDetail(
        project=ProjectMeta(id="proj_ex", title="ExecOrder", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="10.0.0.1"), *stale_facts, recent_fact],
        steps=[
            Step(id="s001", from_=["origin"], description="Active step", creator="planner", worker="w1", created_at="2026-01-01T05:00:00Z"),
            Step(id="s002", from_=["origin"], description="Sibling probing peer host", creator="planner", worker="w2", created_at="2026-01-01T05:01:00Z"),
        ],
        goals=[Goal(id="g001", description="Assess environment", created_at="2026-01-01T00:00:00Z")],
        findings=[
            Finding(id="v001", project_id="proj_ex", kind="security_vulnerability", severity="info", title="Old banner", description="Banner", created_at="2026-01-01T00:00:00Z"),
            Finding(id="v002", project_id="proj_ex", kind="observation", severity="high", title="Observation noise", description="Obs", created_at="2026-01-01T00:01:00Z"),
            Finding(id="v003", project_id="proj_ex", kind="security_vulnerability", severity="critical", title="Latest RCE", location="/exec", verification="confirmed", description="Confirmed RCE", created_at="2026-01-01T00:02:00Z"),
        ],
        hints=[],
    )
    stale_caps = [
        SimpleNamespace(type="credential", value_ref=f"f{i:03d}", source_fact_id=f"f{i:03d}", scope=f"svc-{i}")
        for i in range(1, 25)
    ]
    exec_ctx = build_execute_context(exec_proj, exec_proj.steps[0], byte_limit=8192, capabilities=stale_caps)
    assert "s002 [in-flight]" in exec_ctx
    assert "Latest RCE" in exec_ctx
    assert "Observation noise" not in exec_ctx
    assert "Fresh discovery of peer host 10.10.20.1" in exec_ctx
    assert exec_ctx.index("# Other Open Steps") < exec_ctx.index("# Confirmed Findings") < exec_ctx.index("# Relevant Facts")

    # 4. Tight budgets: CJK Findings in Decide never vanish on idx 0, and Execute retains direct_facts.
    tight_proj = ProjectDetail(
        project=ProjectMeta(id="proj_tight", title="Tight", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[
            Fact(id="origin", description="10.0.0.1"),
            Fact(id="f001", description="Direct prerequisite fact for step s001 " + ("D" * 240)),
        ],
        steps=[
            Step(id="s001", from_=["f001"], description="Active step", creator="planner", worker="w1", created_at="2026-01-01T00:00:00Z"),
            *[
                Step(id=f"s{i:03d}", from_=["origin"], description=f"Sibling task {i} " + ("S" * 120), creator="planner", worker=f"w{i}", created_at="2026-01-01T00:01:00Z")
                for i in range(2, 10)
            ],
        ],
        goals=[Goal(id="g001", description="Check tight budgets", created_at="2026-01-01T00:00:00Z")],
        findings=[
            Finding(id="v001", project_id="proj_tight", kind="security_vulnerability", severity="critical", title="CJK Critical", description="가나다라마바사아자차" * 50, created_at="2026-01-01T00:01:00Z"),
            Finding(id="v002", project_id="proj_tight", kind="security_vulnerability", severity="high", title="Short High", description="짧은 설명", created_at="2026-01-01T00:02:00Z"),
        ],
        hints=[],
    )
    tight_dec = build_decision_context(tight_proj, byte_limit=4096)
    assert "# Findings" in tight_dec
    assert "CJK Critical" in tight_dec
    tight_exec = build_execute_context(tight_proj, tight_proj.steps[0], byte_limit=1400)
    assert len(tight_exec.encode("utf-8")) <= 1400
    assert "Direct prerequisite fact for step s001" in tight_exec


def test_capability_and_finding_exact_upsert_and_negative_capability_guard(
    api_client: TestClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pid = _make_project(api_client)["project"]["id"]
    # Publish two facts via conclude so capabilities/findings can reference distinct facts.
    fact_ids: list[str] = []
    for idx in range(2):
        step = api_client.post(
            f"/projects/{pid}/steps",
            json={"from": ["origin"], "description": f"Step {idx}", "creator": "planner"},
        ).json()
        claim = api_client.post(f"/projects/{pid}/steps/{step['id']}/claim", json={"worker": "w1"})
        headers = {
            "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        }
        conc = api_client.post(
            f"/projects/{pid}/steps/{step['id']}/conclude",
            json={"description": f"Fact {idx}", "worker": "w1"},
            headers=headers,
        )
        assert conc.status_code == 200
        fact_ids.append(conc.json()["to"])

    # 1. Capabilities deduplicate across steps by normalized (type, scope), refreshing value_ref
    #    and source_fact_id when supplied (preserving prior source_fact_id when omitted); distinct scopes stay separate.
    c1 = api_client.post(
        f"/projects/{pid}/capabilities",
        json={"type": "host_access", "scope": "SRV01   root", "value_ref": fact_ids[0], "source_fact_id": fact_ids[0]},
    )
    c2 = api_client.post(
        f"/projects/{pid}/capabilities",
        json={"type": "host_access", "scope": "srv01 root", "value_ref": fact_ids[1], "source_fact_id": fact_ids[1]},
    )
    c2_preserve = api_client.post(
        f"/projects/{pid}/capabilities",
        json={"type": "host_access", "scope": "srv01 root", "value_ref": fact_ids[1], "source_fact_id": None},
    )
    c3 = api_client.post(
        f"/projects/{pid}/capabilities",
        json={"type": "host_access", "scope": "dc01 root", "value_ref": fact_ids[1], "source_fact_id": fact_ids[1]},
    )
    assert c1.status_code == 201 and c2.status_code == 201 and c2_preserve.status_code == 201 and c3.status_code == 201
    assert c2.json()["id"] == c1.json()["id"]
    assert c2.json()["source_fact_id"] == fact_ids[1]
    assert c2.json()["value_ref"] == fact_ids[1]
    assert c2_preserve.json()["id"] == c1.json()["id"]
    assert c2_preserve.json()["source_fact_id"] == fact_ids[1]
    assert c3.json()["id"] != c1.json()["id"]
    assert len(api_client.get(f"/projects/{pid}/capabilities").json()) == 2

    # 2. Findings deduplicate on exact normalized (kind, title, location) upgrading severity/verification,
    #    invalidating cached vulnerability_reports, updating provenance on verification upgrade,
    #    ignoring weaker unverified duplicates, and NEVER false-merging distinct locations or locationless facts.
    f1 = api_client.post(
        f"/projects/{pid}/findings",
        json={
            "kind": "security_vulnerability",
            "severity": "medium",
            "title": "SQL Injection",
            "location": "/api/v1/users",
            "description": "Long speculative unverified writeup " * 15,
            "verification": "unverified",
            "fact_id": fact_ids[0],
        },
    )
    assert f1.status_code == 201
    finding_id = f1.json()["id"]
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO vulnerability_reports(project_id,finding_id,source,model,report_json,evidence_fingerprint,updated_at) "
            "VALUES(?,?,?,?,?,?,?)",
            (pid, finding_id, "model", "test-model", '{"executive_summary":"stale"}', "fp1", "2026-01-01T00:00:00Z"),
        )
    # Shorter CONFIRMED finding with uppercase severity upgrades verification, severity, description,
    # provenance (fact_id -> fact_ids[1]), and invalidates cached vulnerability_reports.
    f2 = api_client.post(
        f"/projects/{pid}/findings",
        json={
            "kind": "security_vulnerability",
            "severity": "HIGH",
            "title": "  sql   injection ",
            "location": "/API/V1/USERS",
            "description": "Concise verified SQLi PoC dump",
            "verification": "confirmed",
            "fact_id": fact_ids[1],
        },
    )
    assert f2.status_code == 201
    assert f2.json()["id"] == finding_id
    assert f2.json()["severity"] == "high"
    assert f2.json()["verification"] == "confirmed"
    assert f2.json()["description"] == "Concise verified SQLi PoC dump"
    assert f2.json()["fact_id"] == fact_ids[1]
    with db.get_conn() as conn:
        cached = conn.execute(
            "SELECT 1 FROM vulnerability_reports WHERE project_id=? AND finding_id=?",
            (pid, finding_id),
        ).fetchone()
        assert cached is None

    # A later longer UNVERIFIED duplicate must NOT overwrite the confirmed finding!
    f2_weak = api_client.post(
        f"/projects/{pid}/findings",
        json={
            "kind": "security_vulnerability",
            "severity": "critical",
            "title": "SQL Injection",
            "location": "/api/v1/users",
            "description": "Huge unverified guess " * 40,
            "verification": "unverified",
            "fact_id": fact_ids[0],
        },
    )
    assert f2_weak.status_code == 201
    assert f2_weak.json()["id"] == finding_id
    assert f2_weak.json()["severity"] == "high"
    assert f2_weak.json()["description"] == "Concise verified SQLi PoC dump"
    assert f2_weak.json()["fact_id"] == fact_ids[1]

    f3 = api_client.post(
        f"/projects/{pid}/findings",
        json={
            "kind": "security_vulnerability",
            "severity": "high",
            "title": "SQL Injection",
            "location": "/api/v1/orders",
            "description": "Distinct endpoint SQLi",
            "verification": "confirmed",
            "fact_id": fact_ids[1],
        },
    )
    # Locationless findings from DIFFERENT facts must NOT merge!
    f4 = api_client.post(
        f"/projects/{pid}/findings",
        json={
            "kind": "security_vulnerability",
            "severity": "high",
            "title": "Privilege Escalation",
            "description": "Host A privesc",
            "fact_id": fact_ids[0],
        },
    )
    f5 = api_client.post(
        f"/projects/{pid}/findings",
        json={
            "kind": "security_vulnerability",
            "severity": "high",
            "title": "Privilege Escalation",
            "description": "Host B privesc",
            "fact_id": fact_ids[1],
        },
    )
    assert f3.status_code == 201 and f4.status_code == 201 and f5.status_code == 201
    assert f3.json()["id"] != finding_id
    assert f5.json()["id"] != f4.json()["id"]
    assert len(api_client.get(f"/projects/{pid}/findings").json()) == 4

    # 3. Execute negative-qualifier capability guard + unverified finding guard + f090 preservation + intra-step dedup.
    committed_caps: list[tuple[str, str | None]] = []
    recorded_envs: list[dict[str, str]] = []

    class _CapClient:
        def publish_fact(self, *args, **kwargs):
            return SimpleNamespace(ok=True, data=SimpleNamespace(id="f900"))

        def create_finding(self, *args, **kwargs):
            return SimpleNamespace(ok=True, status_code=201)

        def create_capability(self, project_id, cap_type, value_ref, scope, source_fact_id):
            committed_caps.append((cap_type, scope))
            return SimpleNamespace(ok=True, status_code=201)

        def finish_step(self, *args, **kwargs):
            return SimpleNamespace(ok=True)

        def release_step(self, *args, **kwargs):
            return SimpleNamespace(ok=True)

    class _EnvManager:
        def __init__(self, payload: dict) -> None:
            self.payload = payload

        def ensure_running(self, project_id: str) -> str:
            return project_id

        def build_exec_process(self, container, env, argv, **kwargs):
            recorded_envs.append(dict(env))
            return SimpleNamespace(
                start=lambda: None,
                communicate=lambda timeout=None: ProcessResult(
                    returncode=0, stdout=json.dumps(self.payload), stderr="",
                ),
            )

    monkeypatch.setattr(
        execute_task,
        "get_driver",
        lambda *a: SimpleNamespace(
            prepare_session=lambda: "s1",
            build_execute=lambda w, p, s: SimpleNamespace(argv=["mock"], session=s),
            extract_response_text=lambda out, err: out,
        ),
    )
    cfg = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1800, recovery_attempts=3)),
    )
    proj_ns = SimpleNamespace(project=SimpleNamespace(id="p1"), facts=[])
    step_ns = SimpleNamespace(id="s1", description="Check")
    worker_ns = SimpleNamespace(type="mock", env={}, name="w1")
    identity = ExecuteIdentity("e1", 1, 1, "2099-01-01T00:00:00Z")

    # (a) Supported step with ONLY negative/unverified acquired entries (including space-separated status)
    #     must commit ZERO capabilities (no fallback).
    outcome = execute_task.run_execute_task(
        cfg,
        _CapClient(),
        _EnvManager({
            "accepted": True,
            "data": {
                "description": "Admin flag not found on host.",
                "test_result": "supported",
                "findings": [{
                    "title": "Candidate only",
                    "description": "Unverified",
                    "verification": "unverified",
                    "data": {"acquired": {"type": "other", "scope": "srv01:admin_flag"}},
                }],
                "acquired": [
                    {"type": "other", "scope": "srv01:admin_flag", "status": "not found"},
                    {"type": "other", "scope": "srv01:alt_flag", "status": "not_found"},
                    {"type": "credential", "scope": "dc01:admin", "obtained": False},
                    {"type": "key", "scope": "srv01:key", "value": "미획득"},
                ],
            },
        }),
        proj_ns, "facts: []\n", step_ns, worker_ns, identity=identity,
    )
    assert outcome == "success"
    assert committed_caps == []
    assert recorded_envs[-1]["CAIRN_STEP_TIMEOUT_SECONDS"] == "1800"

    # (a2) Supported step obeying delta rule with explicit empty `"acquired": []` must NOT trigger
    #      heuristic capability auto-inference from keywords in description.
    outcome_empty_acq = execute_task.run_execute_task(
        cfg,
        _CapClient(),
        _EnvManager({
            "accepted": True,
            "data": {
                "description": "Verified /settings using existing admin password; no new assets acquired.",
                "test_result": "supported",
                "acquired": [],
            },
        }),
        proj_ns, "facts: []\n", step_ns, worker_ns, identity=identity,
    )
    assert outcome_empty_acq == "success"
    assert committed_caps == []

    # (b) f090-style: test_result="not_observed" still commits valid positive acquired + deduplicates intra-step.
    outcome2 = execute_task.run_execute_task(
        cfg,
        _CapClient(),
        _EnvManager({
            "accepted": True,
            "data": {
                "description": "Primary hypothesis not observed, but root access acquired via alternate binary.",
                "test_result": "not_observed",
                "findings": [{
                    "title": "Root privesc",
                    "description": "Confirmed root",
                    "verification": "confirmed",
                    "data": {"acquired": {"type": "host_access", "scope": "SRV01:root"}},
                }],
                "acquired": [
                    {"type": "host_access", "scope": "srv01:root"},
                ],
            },
        }),
        proj_ns, "facts: []\n", step_ns, worker_ns, identity=identity,
    )
    assert outcome2 == "success"
    assert committed_caps == [("host_access", "srv01:root")]


def test_breakthrough_ignores_informational_findings_and_triggers_on_vulnerabilities(monkeypatch) -> None:
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *a, **kw: "graph")
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(
        runtime=SimpleNamespace(max_workers=1, max_running_projects=1, max_project_workers=1),
        workers=[SimpleNamespace(name="decide-w", enabled=True, task_types=["decide"], max_running=1, priority=0)],
        tasks=SimpleNamespace(execute=SimpleNamespace(recovery_attempts=3)),
    )
    proj = SimpleNamespace(
        project=SimpleNamespace(id="proj_bt"),
        facts=[SimpleNamespace(id="origin", description="target", test_result=None)],
        # Queue at LOW_WATER (3) keeps level-triggered top-up quiet: only the
        # breakthrough finding can trigger a decide here.
        steps=[
            SimpleNamespace(
                id=f"s00{idx}", to=None, abandoned=False, worker=None, priority=1,
                created_at="2026-01-01T00:00:00Z", failure_count=0, failure_reason=None,
            )
            for idx in range(1, 4)
        ],
        goals=[SimpleNamespace(id="g001", status="active")],
        hints=[],
        findings=[
            SimpleNamespace(id="v001", kind="observation", severity="high"),
        ],
    )
    decide_claims = 0

    def _claim_decide(*args):
        nonlocal decide_claims
        decide_claims += 1
        return ApiResult(200, headers={
            "X-Rabbit-Execution-Id": "d1", "X-Rabbit-Project-Epoch": "1",
            "X-Rabbit-Generation": "1", "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
            "X-Rabbit-Knowledge-Revision": "1", "X-Rabbit-Planning-Revision": "1",
            "X-Rabbit-Event-Seq": "1", "X-Rabbit-Snapshot-SHA256": "sha",
        })

    loop.client = SimpleNamespace(
        list_projects=lambda: [SimpleNamespace(id="proj_bt", status="active")],
        get_project=lambda pid: proj,
        list_capabilities=lambda pid: [],
        claim_decide=_claim_decide,
        get_decision_snapshot=lambda pid, ident: {"project_id": pid},
        report_scheduler_state=lambda state: ApiResult(200),
    )
    loop.manager = SimpleNamespace(needs_completed_cleanup=lambda pid: False, needs_stopped_cleanup=lambda pid: False)
    loop.executor = SimpleNamespace(submit=lambda *a, **kw: Future())
    loop.futures = {}
    loop._last_decided_breakthrough = {}
    loop._pending_decide_breakthrough = {}
    loop._decide_retry_at = {}
    loop._decide_retry_count = {}
    loop._seen_fact_ids = {"proj_bt": {"origin"}}  # already baselined (steady state)

    # Observation-only high finding must NOT trigger breakthrough early Decide when unclaimed step exists.
    loop._dispatch()
    assert decide_claims == 0

    # Real security_vulnerability high finding DOES trigger breakthrough early Decide.
    proj.findings.append(SimpleNamespace(id="v002", kind="security_vulnerability", severity="high"))
    loop._dispatch()
    assert decide_claims == 1


def test_truncated_wrapup_falls_back_to_lossless_raw_narrative() -> None:
    truncated_mid_finding = (
        '{"accepted": true, "data": {"description": "Confirmed SQL injection on /login with verbatim proof.", '
        '"test_result": "supported", '
        '"findings": [{"kind": "security_vulnerability", "title": "SQLi on /login", "severity": "critical", '
        '"description": "Extracted root:SuperSecretPassword123! and flag{REAL_SECRET_999} before output cut'
    )
    pi_session_stdout = json.dumps({"type": "session", "id": "sess-trunc-1"}) + "\n"
    pi_wrapup_stdout = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": "length",
            "content": [{"type": "text", "text": truncated_mid_finding}],
        },
    }) + "\n"

    class _WrapupManager:
        def __init__(self, stdout: str) -> None:
            self.stdout = stdout

        def write_text_file(self, *args, **kwargs):
            pass

        def build_exec_process(self, *args, **kwargs):
            return SimpleNamespace(
                start=lambda: None,
                communicate=lambda timeout=None: ProcessResult(returncode=0, stdout=self.stdout, stderr=""),
            )

    wcfg = SimpleNamespace(
        name="pi-trunc",
        type="pi",
        env={
            "PI_MODEL": "gpt-4o",
            "PI_BASE_URL": "https://api.example.test/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
        },
    )
    # 1. Mid-JSON token-limit truncation preserves 100% raw verbatim evidence as inconclusive Fact.
    salvaged = execute_task._salvage_timed_out_execute(
        PiDriver(local=False),
        _WrapupManager(pi_wrapup_stdout),
        "ctr-1",
        wcfg,
        {},
        None,
        SimpleNamespace(session="sess-trunc-1"),
        ProcessResult(returncode=124, stdout=pi_session_stdout, stderr="", timed_out=True),
        None,
        None,
        "proj_trunc",
        "s099",
        execution_id="exec-trunc",
    )
    assert salvaged is not None
    s_kind, s_data = salvaged
    assert s_kind == "fact"
    assert s_data["test_result"] == "inconclusive"
    assert "SuperSecretPassword123!" in s_data["description"]
    assert "flag{REAL_SECRET_999}" in s_data["description"]

    # 2. stopReason == "toolUse" pre-tool narration is NOT salvaged as a Fact.
    tooluse_stdout = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": "toolUse",
            "content": [{"type": "text", "text": "Let me run a long command to inspect the host now..."}],
        },
    }) + "\n"
    unsalvaged = execute_task._salvage_timed_out_execute(
        PiDriver(local=False),
        _WrapupManager(tooluse_stdout),
        "ctr-1",
        wcfg,
        {},
        None,
        SimpleNamespace(session="sess-trunc-1"),
        ProcessResult(returncode=124, stdout=pi_session_stdout, stderr="", timed_out=True),
        None,
        None,
        "proj_trunc",
        "s100",
        execution_id="exec-trunc",
    )
    assert unsalvaged is None

    # 3. Direct _parse_or_recover_execute_answer raw narrative fallback also sets test_result='inconclusive'.
    raw_kind, raw_data = execute_task._parse_or_recover_execute_answer(
        SimpleNamespace(type_name="mock"),
        _WrapupManager(""),
        "ctr-1",
        wcfg,
        {},
        None,
        SimpleNamespace(session="s1"),
        ProcessResult(returncode=0, stdout="", stderr=""),
        "Found sensitive backup archive containing admin credentials and raw proof without JSON wrapper.",
        None,
        None,
        "proj_trunc",
        "s101",
    )
    assert raw_kind == "fact"
    assert raw_data["test_result"] == "inconclusive"
    assert "admin credentials" in raw_data["description"]


def test_default_prompts_encode_epistemic_completion_boundary_and_delta_rules() -> None:
    from cairn.dispatcher.prompting import load_prompt

    decide_prompt = load_prompt("default", "decide.md")
    execute_prompt = load_prompt("default", "execute.md")
    assert "Verify before completing a Goal" in decide_prompt
    assert "ceiling, not a quota" in decide_prompt
    assert "expand to adjacent untested boundaries" in decide_prompt
    assert "# Liveness" in decide_prompt
    assert "boundary-scoped" in decide_prompt
    assert "executable now from existing Facts" in decide_prompt
    assert "in-flight/open Step's output" in decide_prompt
    assert "primary obligation, not an artificial fence" in execute_prompt
    assert "Handoff at boundaries" in execute_prompt
    assert "newly confirmed" in execute_prompt
    assert "never mask" in decide_prompt.lower()
    assert "never mask" in execute_prompt.lower()


def test_pi_tool_timeout_extension_wristwatch() -> None:
    import shutil
    import subprocess

    node_bin = shutil.which("node")
    if not node_bin:
        pytest.skip("node not installed in test environment")

    ext_path = (
        Path(__file__).resolve().parents[1]
        / "src" / "cairn" / "dispatcher" / "workers" / "adapters" / "pi_tool_timeout.mjs"
    )
    script = f"""
import assert from 'node:assert/strict';
import {{ pathToFileURL }} from 'node:url';
const mod = await import(pathToFileURL({json.dumps(str(ext_path))}).href);
const register = mod.default;

function mount(env, initialNow) {{
  const saved = {{ ...process.env }};
  Object.assign(process.env, env);
  let now = initialNow;
  const origNow = Date.now;
  Date.now = () => now;
  const handlers = {{}};
  register({{ on: (name, fn) => {{ handlers[name] = fn; }} }});
  return {{
    handlers,
    setNow: (v) => {{ now = v; }},
    restore: () => {{
      Date.now = origNow;
      for (const k of Object.keys(process.env)) {{ if (!(k in saved)) delete process.env[k]; }}
      Object.assign(process.env, saved);
    }},
  }};
}}

const m = mount({{ CAIRN_STEP_TIMEOUT_SECONDS: '1800', CAIRN_BASH_TIMEOUT_SECONDS: '300', CAIRN_BASH_TIMEOUT_MAX_SECONDS: '600' }}, 1_000_000);
try {{
  // Early in step (1800s left): default 300s preserved, no warning appended.
  const e1 = {{ toolName: 'bash', toolCallId: 'c1', input: {{}} }};
  assert.equal(await m.handlers.tool_call(e1), undefined);
  assert.equal(e1.input.timeout, 300);
  const r1 = await m.handlers.tool_result({{ toolName: 'bash', toolCallId: 'c1', content: [{{ type: 'text', text: 'ok' }}] }});
  assert.equal(r1, undefined);

  // Explicit requested > hardMax (900 > 600): clamped to 600s and 1-line tmux notice appended.
  const eClamp = {{ toolName: 'bash', toolCallId: 'c_clamp', input: {{ timeout: 900 }} }};
  assert.equal(await m.handlers.tool_call(eClamp), undefined);
  assert.equal(eClamp.input.timeout, 600);
  const rRead = await m.handlers.tool_result({{ toolName: 'read', toolCallId: 'c_read', content: [{{ type: 'text', text: 'file' }}] }});
  assert.equal(rRead, undefined);
  const rClamp = await m.handlers.tool_result({{ toolName: 'bash', toolCallId: 'c_clamp', content: [{{ type: 'text', text: 'done' }}] }});
  assert.equal(rClamp.content.length, 2);
  assert.match(rClamp.content[1].text, /Timeout clamped: requested 900s -> 600s/);

  // 120s left (<=180s warn, >15s block): bash timeout clamped to 120 - 30 = 90s, tool_result warns.
  m.setNow(1_000_000 + 1680 * 1000);
  const e2 = {{ toolName: 'bash', toolCallId: 'c2', input: {{ timeout: 300 }} }};
  assert.equal(await m.handlers.tool_call(e2), undefined);
  assert.equal(e2.input.timeout, 90);
  const r2 = await m.handlers.tool_result({{ toolName: 'bash', toolCallId: 'c2', content: [{{ type: 'text', text: 'out' }}] }});
  assert.equal(r2.content.length, 2);
  assert.match(r2.content[1].text, /Time budget: ~120s remaining/);

  // 30s left (>15s block): quick bash commands STILL allowed (clamped to 10s), NOT prematurely blocked.
  m.setNow(1_000_000 + 1770 * 1000);
  const eQuick = {{ toolName: 'bash', toolCallId: 'c3', input: {{ timeout: 30 }} }};
  assert.equal(await m.handlers.tool_call(eQuick), undefined);
  assert.equal(eQuick.input.timeout, 10);

  // 10s left (<=15s block): bash is blocked, read is NOT blocked.
  m.setNow(1_000_000 + 1790 * 1000);
  const e3 = {{ toolName: 'bash', toolCallId: 'c4', input: {{}} }};
  const blocked = await m.handlers.tool_call(e3);
  assert.equal(blocked.block, true);
  assert.match(blocked.reason, /~10s left/);
  const eRead = {{ toolName: 'read', input: {{ path: '/tmp/out' }} }};
  assert.equal(await m.handlers.tool_call(eRead), undefined);
  // Interleaved no-id clamped call + with-id unclamped call: with-id call must NOT steal lastClamped.
  const m2 = mount({{ CAIRN_STEP_TIMEOUT_SECONDS: '1800', CAIRN_BASH_TIMEOUT_SECONDS: '300', CAIRN_BASH_TIMEOUT_MAX_SECONDS: '600' }}, 2_000_000);
  try {{
    const eNoIdClamp = {{ toolName: 'bash', input: {{ timeout: 900 }} }};
    assert.equal(await m2.handlers.tool_call(eNoIdClamp), undefined);
    const eWithIdOk = {{ toolName: 'bash', toolCallId: 'id-ok', input: {{ timeout: 120 }} }};
    assert.equal(await m2.handlers.tool_call(eWithIdOk), undefined);
    const rWithIdOk = await m2.handlers.tool_result({{ toolName: 'bash', toolCallId: 'id-ok', content: [{{ type: 'text', text: 'ok' }}] }});
    assert.equal(rWithIdOk, undefined);
    const rNoIdClamp = await m2.handlers.tool_result({{ toolName: 'bash', content: [{{ type: 'text', text: 'done' }}] }});
    assert.match(rNoIdClamp.content[1].text, /Timeout clamped: requested 900s -> 600s/);

    // Stale no-id clamp cleared when a later unclamped no-id bash call starts before prior tool_result.
    await m2.handlers.tool_call({{ toolName: 'bash', input: {{ timeout: 900 }} }});
    await m2.handlers.tool_call({{ toolName: 'bash', input: {{ timeout: 100 }} }});
    const rCleared = await m2.handlers.tool_result({{ toolName: 'bash', content: [{{ type: 'text', text: 'clean' }}] }});
    assert.equal(rCleared, undefined);
  }} finally {{
    m2.restore();
  }}

  // Small stepTimeout (60s / 30s) preserves at least blockSec margin before step deadline and never emits midpoint check.
  for (const [stepSec, remSec, expectedCap] of [[60, 8, 2], [30, 5, 2]]) {{
    const ms = mount({{ CAIRN_STEP_TIMEOUT_SECONDS: String(stepSec), CAIRN_BASH_TIMEOUT_SECONDS: '300' }}, 3_000_000);
    try {{
      ms.setNow(3_000_000 + Math.floor(stepSec * 0.5) * 1000);
      const rSmallMid = await ms.handlers.tool_result({{ toolName: 'bash', toolCallId: 'sm1', content: [{{ type: 'text', text: 'ok' }}] }});
      assert.equal(rSmallMid, undefined);
      ms.setNow(3_000_000 + (stepSec - remSec) * 1000);
      const eSmall = {{ toolName: 'bash', toolCallId: 's1', input: {{ timeout: 60 }} }};
      assert.equal(await ms.handlers.tool_call(eSmall), undefined);
      assert.equal(eSmall.input.timeout, expectedCap);
    }} finally {{
      ms.restore();
    }}
  }}

  // 1200s step: midpoint check fires once at 10m elapsed (non-blocking), never repeats, never double-fires at warnSec.
  const mm = mount({{ CAIRN_STEP_TIMEOUT_SECONDS: '1200', CAIRN_BASH_TIMEOUT_SECONDS: '300', CAIRN_BASH_TIMEOUT_MAX_SECONDS: '600' }}, 4_000_000);
  try {{
    mm.setNow(4_000_000 + 599 * 1000);
    assert.equal(await mm.handlers.tool_result({{ toolName: 'bash', toolCallId: 'm0', content: [{{ type: 'text', text: 'early' }}] }}), undefined);

    mm.setNow(4_000_000 + 600 * 1000);
    const eMid = {{ toolName: 'bash', toolCallId: 'm1', input: {{ timeout: 120 }} }};
    assert.equal(await mm.handlers.tool_call(eMid), undefined);
    assert.equal(eMid.input.timeout, 120);
    const rMid1 = await mm.handlers.tool_result({{ toolName: 'bash', toolCallId: 'm1', content: [{{ type: 'text', text: 'mid' }}] }});
    assert.equal(rMid1.content.length, 2);
    assert.match(rMid1.content[1].text, /Time check: ~10m elapsed \\(~10m left\\)/);

    mm.setNow(4_000_000 + 660 * 1000);
    const rMid2 = await mm.handlers.tool_result({{ toolName: 'bash', toolCallId: 'm2', content: [{{ type: 'text', text: 'later' }}] }});
    assert.equal(rMid2, undefined);

    mm.setNow(4_000_000 + 1080 * 1000);
    const rWarn = await mm.handlers.tool_result({{ toolName: 'bash', toolCallId: 'm3', content: [{{ type: 'text', text: 'late' }}] }});
    assert.equal(rWarn.content.length, 2);
    assert.match(rWarn.content[1].text, /Time budget: ~120s remaining/);
  }} finally {{
    mm.restore();
  }}
}} finally {{
  m.restore();
}}
console.log('NODE_OK');
"""
    proc = subprocess.run([node_bin, "--input-type=module", "-e", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr
    assert "NODE_OK" in proc.stdout


def test_publish_fact_natural_idempotency_and_transient_retry(
    api_client: TestClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Server natural idempotency: retrying identical publish_fact returns the same Fact ID
    #    without creating duplicates, while a distinct description still inserts a second Fact.
    pid = _make_project(api_client)["project"]["id"]
    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": "Check endpoint", "creator": "planner"},
    ).json()
    claim = api_client.post(f"/projects/{pid}/steps/{step['id']}/claim", json={"worker": "w1"})
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    payload = {
        "description": "Confirmed admin endpoint returns 200",
        "kind": "observation",
        "test_result": "supported",
        "source_fact_ids": ["origin"],
        "artifact_ids": [],
    }
    first = api_client.post(f"/projects/{pid}/steps/{step['id']}/facts", json=payload, headers=headers)
    second = api_client.post(f"/projects/{pid}/steps/{step['id']}/facts", json=payload, headers=headers)
    assert first.status_code == 201
    assert second.status_code == 201
    assert first.json()["id"] == second.json()["id"]

    distinct = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/facts",
        json={**payload, "description": "Second distinct observation from same execution"},
        headers=headers,
    )
    assert distinct.status_code == 201
    assert distinct.json()["id"] != first.json()["id"]

    # Same description/kind/test_result but differing test metadata, source_fact_ids, or artifact_ids
    # must NOT be falsely deduplicated.
    diff_test = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/facts",
        json={
            **payload,
            "test": {
                "key": "admin-check-v2",
                "question": "Does /admin require auth?",
                "method": "GET /admin",
                "condition_fact_ids": ["origin"],
            },
        },
        headers=headers,
    )
    assert diff_test.status_code == 201
    assert diff_test.json()["id"] != first.json()["id"]
    # Exact retry of the test-bearing fact returns the same ID.
    diff_test_retry = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/facts",
        json={
            **payload,
            "test": {
                "key": "admin-check-v2",
                "question": "Does /admin require auth?",
                "method": "GET /admin",
                "condition_fact_ids": ["origin"],
            },
        },
        headers=headers,
    )
    assert diff_test_retry.status_code == 201
    assert diff_test_retry.json()["id"] == diff_test.json()["id"]

    diff_sources = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/facts",
        json={**payload, "source_fact_ids": []},
        headers=headers,
    )
    assert diff_sources.status_code == 201
    assert diff_sources.json()["id"] != first.json()["id"]

    reg_art = api_client.post(
        f"/projects/{pid}/artifacts",
        json={
            "kind": "tool_output",
            "media_type": "text/plain",
            "content_base64": base64.b64encode(b"raw evidence").decode("ascii"),
            "redaction": "none",
            "provenance": {},
        },
        headers=headers,
    )
    assert reg_art.status_code == 201
    art_id = reg_art.json()["artifact_id"]
    diff_artifact = api_client.post(
        f"/projects/{pid}/steps/{step['id']}/facts",
        json={**payload, "artifact_ids": [art_id]},
        headers=headers,
    )
    assert diff_artifact.status_code == 201
    assert diff_artifact.json()["id"] != first.json()["id"]
    assert diff_artifact.json()["artifact_ids"] == [art_id]

    # 2. Dispatcher _retry_transient retries 5xx/uncertain on publish_fact, create_finding,
    #    create_capability, and finish_step, and fails fast on 4xx.
    monkeypatch.setattr(execute_task, "TRANSIENT_RETRY_DELAYS", (0.0, 0.0))
    call_counts = {"publish": 0, "finding": 0, "cap": 0, "finish": 0}

    class _FlakyClient:
        def publish_fact(self, *args, **kwargs):
            call_counts["publish"] += 1
            if call_counts["publish"] == 1:
                return ApiResult(599, uncertain=True, text="connection reset")
            return SimpleNamespace(ok=True, data=SimpleNamespace(id="f001"))

        def create_finding(self, *args, **kwargs):
            call_counts["finding"] += 1
            if call_counts["finding"] == 1:
                return ApiResult(503, text="busy")
            return SimpleNamespace(ok=True, status_code=201)

        def create_capability(self, *args, **kwargs):
            call_counts["cap"] += 1
            if call_counts["cap"] == 1:
                return ApiResult(500, text="temporary")
            return SimpleNamespace(ok=True, status_code=201)

        def finish_step(self, *args, **kwargs):
            call_counts["finish"] += 1
            if call_counts["finish"] == 1:
                return ApiResult(502, text="bad gateway")
            return SimpleNamespace(ok=True, status_code=200)

        def release_step(self, *args, **kwargs):
            return SimpleNamespace(ok=True)

    answer_json = json.dumps({
        "accepted": True,
        "data": {
            "description": "Verified RCE and credential.",
            "test_result": "supported",
            "findings": [{
                "kind": "security_vulnerability",
                "title": "RCE",
                "severity": "critical",
                "location": "/api/eval",
                "description": "id=root",
                "verification": "confirmed",
            }],
            "acquired": [{"type": "credential", "scope": "srv01:admin"}],
        },
    })

    class _SimpleMgr:
        def ensure_running(self, pid):
            return pid

        def build_exec_process(self, container, env, argv, **kwargs):
            return SimpleNamespace(
                start=lambda: None,
                communicate=lambda timeout=None: ProcessResult(returncode=0, stdout=answer_json, stderr=""),
            )

    monkeypatch.setattr(
        execute_task,
        "get_driver",
        lambda *a: SimpleNamespace(
            prepare_session=lambda: "s1",
            build_execute=lambda w, p, s: SimpleNamespace(argv=["mock"], session=s),
            extract_response_text=lambda out, err: out,
        ),
    )
    cfg = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1800, recovery_attempts=3)),
    )
    outcome = execute_task.run_execute_task(
        cfg,
        _FlakyClient(),
        _SimpleMgr(),
        SimpleNamespace(project=SimpleNamespace(id="p1"), facts=[]),
        "facts: []\n",
        SimpleNamespace(id="s1", description="Check"),
        SimpleNamespace(type="mock", env={}, name="w1"),
        identity=ExecuteIdentity("e1", 1, 1, "2099-01-01T00:00:00Z"),
    )
    assert outcome == "success"
    assert call_counts == {"publish": 2, "finding": 2, "cap": 2, "finish": 2}

    # 4xx must fail immediately without retry.
    bad_attempts = 0

    def _fail_409():
        nonlocal bad_attempts
        bad_attempts += 1
        return ApiResult(409, text="stale")

    assert execute_task._retry_transient(_fail_409, delays=(0.0, 0.0)).status_code == 409
    assert bad_attempts == 1


def test_execute_timeout_bounds_invariant_and_no_progress_salvage(monkeypatch: pytest.MonkeyPatch) -> None:
    # 1. Invariant: default bash_max=600 < no_progress=720; operator override scales no_progress;
    #    non-finite/invalid env values fall back safely.
    env_def, np_def = execute_task._resolve_execute_timeout_bounds({})
    assert env_def["CAIRN_BASH_TIMEOUT_MAX_SECONDS"] == "600"
    assert np_def == 720.0

    env_hi, np_hi = execute_task._resolve_execute_timeout_bounds({"CAIRN_BASH_TIMEOUT_MAX_SECONDS": "840"})
    assert env_hi["CAIRN_BASH_TIMEOUT_MAX_SECONDS"] == "840"
    assert np_hi == 900.0

    for bad_val in ("inf", "nan", "-10", "abc", "1_000"):
        env_bad, np_bad = execute_task._resolve_execute_timeout_bounds({"CAIRN_BASH_TIMEOUT_MAX_SECONDS": bad_val})
        assert env_bad["CAIRN_BASH_TIMEOUT_MAX_SECONDS"] == "600"
        assert np_bad == 720.0

    # 2. no_progress with completed Pi tool work salvages cleanly; turn-1 no_progress fails fast.
    pi_work_stdout = (
        json.dumps({"type": "session", "id": "sess-np-1"}) + "\n"
        + json.dumps({"type": "tool_execution_end", "toolName": "bash"}) + "\n"
    )
    wrapup_stdout = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": "stop",
            "content": [{"type": "text", "text": json.dumps({
                "accepted": True,
                "data": {"description": "Salvaged partial findings after idle timeout.", "test_result": "inconclusive"},
            })}],
        },
    }) + "\n"
    captured_kwargs: list[dict] = []
    published_descs: list[str] = []
    releases: list[str | None] = []

    class _NpClient:
        def heartbeat_step(self, *args, **kwargs):
            return SimpleNamespace(ok=True, status_code=200)

        def publish_fact(self, pid, sid, desc, *args, **kwargs):
            published_descs.append(desc)
            return SimpleNamespace(ok=True, data=SimpleNamespace(id="f001"))

        def finish_step(self, *args, **kwargs):
            return SimpleNamespace(ok=True, status_code=200)

        def release_step(self, *args):
            releases.append(args[-1])
            return SimpleNamespace(ok=True)

    class _NpManager:
        def __init__(self, results):
            self.results = list(results)

        def ensure_running(self, pid):
            return pid

        def write_text_file(self, *args, **kwargs):
            pass

        def build_exec_process(self, container, env, argv, **kwargs):
            captured_kwargs.append({"env": dict(env), **kwargs})
            res = self.results.pop(0)
            return SimpleNamespace(start=lambda: None, communicate=lambda timeout=None: res)

    wcfg = SimpleNamespace(
        name="pi-np",
        type="pi",
        env={
            "PI_MODEL": "gpt-4o",
            "PI_BASE_URL": "https://api.example.test/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
        },
    )
    cfg = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1800, recovery_attempts=3)),
    )
    proj_ns = SimpleNamespace(project=SimpleNamespace(id="p1"), facts=[])
    step_ns = SimpleNamespace(id="s1", description="Long check")
    identity = ExecuteIdentity("e1", 1, 1, "2099-01-01T00:00:00Z")

    monkeypatch.setattr(execute_task, "get_driver", lambda *a: PiDriver(local=False))
    outcome_salvaged = execute_task.run_execute_task(
        cfg,
        _NpClient(),
        _NpManager([
            ProcessResult(returncode=137, stdout=pi_work_stdout, stderr="", timed_out=True, no_progress=True),
            ProcessResult(returncode=0, stdout=wrapup_stdout, stderr=""),
        ]),
        proj_ns, "facts: []\n", step_ns, wcfg, identity=identity,
    )
    assert outcome_salvaged == "success"
    assert published_descs == ["Salvaged partial findings after idle timeout."]
    assert captured_kwargs[0]["no_progress_seconds"] == 720.0
    assert captured_kwargs[0]["env"]["CAIRN_BASH_TIMEOUT_MAX_SECONDS"] == "600"

    # Turn-1 hang (no completed tool work) must fail fast with no_progress_kill (no wrap-up spawned).
    turn1_mgr = _NpManager([
        ProcessResult(returncode=137, stdout=json.dumps({"type": "session", "id": "sess-np-2"}) + "\n", stderr="", timed_out=True, no_progress=True),
    ])
    outcome_fast_fail = execute_task.run_execute_task(
        cfg, _NpClient(), turn1_mgr, proj_ns, "facts: []\n", step_ns, wcfg, identity=identity,
    )
    assert outcome_fast_fail == "failed"
    assert releases[-1] == "no_progress_kill"


def test_db_journal_mode_env_and_compose_truncate_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sqlite3

    db_file = tmp_path / "journal-test.db"
    monkeypatch.setattr(db, "_db_path", None)
    monkeypatch.setattr(db, "_last_invalid_journal_mode", None)
    monkeypatch.setenv("CAIRN_DB_JOURNAL_MODE", "TRUNCATE")
    db.migrate(db_file)
    with db.get_conn() as conn:
        assert str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "truncate"

    # Unsupported value falls back safely to WAL without SQL injection.
    monkeypatch.setenv("CAIRN_DB_JOURNAL_MODE", "INVALID; DROP TABLE projects;")
    db.migrate(db_file)
    with db.get_conn() as conn:
        assert str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "wal"

    # get_conn() closes its connection even when a PRAGMA fails with OperationalError.
    closed = False

    class _FailingPragmaConn:
        row_factory = None

        def execute(self, sql: str):
            if "journal_mode" in sql:
                raise sqlite3.OperationalError("simulated lock error")

        def rollback(self):
            pass

        def close(self):
            nonlocal closed
            closed = True

    monkeypatch.setenv("CAIRN_DB_JOURNAL_MODE", "TRUNCATE")
    monkeypatch.setattr(db.sqlite3, "connect", lambda *a, **kw: _FailingPragmaConn())
    with pytest.raises(sqlite3.OperationalError, match="simulated lock error"):
        with db.get_conn():
            pass
    assert closed is True

    compose_text = (Path(__file__).resolve().parents[2] / "docker-compose.yaml").read_text(encoding="utf-8")
    assert 'CAIRN_DB_JOURNAL_MODE: "${CAIRN_DB_JOURNAL_MODE:-TRUNCATE}"' in compose_text


def test_prompting_diversity_cap_subbudget_inflight_and_progress_plateau() -> None:
    from cairn.dispatcher.prompting import (
        EXECUTE_UNREF_CAP_FACT_MAX_BYTES,
        _primary_finding_anchor,
        _rank_diverse_findings,
        build_decision_context,
        build_execute_context,
        load_prompt,
    )

    from cairn.server.models import is_informational_finding_kind

    # 1. Anchor normalization handles URIs, Cloud ARNs, IPv6, URL '+', HTTP methods, and root '/'.
    assert _primary_finding_anchor("http://geo.test/api/formatters/ (XSLT RCE)") == "http://geo.test/api/formatters"
    assert _primary_finding_anchor("http://geo.test/api/formatters + /srv/spool") == "http://geo.test/api/formatters"
    assert _primary_finding_anchor("http://[::1]:8080/admin (note)") == "http://[::1]:8080/admin"
    assert _primary_finding_anchor("http://[2001:db8::1]:9090/metrics") == "http://[2001:db8::1]:9090/metrics"
    assert _primary_finding_anchor("[::1]:8080") == "[::1]:8080"
    assert _primary_finding_anchor("smb://10.0.0.1/C$ (admin share)") == "smb://10.0.0.1/c$"
    assert _primary_finding_anchor("ldaps://dc01.example/CN=Users") == "ldaps://dc01.example/cn=users"
    assert _primary_finding_anchor("arn:aws:iam::123456789012:role/Admin (overprivileged)") == "arn:aws:iam::123456789012:role/admin"
    assert _primary_finding_anchor("GET /api/v1/a+b") == "/api/v1/a+b"
    assert _primary_finding_anchor("GET /api/v1/a+c") == "/api/v1/a+c"
    assert _primary_finding_anchor("POST /api/login") == "/api/login"
    assert _primary_finding_anchor("POST /api/users") == "/api/users"
    assert _primary_finding_anchor("/") == "/"
    assert _primary_finding_anchor("和平门服务") == "和平门服务"
    assert _primary_finding_anchor("GN01 + WKSTN01") == "gn01"
    assert _primary_finding_anchor("CN=GroupPolicy_Audit,CN=Templates") == "cn=grouppolicy_audit"
    assert _primary_finding_anchor("CN=GP Management,OU=Groups") == "cn=gp management"
    assert is_informational_finding_kind("observation") is True
    assert is_informational_finding_kind("configuration_observation") is True
    assert is_informational_finding_kind("cloud_service_inventory") is True
    assert is_informational_finding_kind("endpoint_characterization") is True
    assert is_informational_finding_kind("recon_ports") is True
    assert is_informational_finding_kind("service_state") is True
    assert is_informational_finding_kind("network_reachability") is True
    assert is_informational_finding_kind("network_service_mapping") is True
    for real_vuln_kind in (
        "security_vulnerability",
        "user_enumeration",
        "oauth_missing_state",
        "session_state",
        "auth_state",
        "exposed_terraform_state",
        "insecure_object_state",
        "path_mapping",
        "weak_certificate_mapping",
        "insecure_role_mapping",
        "ssrf_reachability",
    ):
        assert is_informational_finding_kind(real_vuln_kind) is False, real_vuln_kind
    import time as _time
    t_anchor = _time.perf_counter()
    assert _primary_finding_anchor("a" + (" " * 20_000) + "b") == "a b"
    assert (_time.perf_counter() - t_anchor) < 0.2
    assert _rank_diverse_findings([], limit=5) == []
    assert _rank_diverse_findings([SimpleNamespace(severity="high", location="/a")], limit=0) == []
    assert _rank_diverse_findings([SimpleNamespace(severity="high", location="/a")], limit=-1) == []

    # 2. Execute # Confirmed Findings collapses 10 duplicate criticals to 1 representative (+9 similar),
    #    retains 3 newest distinct lower-severity breakthroughs, and sub-budgets prose-scoped cap facts.
    dup_criticals = [
        Finding(
            id=f"v{i:03d}",
            project_id="p_div",
            fact_id=f"f{i:03d}",
            kind="security_vulnerability",
            severity="critical",
            title=f"Formatter RCE #{i}",
            location=(
                f"http://geo.test/api/formatters"
                + ("/" if i % 2 == 0 else "")
                + (f" (note {i})" if i > 3 else "")
            ),
            verification="confirmed",
            description="Pre-auth RCE",
            created_at=f"2026-01-01T00:{i:02d}:00Z",
        )
        for i in range(1, 11)
    ]
    distinct_highs = [
        Finding(
            id=f"v{10 + i:03d}",
            project_id="p_div",
            fact_id=f"f{10 + i:03d}",
            kind="security_vulnerability",
            severity="high",
            title=f"Distinct High #{i}",
            location=f"POST /api/service/{i}",
            verification="confirmed",
            description="Distinct issue",
            created_at=f"2026-01-01T01:{i:02d}:00Z",
        )
        for i in range(1, 14)
    ]
    newest_mediums = [
        Finding(
            id=f"v{30 + i:03d}",
            project_id="p_div",
            fact_id=f"f{30 + i:03d}",
            kind="security_vulnerability",
            severity="medium",
            title=f"Late Pivot Medium #{i}",
            location=f"/internal/bus/{i}",
            verification="confirmed",
            description="Late breakthrough",
            created_at=f"2026-01-01T02:{i:02d}:00Z",
        )
        for i in range(1, 4)
    ]
    facts = [Fact(id="origin", description="10.0.0.1")] + [
        Fact(
            id=f"f{i:03d}",
            description=(f"Fact {i} payload " + ("X" * 3500) + f"\n[Full output: artifact/art_{i:032x}]"),
            kind="observation",
            test_result="supported",
            created_at=f"2026-01-01T00:{i:02d}:00Z",
        )
        for i in range(1, 35)
    ]
    prose_caps = [
        SimpleNamespace(
            type="credential",
            value_ref=f"f{i:03d}",
            source_fact_id=f"f{i:03d}",
            scope=f"long prose scope number {i} for service instance",
        )
        for i in range(1, 21)
    ]
    proj_div = ProjectDetail(
        project=ProjectMeta(id="p_div", title="Diversity", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=facts,
        steps=[
            Step(id="s001", from_=["origin"], description="Active step", creator="planner", worker="w1", created_at="2026-01-01T03:00:00Z"),
            Step(id="s002", from_=["origin"], description="Queued step", creator="planner", worker=None, created_at="2026-01-01T03:01:00Z"),
            Step(id="s003", from_=["origin"], description="Stalled step", creator="planner", worker=None, failure_count=3, created_at="2026-01-01T03:02:00Z"),
        ],
        goals=[Goal(id="g001", description="Assess target", created_at="2026-01-01T00:00:00Z")],
        findings=[*dup_criticals, *distinct_highs, *newest_mediums],
        hints=[],
    )
    exec_ctx = build_execute_context(proj_div, proj_div.steps[0], capabilities=prose_caps)
    findings_block = exec_ctx.split("# Confirmed Findings", 1)[1].split("# Relevant Facts", 1)[0]
    relevant_block = exec_ctx.split("# Relevant Facts", 1)[1]
    assert findings_block.count("Formatter RCE #") == 1
    assert "(+9 similar)" in findings_block
    assert "Late Pivot Medium #1" in findings_block
    assert "Late Pivot Medium #2" in findings_block
    assert "Late Pivot Medium #3" in findings_block
    # Unreferenced capability facts stay strictly bounded (<=8 facts & <=20KB) with artifact pointers intact.
    assert "f001 [" not in relevant_block
    assert f"artifact/art_{20:032x}" in relevant_block
    assert len(exec_ctx.encode("utf-8")) < 60_000
    assert EXECUTE_UNREF_CAP_FACT_MAX_BYTES == 20 * 1024

    # 2b. Isolated 'other' capability exclusion + full <=4000-char preservation for unreferenced cap facts.
    isolated_caps = [
        SimpleNamespace(type="credential", value_ref="f005", source_fact_id="f005", scope="svc:cred"),
        SimpleNamespace(type="other", value_ref="f006", source_fact_id="f006", scope="svc:note"),
    ]
    exec_iso = build_execute_context(proj_div, proj_div.steps[0], capabilities=isolated_caps)
    iso_relevant = exec_iso.split("# Relevant Facts", 1)[1]
    assert "[other] source: f006" in exec_iso.split("# Project:", 1)[0]
    assert "- f005 [" in iso_relevant
    assert ("X" * 3500) in iso_relevant
    assert f"artifact/art_{5:032x}" in iso_relevant
    assert "- f006 [" not in iso_relevant

    # 2b2. Tight byte budgets (8 KiB / 16 KiB) fit unreferenced capability facts via byte-aware
    #      pointer-preserving compaction instead of silently dropping them to 0 shown.
    for tight_cap_limit in (8192, 16384):
        tight_cap_ctx = build_execute_context(
            proj_div, proj_div.steps[0], byte_limit=tight_cap_limit, capabilities=[isolated_caps[0]],
        )
        tight_rel = tight_cap_ctx.split("# Relevant Facts", 1)[1]
        assert "- f005 [" in tight_rel
        assert f"artifact/art_{5:032x}" in tight_rel

    # 2c. Tight findings_slice_limit computes truthful (+N similar) against the ACTUAL fitted subset.
    tight_dup_proj = ProjectDetail(
        project=ProjectMeta(id="p_tdup", title="TightDup", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="10.0.0.1")],
        steps=[Step(id="s001", from_=["origin"], description="Step", creator="planner", worker="w1", created_at="2026-01-01T00:00:00Z")],
        goals=[Goal(id="g001", description="Check", created_at="2026-01-01T00:00:00Z")],
        findings=[
            Finding(
                id=f"vd{i:02d}",
                project_id="p_tdup",
                kind="security_vulnerability",
                severity="critical",
                title=f"SameEndpoint #{i}",
                location="http://a.test/x",
                verification="confirmed",
                description="D" * 350,
                created_at=f"2026-01-01T00:{i:02d}:00Z",
            )
            for i in range(1, 13)
        ],
        hints=[],
    )
    tight_dup_ctx = build_execute_context(tight_dup_proj, tight_dup_proj.steps[0], byte_limit=8192)
    tight_fblock = tight_dup_ctx.split("# Confirmed Findings", 1)[1].split("# Relevant Facts", 1)[0]
    shown_same = tight_fblock.count("SameEndpoint #")
    assert 1 <= shown_same < 12
    assert f"(+{12 - shown_same} similar)" in tight_fblock

    # 3. Decide excludes stalled steps from queued count (reporting stalled separately) and emits
    #    # Progress only after >=6 stagnant facts.
    dec_ctx_active = build_decision_context(proj_div, capabilities=prose_caps, worker_capacity=(2, 4))
    assert "# Worker capacity: 2 of 4 execute slots free now (1 claimed, 1 ready queued, 1 stalled)" in dec_ctx_active
    assert "# Progress:" not in dec_ctx_active

    stagnant_facts = [Fact(id="origin", description="10.0.0.1")] + [
        Fact(id="f001", description="Initial finding", created_at="2026-01-01T00:01:00Z"),
        *[
            Fact(id=f"f{i:03d}", description=f"Stagnant probe {i}", kind="negative_result", test_result="not_observed", created_at=f"2026-01-01T00:{i:02d}:00Z")
            for i in range(2, 9)
        ],
    ]
    stagnant_proj = ProjectDetail(
        project=ProjectMeta(id="p_stag", title="Plateau", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=stagnant_facts,
        steps=[],
        goals=[Goal(id="g001", description="Assess target", created_at="2026-01-01T00:00:00Z")],
        findings=[
            Finding(id="v001", project_id="p_stag", fact_id="f001", kind="security_vulnerability", severity="high", title="Real Vuln", verification="confirmed", description="Confirmed", created_at="2026-01-01T00:01:00Z"),
            Finding(id="v002", project_id="p_stag", fact_id="f008", kind="security_vulnerability", severity="info", title="Info Banner", verification="confirmed", description="Info only", created_at="2026-01-01T00:08:00Z"),
            Finding(id="v003", project_id="p_stag", fact_id="f007", kind="security_vulnerability", severity="high", title="Unverified Guess", verification="unverified", description="Unverified", created_at="2026-01-01T00:07:00Z"),
        ],
        hints=[],
    )
    dec_ctx_stag = build_decision_context(
        stagnant_proj,
        capabilities=[SimpleNamespace(type="other", value_ref="f006", source_fact_id="f006", scope="note")],
    )
    assert "# Progress: 0 new actionable findings or capabilities in the last 7 facts" in dec_ctx_stag

    # 4. Tight prompt discipline & AGENTS.md shared-container hygiene.
    decide_prompt = load_prompt("default", "decide.md")
    execute_prompt = load_prompt("default", "execute.md")
    assert len(decide_prompt.split()) <= 565
    assert len(execute_prompt.split()) <= 600
    assert "internal/local interfaces" in decide_prompt
    assert "third-party notes or tags" in decide_prompt
    assert "destructive/credential-resetting Steps" in decide_prompt
    assert "secondary reference" in execute_prompt
    assert "Prefer additive over destructive actions" in execute_prompt
    assert "read-only" not in execute_prompt.lower()
    assert "unless directly required for the Goal" in execute_prompt
    agents_md = (Path(__file__).resolve().parents[2] / "container-exegol" / "AGENTS.md").read_text(encoding="utf-8")
    assert "CPU-heavy" in agents_md
    kali_agents_md = (Path(__file__).resolve().parents[2] / "container" / "AGENTS.md").read_text(encoding="utf-8")
    assert "CPU-heavy" in kali_agents_md
    assert "未填写" not in kali_agents_md


def test_pi_thinking_level_passed_across_modes_and_validated(tmp_path: Path) -> None:
    from pydantic import ValidationError

    from cairn.dispatcher.config import DispatchConfig, WorkerConfig
    from cairn.dispatcher.workers.adapters.pi import PiDriver

    base_env = {
        "PI_MODEL": "rits/deepseek",
        "PI_BASE_URL": "https://example.invalid/v1",
        "PI_API_KEY": "sk-test",
        "PI_PROVIDER_API": "openai-completions",
        "PI_CODING_AGENT_DIR": str(tmp_path / "agent"),
    }

    worker_high = WorkerConfig(
        name="w-high",
        type="pi",
        task_types=["decide", "execute"],
        max_running=1,
        priority=0,
        env={**base_env, "PI_THINKING_LEVEL": "HIGH"},
    )
    for driver, methods in (
        (PiDriver(local=False), ("build_execute", "build_decide", "build_finalize")),
        (PiDriver(local=True), ("build_execute", "build_decide", "build_finalize")),
    ):
        for method in methods:
            res = getattr(driver, method)(worker_high, "prompt", "sess-1" if method == "build_finalize" else None, project_id="proj_test", execution_id="exec_test")
            idx = res.argv.index("--thinking")
            assert res.argv[idx + 1] == "high"

    # Native local mode (without custom provider) also honors PI_THINKING_LEVEL.
    native_worker = WorkerConfig(
        name="w-native",
        type="pi",
        task_types=["execute"],
        max_running=1,
        priority=0,
        env={"PI_MODEL": "deepseek/deepseek-flash", "PI_THINKING_LEVEL": "high", "PI_CODING_AGENT_DIR": str(tmp_path / "native")},
    )
    native_res = PiDriver(local=True).build_execute(native_worker, "prompt", None)
    assert native_res.argv[native_res.argv.index("--thinking") + 1] == "high"

    # Unset or unresolved placeholder omits --thinking.
    for extra_env in ({}, {"PI_THINKING_LEVEL": ""}, {"PI_THINKING_LEVEL": "${PI_THINKING_LEVEL}"}):
        w = WorkerConfig(
            name="w-none",
            type="pi",
            task_types=["execute"],
            max_running=1,
            priority=0,
            env={**base_env, **extra_env},
        )
        assert "--thinking" not in PiDriver(local=False).build_execute(w, "prompt", None, project_id="proj_test", execution_id="exec_test").argv

    # Invalid value rejected by config validation and PiDriver directly.
    with pytest.raises(ValidationError, match="PI_THINKING_LEVEL"):
        WorkerConfig(
            name="w-bad",
            type="pi",
            task_types=["execute"],
            max_running=1,
            priority=0,
            env={**base_env, "PI_THINKING_LEVEL": "ultra"},
        )
    bad_worker = WorkerConfig.model_construct(name="w-bad2", type="pi", env={**base_env, "PI_THINKING_LEVEL": "ultra"})
    with pytest.raises(ValueError, match="PI_THINKING_LEVEL"):
        PiDriver(local=False).build_execute(bad_worker, "prompt", None, project_id="proj_test", execution_id="exec_test")

    # Repo default dispatch templates configure xhigh thinking level cleanly.
    repo_root = Path(__file__).resolve().parents[2]
    for template_rel in ("dispatch.yaml", "cairn/dispatch.local.example.yaml"):
        repo_cfg = DispatchConfig.load(repo_root / template_rel)
        assert all(w.env.get("PI_THINKING_LEVEL") == "xhigh" for w in repo_cfg.workers)

    # xhigh/max unlock Pi's thinkingLevelMap in models.json (container & custom local),
    # while high/unset and non-reasoning models omit thinkingLevelMap.
    for level in ("xhigh", "MAX"):
        expected = level.lower()
        w_ext = WorkerConfig(
            name=f"w-{expected}",
            type="pi",
            task_types=["execute"],
            max_running=1,
            priority=0,
            env={
                **base_env,
                "PI_CODING_AGENT_DIR": str(tmp_path / f"agent-{expected}"),
                "PI_MODEL_REASONING": "true",
                "PI_THINKING_LEVEL": level,
            },
        )
        c_res = PiDriver(local=False).build_execute(w_ext, "prompt", None, project_id="proj_test", execution_id="exec_test")
        assert c_res.argv[c_res.argv.index("--thinking") + 1] == expected
        c_models_raw = next(v for k, v in c_res.files.items() if k.endswith("/models.json"))
        c_model = json.loads(c_models_raw)["providers"]["cairn"]["models"][0]
        assert c_model["reasoning"] is True
        assert c_model["thinkingLevelMap"] == {expected: expected}

        l_res = PiDriver(local=True).build_execute(w_ext, "prompt", None)
        assert l_res.argv[l_res.argv.index("--thinking") + 1] == expected
        l_model = json.loads((tmp_path / f"agent-{expected}" / "models.json").read_text(encoding="utf-8"))["providers"]["cairn"]["models"][0]
        assert l_model["thinkingLevelMap"] == {expected: expected}

    w_high_reasoning = WorkerConfig(
        name="w-high-r",
        type="pi",
        task_types=["execute"],
        max_running=1,
        priority=0,
        env={**base_env, "PI_MODEL_REASONING": "true", "PI_THINKING_LEVEL": "high"},
    )
    high_model = json.loads(PiDriver._models_json(w_high_reasoning))["providers"]["cairn"]["models"][0]
    assert high_model["reasoning"] is True
    assert "thinkingLevelMap" not in high_model

    w_no_reasoning = WorkerConfig(
        name="w-no-r",
        type="pi",
        task_types=["execute"],
        max_running=1,
        priority=0,
        env={**base_env, "PI_MODEL_REASONING": "false", "PI_THINKING_LEVEL": "max"},
    )
    no_r_model = json.loads(PiDriver._models_json(w_no_reasoning))["providers"]["cairn"]["models"][0]
    assert "reasoning" not in no_r_model
    assert "thinkingLevelMap" not in no_r_model

    # Per-role overrides (PI_DECIDE_THINKING_LEVEL / PI_EXECUTE_THINKING_LEVEL) override
    # PI_THINKING_LEVEL per task, keep models.json race-free across concurrent roles, and validate cleanly.
    w_split = WorkerConfig(
        name="w-split",
        type="pi",
        task_types=["decide", "execute"],
        max_running=2,
        priority=0,
        env={
            **base_env,
            "PI_CODING_AGENT_DIR": str(tmp_path / "agent-split"),
            "PI_MODEL_REASONING": " true ",
            "PI_THINKING_LEVEL": "xhigh",
            "PI_DECIDE_THINKING_LEVEL": "HIGH",
        },
    )
    for driver in (PiDriver(local=False), PiDriver(local=True)):
        dec_res = driver.build_decide(w_split, "prompt", None, project_id="proj_test", execution_id="exec_test")
        exe_res = driver.build_execute(w_split, "prompt", None, project_id="proj_test", execution_id="exec_test")
        fin_res = driver.build_finalize(w_split, "prompt", "sess-1", project_id="proj_test", execution_id="exec_test")
        assert dec_res.argv[dec_res.argv.index("--thinking") + 1] == "high"
        assert exe_res.argv[exe_res.argv.index("--thinking") + 1] == "xhigh"
        assert fin_res.argv[fin_res.argv.index("--thinking") + 1] == "xhigh"
    dec_files = PiDriver(local=False).build_decide(w_split, "prompt", None, project_id="proj_test", execution_id="exec_test").files
    exe_files = PiDriver(local=False).build_execute(w_split, "prompt", None, project_id="proj_test", execution_id="exec_test").files
    dec_mj = next(v for k, v in dec_files.items() if k.endswith("/models.json"))
    exe_mj = next(v for k, v in exe_files.items() if k.endswith("/models.json"))
    assert dec_mj == exe_mj
    assert json.loads(exe_mj)["providers"]["cairn"]["models"][0]["thinkingLevelMap"] == {"xhigh": "xhigh"}

    # Native local mode honors role-specific overrides (including explicit 'off') and fallback on blank/placeholder.
    w_native_split = WorkerConfig(
        name="w-native-split",
        type="pi",
        task_types=["decide", "execute"],
        max_running=1,
        priority=0,
        env={
            "PI_MODEL": "deepseek/deepseek-flash",
            "PI_THINKING_LEVEL": "high",
            "PI_DECIDE_THINKING_LEVEL": "off",
            "PI_EXECUTE_THINKING_LEVEL": "${PI_EXECUTE_THINKING_LEVEL}",
            "PI_CODING_AGENT_DIR": str(tmp_path / "native-split"),
        },
    )
    n_dec = PiDriver(local=True).build_decide(w_native_split, "prompt", None)
    n_exe = PiDriver(local=True).build_execute(w_native_split, "prompt", None)
    assert n_dec.argv[n_dec.argv.index("--thinking") + 1] == "off"
    assert n_exe.argv[n_exe.argv.index("--thinking") + 1] == "high"

    # Dual extended role levels without PI_THINKING_LEVEL unlock both in thinkingLevelMap.
    w_dual_ext = WorkerConfig(
        name="w-dual-ext",
        type="pi",
        task_types=["decide", "execute"],
        max_running=1,
        priority=0,
        env={
            **base_env,
            "PI_MODEL_REASONING": "true",
            "PI_DECIDE_THINKING_LEVEL": "xhigh",
            "PI_EXECUTE_THINKING_LEVEL": "max",
        },
    )
    dual_model = json.loads(PiDriver._models_json(w_dual_ext))["providers"]["cairn"]["models"][0]
    assert dual_model["thinkingLevelMap"] == {"max": "max", "xhigh": "xhigh"}
    assert PiDriver(local=False).build_decide(w_dual_ext, "prompt", None, project_id="proj_test", execution_id="exec_test").argv[
        PiDriver(local=False).build_decide(w_dual_ext, "prompt", None, project_id="proj_test", execution_id="exec_test").argv.index("--thinking") + 1
    ] == "xhigh"
    assert PiDriver(local=False).build_execute(w_dual_ext, "prompt", None, project_id="proj_test", execution_id="exec_test").argv[
        PiDriver(local=False).build_execute(w_dual_ext, "prompt", None, project_id="proj_test", execution_id="exec_test").argv.index("--thinking") + 1
    ] == "max"

    # Invalid role-specific values rejected by both config validation and PiDriver directly.
    for role_key, method in (
        ("PI_DECIDE_THINKING_LEVEL", "build_decide"),
        ("PI_EXECUTE_THINKING_LEVEL", "build_execute"),
    ):
        with pytest.raises(ValidationError, match=role_key):
            WorkerConfig(
                name="w-bad-role",
                type="pi",
                task_types=["decide", "execute"],
                max_running=1,
                priority=0,
                env={**base_env, role_key: "extreme"},
            )
        bad_role_worker = WorkerConfig.model_construct(name="w-bad-role2", type="pi", env={**base_env, role_key: "extreme"})
        with pytest.raises(ValueError, match=role_key):
            getattr(PiDriver(local=False), method)(bad_role_worker, "prompt", None, project_id="proj_test", execution_id="exec_test")


def test_decision_context_stability_header_and_recent_execution_error_visibility() -> None:
    from cairn.dispatcher.prompting import build_decision_context, fact_relevance_score

    # 1) Healthy project with one ancient execution_error: NO # Stability header, old error still penalized.
    healthy_facts = [
        Fact(id="origin", description="target", created_at="2026-01-01T00:00:00Z"),
        Fact(id="f_old_err", description="Old transient tool error", kind="execution_error", created_at="2026-01-01T00:01:00Z"),
        *[
            Fact(
                id=f"f_ok_{i:02d}",
                description=f"Healthy observation {i}",
                kind="observation" if i == 1 else "negative_result",
                test_result="supported" if i == 1 else "not_observed",
                created_at=f"2026-01-01T00:{i + 2:02d}:00Z",
            )
            for i in range(1, 10)
        ],
    ]
    healthy_proj = ProjectDetail(
        project=ProjectMeta(id="proj_healthy", title="Healthy", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=healthy_facts,
        steps=[],
        goals=[Goal(id="g001", description="Audit target", created_at="2026-01-01T00:00:00Z")],
        hints=[],
    )
    healthy_ctx = build_decision_context(healthy_proj)
    assert "# Stability:" not in healthy_ctx
    assert fact_relevance_score(healthy_facts[1], [], healthy_proj.goals, set(), set(), set()) == -30

    # 2) Recent execution_error cluster + failing open steps + inconclusive cluster:
    #    # Stability header appears AND newest <=3 recent errors outrank stale observations,
    #    while an ancient error outside the recent window remains penalized below stale observations.
    degraded_facts = [
        Fact(id="origin", description="target", created_at="2026-01-01T00:00:00Z"),
        Fact(id="f_ancient_err", description="Ancient tool error", kind="execution_error", created_at="2026-01-01T00:00:30Z"),
        Fact(id="f_stale_obs", description="Stale neutral note", kind="observation", created_at="2026-01-01T00:01:00Z"),
        *[
            Fact(
                id=f"f_mid_{i}",
                description=f"Middle probe {i}",
                kind="observation",
                created_at=f"2026-01-01T00:{2 + i:02d}:00Z",
            )
            for i in range(1, 6)
        ],
        *[
            Fact(
                id=f"f_inc_{i}",
                description=f"Inconclusive target probe {i}",
                kind="observation",
                test_result="inconclusive",
                created_at=f"2026-01-01T00:{10 + i:02d}:00Z",
            )
            for i in range(1, 5)
        ],
        Fact(id="f_err_1", description="Timeout waiting for service A", kind="execution_error", created_at="2026-01-01T00:20:00Z"),
        Fact(id="f_err_2", description="Connection reset on service A", kind="execution_error", created_at="2026-01-01T00:21:00Z"),
    ]
    failing_steps = [
        Step(
            id="s_fail_1", from_=["origin"], description="Probe A", creator="planner",
            created_at="2026-01-01T00:10:00Z", failure_count=1, failure_reason="timeout",
        ),
        Step(
            id="s_fail_2", from_=["origin"], description="Probe B", creator="planner",
            created_at="2026-01-01T00:11:00Z", failure_count=2, failure_reason="no_progress_kill",
        ),
    ]
    degraded_proj = ProjectDetail(
        project=ProjectMeta(id="proj_degraded", title="Degraded", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=degraded_facts,
        steps=failing_steps,
        goals=[Goal(id="g001", description="Audit target", created_at="2026-01-01T00:00:00Z")],
        hints=[],
    )
    degraded_ctx = build_decision_context(degraded_proj)
    assert "# Stability:" in degraded_ctx
    assert "2 execution_error in last 6 facts" in degraded_ctx
    assert "4/6 recent facts inconclusive" in degraded_ctx
    assert "2 open steps with failures" in degraded_ctx
    # Recent errors outrank stale neutral observations, while ancient errors stay penalized below them.
    assert degraded_ctx.index("f_err_2") < degraded_ctx.index("f_stale_obs")
    assert degraded_ctx.index("f_err_1") < degraded_ctx.index("f_stale_obs")
    assert degraded_ctx.index("f_stale_obs") < degraded_ctx.index("f_ancient_err")

    # 3) Verify <=3 cap on recent_error_fact_ids: with 4 execution_errors inside the recent 8-fact
    #    window, only the 3 newest get +15 above f_stale_obs; the 4th falls back to -30 below it.
    four_err_facts = [
        Fact(id="origin", description="target", created_at="2026-01-01T00:00:00Z"),
        Fact(id="f_stale_obs", description="Stale neutral note", kind="observation", created_at="2026-01-01T00:01:00Z"),
        *[
            Fact(
                id=f"f_fill_{i}",
                description=f"Filler obs {i}",
                kind="observation",
                created_at=f"2026-01-01T00:{2 + i:02d}:00Z",
            )
            for i in range(1, 9)
        ],
        Fact(id="f_e1_oldest_recent", description="Err 1", kind="execution_error", created_at="2026-01-01T00:20:00Z"),
        Fact(id="f_e2", description="Err 2", kind="execution_error", created_at="2026-01-01T00:21:00Z"),
        Fact(id="f_e3", description="Err 3", kind="execution_error", created_at="2026-01-01T00:22:00Z"),
        Fact(id="f_e4_newest", description="Err 4", kind="execution_error", created_at="2026-01-01T00:23:00Z"),
    ]
    four_err_proj = ProjectDetail(
        project=ProjectMeta(id="proj_4err", title="4Err", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=four_err_facts,
        steps=[],
        goals=[Goal(id="g001", description="Audit target", created_at="2026-01-01T00:00:00Z")],
        hints=[],
    )
    four_err_ctx = build_decision_context(four_err_proj)
    assert four_err_ctx.index("f_e4_newest") < four_err_ctx.index("f_stale_obs")
    assert four_err_ctx.index("f_e3") < four_err_ctx.index("f_stale_obs")
    assert four_err_ctx.index("f_e2") < four_err_ctx.index("f_stale_obs")
    assert four_err_ctx.index("f_stale_obs") < four_err_ctx.index("f_e1_oldest_recent")


def test_default_prompts_and_agents_preserve_target_availability_without_overfit() -> None:
    from cairn.dispatcher.prompting import load_prompt

    decide_text = load_prompt("default", "decide.md")
    execute_text = load_prompt("default", "execute.md")
    repo_root = Path(__file__).resolve().parents[2]
    agents_texts = [
        (repo_root / "container" / "AGENTS.md").read_text(encoding="utf-8"),
        (repo_root / "container-exegol" / "AGENTS.md").read_text(encoding="utf-8"),
    ]

    assert "# Stability" in decide_text
    assert "bottleneck" in decide_text.lower()
    assert "target availability" in execute_text.lower()
    assert "stop active scanners/polling/retry loops before returning" in execute_text.lower()
    for agents_text in agents_texts:
        assert "never leave unattended active polling, scanning, or auto-retry loops" in agents_text.lower()

    # Ensure zero lab/stack-specific overfitting crept into universal prompts.
    combined = "\n".join([decide_text, execute_text, *agents_texts]).lower()
    for forbidden in ("geonetwork", "jetty", "xslt", "dbcp", "redeye", "rocketchat"):
        assert forbidden not in combined


def test_default_dispatch_templates_use_65536_max_tokens_and_decide_high() -> None:
    from cairn.dispatcher.config import DispatchConfig

    repo_root = Path(__file__).resolve().parents[2]
    for template_rel in ("dispatch.yaml", "cairn/dispatch.local.example.yaml"):
        cfg = DispatchConfig.load(repo_root / template_rel)
        assert all(w.env.get("PI_MODEL_MAX_TOKENS") == "65536" for w in cfg.workers)
        assert all(w.env.get("PI_THINKING_LEVEL") == "xhigh" for w in cfg.workers)
        assert all(w.env.get("PI_DECIDE_THINKING_LEVEL") == "high" for w in cfg.workers)

    root_cfg = DispatchConfig.load(repo_root / "dispatch.yaml")
    assert root_cfg.runtime.max_workers == 13
    assert root_cfg.runtime.max_project_workers == 12
    assert root_cfg.tasks.decide.max_steps == 16
    assert len(root_cfg.workers) == 13
    decide_only = [w for w in root_cfg.workers if w.task_types == ["decide"]]
    execute_only = [w for w in root_cfg.workers if w.task_types == ["execute"]]
    assert len(decide_only) == 1 and decide_only[0].name == "decide-1"
    assert len(execute_only) == 12



def test_timeout_wrapup_repairs_unescaped_quote_json_and_preserves_findings() -> None:
    from cairn.dispatcher.runtime.process import ProcessResult
    from cairn.dispatcher.tasks import execute as execute_task
    from cairn.dispatcher.workers.adapters.pi import PiDriver

    pi_session_stdout = json.dumps({"type": "session", "id": "sess-wrap-repair"}) + "\n"
    malformed_wrapup_text = (
        '{"accepted": true, "data": {"description": "Protocol probe got immediate `EOF` '
        '("Invalid packet CRC"); valid frame accepted.", "test_result": "supported", '
        '"findings": [{"kind": "security_vulnerability", "title": "Unauthenticated Internal Bus", '
        '"severity": "high", "location": "127.0.0.1:43319", "description": "Accepts unauth packets", '
        '"verification": "confirmed", "verification_detail": "CRC check observed"}], '
        '"acquired": [{"type": "exploit", "scope": "127.0.0.1:43319"}]}}'
    )
    repaired_wrapup_text = json.dumps({
        "accepted": True,
        "data": {
            "description": 'Protocol probe got immediate `EOF` ("Invalid packet CRC"); valid frame accepted.',
            "test_result": "supported",
            "findings": [{
                "kind": "security_vulnerability",
                "title": "Unauthenticated Internal Bus",
                "severity": "high",
                "location": "127.0.0.1:43319",
                "description": "Accepts unauth packets",
                "verification": "confirmed",
                "verification_detail": "CRC check observed",
            }],
            "acquired": [{"type": "exploit", "scope": "127.0.0.1:43319"}],
        },
    })

    def _pi_msg(text: str) -> str:
        return json.dumps({
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "stop",
                "content": [{"type": "text", "text": text}],
            },
        }) + "\n"

    class _SeqManager:
        def __init__(self, responses: list[str]) -> None:
            self.responses = list(responses)
            self.calls = 0

        def write_text_file(self, *args, **kwargs):
            pass

        def build_exec_process(self, *args, **kwargs):
            self.calls += 1
            out = self.responses.pop(0) if self.responses else ""
            return SimpleNamespace(
                start=lambda: None,
                communicate=lambda timeout=None: ProcessResult(returncode=0, stdout=out, stderr=""),
            )

    wcfg = SimpleNamespace(
        name="pi-repair",
        type="pi",
        env={
            "PI_MODEL": "gpt-4o",
            "PI_BASE_URL": "https://api.example.test/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
        },
    )
    heartbeats = [0]
    mgr = _SeqManager([_pi_msg(malformed_wrapup_text), _pi_msg(repaired_wrapup_text)])
    salvaged = execute_task._salvage_timed_out_execute(
        PiDriver(local=False),
        mgr,
        "ctr-1",
        wcfg,
        {},
        None,
        SimpleNamespace(session="sess-wrap-repair"),
        ProcessResult(returncode=124, stdout=pi_session_stdout, stderr="", timed_out=True),
        lambda: heartbeats.__setitem__(0, heartbeats[0] + 1),
        None,
        "proj_rep",
        "s058",
        execution_id="exec-repair",
    )
    assert salvaged is not None
    kind, data = salvaged
    assert kind == "fact"
    assert mgr.calls == 2
    assert heartbeats[0] == 2  # Once before wrap-up, once before 1-shot repair.
    assert data["test_result"] == "supported"
    assert '"Invalid packet CRC"' in data["description"]
    assert len(data["findings"]) == 1
    assert data["findings"][0]["title"] == "Unauthenticated Internal Bus"
    assert data["acquired"] == [{"type": "exploit", "scope": "127.0.0.1:43319"}]

    # If the 1-shot repair turn ALSO returns malformed JSON, it does NOT recurse further
    # and falls back losslessly to Turn 1 raw narrative with inconclusive test_result.
    mgr_fail = _SeqManager([_pi_msg(malformed_wrapup_text), _pi_msg(malformed_wrapup_text)])
    fallback = execute_task._salvage_timed_out_execute(
        PiDriver(local=False),
        mgr_fail,
        "ctr-1",
        wcfg,
        {},
        None,
        SimpleNamespace(session="sess-wrap-repair"),
        ProcessResult(returncode=124, stdout=pi_session_stdout, stderr="", timed_out=True),
        None,
        None,
        "proj_rep",
        "s058",
        execution_id="exec-repair",
    )
    assert fallback is not None
    assert mgr_fail.calls == 2  # Strictly bounded to 1 repair turn.
    fb_kind, fb_data = fallback
    assert fb_kind == "fact"
    assert fb_data["test_result"] == "inconclusive"
    assert "Invalid packet CRC" in fb_data["description"]
