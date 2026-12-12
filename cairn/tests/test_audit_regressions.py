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
from cairn.dispatcher.tasks import decide as decide_task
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

    with pytest.raises(ValueError, match="duplicates"):
        validate_execute_payload({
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
    loop.last_decided = {}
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
