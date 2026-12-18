import json
import os
from pathlib import Path

import pytest

from cairn.server.routers import web_api

FIXTURE = Path(__file__).parent / "fixtures" / "worker_session.jsonl"


@pytest.fixture(autouse=True)
def _configured_empty_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from cairn.server import db

    db_path = tmp_path / "autouse-empty.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)


def _write_jsonl(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{json.dumps(record)}\n" for record in records), encoding="utf-8")


def _install_fixture(tmp_path: Path, worker: str = "worker-a") -> Path:
    target = tmp_path / worker / "sessions" / "fixture.jsonl"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    return target


def test_worker_session_parses_real_pi_jsonl_fields(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    _install_fixture(tmp_path)

    result = web_api.worker_session("worker-a")
    events = result["events"]
    thinking = next(event for event in events if event["kind"] == "thinking")
    call = next(event for event in events if event["kind"] == "tool_call")
    tool_result = next(event for event in events if event["kind"] == "tool_result")

    assert result["session_file"] == "fixture.jsonl"
    assert result["session_started_at"] == "2026-12-10T12:00:00Z"
    assert result["model"] == "DeepSeek-V4.1-Flash"
    assert result["thinking_level"] == "high"
    assert thinking["text"] == "I should check the log."
    assert thinking["timestamp"] == "2026-12-10T12:00:03Z"
    assert thinking["durationMs"] == 3000
    assert call["command"] == "sleep 43; tail -1 log"
    assert call["arguments"] == {"command": "sleep 43; tail -1 log"}
    assert call["toolCallId"] == "call-1"
    assert tool_result["toolName"] == "bash"
    assert tool_result["toolCallId"] == "call-1"
    assert tool_result["isError"] is False
    assert tool_result["durationMs"] == 43000
    assert tool_result["timestamp"] == "2026-12-10T12:00:46Z"
    assert all(event["id"].count(":") == 1 for event in events)


def test_worker_session_extracts_progress_from_result_tail(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    _install_fixture(tmp_path)

    result = web_api.worker_session("worker-a")
    tool_result = next(event for event in result["events"] if event["kind"] == "tool_result")
    progress = tool_result["progress"]

    assert progress["done"] == 196713
    assert progress["total"] == 1108932
    assert progress["rate_per_s"] == 622.4
    assert progress["percent"] == pytest.approx(17.7)
    assert "[.] 196713/1108932 622.4/s" in tool_result["tail"]
    assert "banner line 1" not in tool_result["tail"]
    assert tool_result["truncated"] is True
    assert result["progress"]["done"] == 196713
    assert result["progress"]["observed_at"] == "2026-12-10T12:00:46Z"


def test_worker_session_derives_tool_running_phase_and_current_action(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    records = [json.loads(line) for line in FIXTURE.read_text(encoding="utf-8").splitlines()][:-1]
    _write_jsonl(tmp_path / "worker-b" / "sessions" / "running.jsonl", records)

    result = web_api.worker_session("worker-b")

    assert result["phase"] == "tool_running"
    assert result["phase_since"] == "2026-12-10T12:00:03Z"
    assert result["current_action"]["tool"] == "bash"
    assert result["current_action"]["toolCallId"] == "call-1"
    assert result["current_action"]["expected_seconds"] == 45


def test_worker_session_accepts_legacy_tool_use_and_json_arguments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    records = [
        {"type": "session", "timestamp": "2026-12-10T12:00:00Z", "cwd": "/tmp"},
        {
            "type": "message",
            "timestamp": "2026-12-10T12:00:01Z",
            "message": {
                "role": "assistant",
                "content": [
                    {
                        "type": "toolUse",
                        "id": "legacy-call",
                        "name": "read",
                        "arguments": '{"path":"/tmp/result.txt"}',
                    }
                ],
            },
        },
    ]
    _write_jsonl(tmp_path / "legacy" / "sessions" / "legacy.jsonl", records)

    call = next(event for event in web_api.worker_session("legacy")["events"] if event["kind"] == "tool_call")

    assert call["arguments"] == {"path": "/tmp/result.txt"}
    assert call["command"] == "/tmp/result.txt"


def test_output_summary_and_error_classification() -> None:
    text = "\n".join([*(f"old-{index}" for index in range(20)), "[.] 9/10 2.5/s"])
    summary = web_api.summarize_output(text, max_tail_lines=3, max_chars=80)

    assert summary["tail"].endswith("[.] 9/10 2.5/s")
    assert "old-0" not in summary["tail"]
    assert summary["progress"]["done"] == 9
    assert summary["progress"]["eta_seconds"] == 0
    assert web_api.classify_error("Command timed out after 45 seconds", True) == "blind_window"
    assert web_api.classify_error("cannot access missing\nCommand exited with code 1", True) == "noise"
    assert web_api.classify_error("/bin/bash: nope: command not found", True) == "bug"
    assert web_api.classify_error("NETERR:ConnectionResetError", True) == "infra"


def test_worker_session_keeps_last_events_and_tolerates_incomplete_tail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    session = tmp_path / "worker-c" / "sessions" / "session.jsonl"
    records = [
        {
            "type": "message",
            "timestamp": f"2026-12-10T12:00:{index:02d}Z",
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": f"event-{index}"}],
            },
        }
        for index in range(35)
    ]
    _write_jsonl(session, records)
    with session.open("a", encoding="utf-8") as stream:
        stream.write('{"type":"message"')

    result = web_api.worker_session("worker-c", limit=30)

    assert result["total_events"] == 35
    assert len(result["events"]) == 30
    assert result["events"][0]["text"] == "event-5"
    assert result["events"][-1]["text"] == "event-34"
    assert result["warning"] == "latest record is incomplete"


def test_worker_session_reports_missing_sessions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)

    assert web_api.worker_session("missing") == {"events": [], "error": "no session directory"}
    assert web_api.worker_session("..") == {"events": [], "error": "no session directory"}

    first = _install_fixture(tmp_path, "latest")
    older = first.with_name("older.jsonl")
    older.write_text('{"type":"session","cwd":"/old"}\n', encoding="utf-8")
    os.utime(older, (1, 1))
    assert web_api.worker_session("latest")["session_file"] == "fixture.jsonl"


def _seed_project_and_execution(
    db_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    project_id: str = "proj_001",
    execution_id: str = "exec-1",
    kind: str = "execute",
    status: str = "succeeded",
    worker: str = "worker-a",
    step_id: str | None = "s001",
    started_at: str = "2026-12-10T12:00:00Z",
    finished_at: str | None = "2026-12-10T12:02:00Z",
    lease_expires_at: str | None = None,
) -> None:
    from cairn.server import db

    if not db_path.exists():
        monkeypatch.setattr(db, "_db_path", None)
        db.migrate(db_path)
    else:
        monkeypatch.setattr(db, "_db_path", db_path)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO projects(id,title,status,created_at) VALUES(?,?,?,?)",
            (project_id, "Test Project", "active", "2026-12-10T11:59:00Z"),
        )
        conn.execute(
            "INSERT INTO executions(id,project_id,step_id,kind,status,worker,generation,created_at,started_at,finished_at,lease_expires_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                execution_id, project_id, step_id, kind, status, worker, 1,
                started_at, started_at, finished_at, lease_expires_at,
            ),
        )


def test_execution_session_returns_full_verbatim_thinking_and_output_for_decide_and_execute(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fastapi import HTTPException

    db_path = tmp_path / "cairn.db"
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)

    _seed_project_and_execution(
        db_path, monkeypatch,
        project_id="proj_001", execution_id="exec-decide", kind="decide",
        status="succeeded", worker="worker-pi", step_id=None,
        started_at="2026-12-10T12:00:00Z", finished_at="2026-12-10T12:01:30Z",
    )
    _seed_project_and_execution(
        db_path, monkeypatch,
        project_id="proj_001", execution_id="exec-run", kind="execute",
        status="running", worker="worker-pi", step_id="s001",
        started_at="2026-12-10T12:02:00Z", finished_at=None,
    )

    secret_thinking = ("Reasoning with raw credential gabby.t:SuperSecret!2026 and token AKIAIOSFODNN7EXAMPLE. " * 12).strip()
    long_output_lines = [f"line-{idx:02d}: ntlm=aad3b435b51404eeaad3b435b51404ee:31d6cfe0d16ae931b73c59d7e0c089c0" for idx in range(25)]
    long_output = "\n".join(long_output_lines)

    records = [
        {"type": "session", "timestamp": "2026-12-10T12:00:00Z", "cwd": "/root/workspace"},
        {"type": "model_change", "timestamp": "2026-12-10T12:00:01Z", "modelId": "gpt-5.4"},
        {"type": "thinking_level_change", "timestamp": "2026-12-10T12:00:01Z", "thinkingLevel": "xhigh"},
        {
            "type": "message",
            "timestamp": "2026-12-10T12:00:05Z",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": secret_thinking},
                    {"type": "toolCall", "id": "c1", "name": "bash", "arguments": {"command": "id && env"}},
                ],
            },
        },
        {
            "type": "message",
            "timestamp": "2026-12-10T12:00:10Z",
            "message": {
                "role": "toolResult",
                "toolCallId": "c1",
                "toolName": "bash",
                "isError": False,
                "durationMs": 5000,
                "content": [{"type": "text", "text": long_output}],
            },
        },
    ]
    _write_jsonl(session_root / "proj_001" / "exec-decide" / "2026_s1.jsonl", records)

    dec = web_api.execution_session("proj_001", "exec-decide")
    assert dec["execution_id"] == "exec-decide"
    assert dec["execution_kind"] == "decide"
    assert dec["execution_status"] == "succeeded"
    assert dec["is_active"] is False
    assert dec["phase"] == "completed"
    assert dec["stalled"] is False
    assert dec["elapsed_seconds"] == 90
    assert dec["has_session_file"] is True
    assert dec["session_bytes"] > 0

    thinking = next(e for e in dec["events"] if e["kind"] == "thinking")
    assert thinking["truncated"] is True
    assert len(thinking["text"]) == 400
    assert thinking["full_text"] == secret_thinking
    assert "SuperSecret!2026" in thinking["full_text"]
    assert "AKIAIOSFODNN7EXAMPLE" in thinking["full_text"]

    tool_result = next(e for e in dec["events"] if e["kind"] == "tool_result")
    assert tool_result["truncated"] is True
    assert tool_result["full_text"] == long_output
    assert "line-00:" in tool_result["full_text"]
    assert "line-24:" in tool_result["full_text"]

    # Active execution before Pi writes the first JSONL line returns clean starting state.
    starting = web_api.execution_session("proj_001", "exec-run")
    assert starting["is_active"] is True
    assert starting["has_session_file"] is False
    assert starting["phase"] == "starting"
    assert starting["error"] is None
    assert starting["events"] == []

    # Unknown execution returns 404.
    with pytest.raises(HTTPException) as exc:
        web_api.execution_session("proj_001", "missing-exec")
    assert exc.value.status_code == 404


def test_execution_session_jsonl_raw_download_and_worker_session_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fastapi import HTTPException

    db_path = tmp_path / "cairn.db"
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)

    _seed_project_and_execution(
        db_path, monkeypatch,
        project_id="proj_002", execution_id="exec-raw", kind="execute",
        status="running", worker="worker-z", step_id="s007",
    )
    raw_content = FIXTURE.read_text(encoding="utf-8")
    target = session_root / "proj_002" / "exec-raw" / "live.jsonl"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(raw_content, encoding="utf-8")

    # Raw JSONL view and attachment download use StreamingResponse (safe on live-growing files).
    resp = web_api.execution_session_jsonl("proj_002", "exec-raw", download=False)
    assert resp.media_type == "application/x-ndjson; charset=utf-8"
    assert "content-disposition" not in {k.lower() for k in resp.headers}
    assert "content-length" not in {k.lower() for k in resp.headers}
    assert resp.headers["X-Content-Type-Options"] == "nosniff"
    assert resp.headers["Cache-Control"] == "no-store"
    import asyncio
    async def _drain(r):
        chunks = []
        async for chunk in r.body_iterator:
            chunks.append(chunk)
        return b"".join(chunks)
    assert asyncio.run(_drain(resp)) == target.read_bytes()

    dl = web_api.execution_session_jsonl("proj_002", "exec-raw", download=True)
    assert dl.headers["Content-Disposition"] == 'attachment; filename="proj_002-exec-raw.jsonl"'
    assert dl.headers["Cache-Control"] == "no-store"
    assert dl.headers["X-Content-Type-Options"] == "nosniff"
    assert asyncio.run(_drain(dl)) == target.read_bytes()

    # Worker session resolves execution-scoped session via SQLite even without legacy dir.
    worker_view = web_api.worker_session("worker-z", project_id="proj_002", step_id="s007", kind="execute")
    assert worker_view["execution_id"] == "exec-raw"
    assert worker_view["step_id"] == "s007"
    assert worker_view["session_file"] == "live.jsonl"

    # Unknown execution / missing file returns 404.
    with pytest.raises(HTTPException) as exc:
        web_api.execution_session_jsonl("proj_002", "../escape")
    assert exc.value.status_code == 404


def test_execution_session_http_auth_streaming_dynamic_env_and_scoped_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fastapi.testclient import TestClient
    from cairn.server.app import app

    db_path = tmp_path / "cairn.db"
    session_root = tmp_path / "dynamic-sessions"
    # Verify dynamic CAIRN_PI_SESSION_ROOT resolution without patching PI_SESSION_ROOT.
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", f"  {session_root}  ")
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", web_api._INITIAL_PI_SESSION_ROOT)

    # Seed expired zombie execution + newer succeeded execution + terminal execution with no file.
    _seed_project_and_execution(
        db_path, monkeypatch,
        project_id="proj_003", execution_id="exec-zombie", kind="execute",
        status="running", worker="worker-iso", step_id="s001",
        started_at="2026-12-10T10:00:00Z", finished_at=None,
        lease_expires_at="2020-01-01T00:00:00Z",
    )
    _seed_project_and_execution(
        db_path, monkeypatch,
        project_id="proj_003", execution_id="exec-newer", kind="execute",
        status="succeeded", worker="worker-iso", step_id="s002",
        started_at="2026-12-10T12:00:00Z", finished_at="2026-12-10T12:01:00Z",
    )
    _seed_project_and_execution(
        db_path, monkeypatch,
        project_id="proj_003", execution_id="exec-nofile", kind="decide",
        status="failed", worker="worker-iso", step_id=None,
        started_at="2026-12-10T12:05:00Z", finished_at="2026-12-10T12:05:10Z",
    )

    # Plant an unrelated legacy session for worker-iso and an execution-scoped file for exec-newer.
    _install_fixture(session_root, "worker-iso")
    raw_bytes = FIXTURE.read_bytes()
    newer_file = session_root / "proj_003" / "exec-newer" / "newer.jsonl"
    newer_file.parent.mkdir(parents=True, exist_ok=True)
    newer_file.write_bytes(raw_bytes)

    # Expired zombie must NOT shadow exec-newer.
    view = web_api.worker_session("worker-iso", project_id="proj_003", kind="execute")
    assert view["execution_id"] == "exec-newer"
    assert view["session_file"] == "newer.jsonl"

    # Scoped query for finished decide with no file must NOT leak legacy worker-iso/sessions
    # and must return is_active=False so the modal stops polling.
    scoped_empty = web_api.worker_session("worker-iso", project_id="proj_003", kind="decide")
    assert scoped_empty["execution_id"] == "exec-nofile"
    assert scoped_empty["has_session_file"] is False
    assert scoped_empty["is_active"] is False
    assert scoped_empty["events"] == []

    # Scoped query with no matching execution returns is_active=False and never leaks legacy dir.
    scoped_missing = web_api.worker_session("worker-iso", project_id="proj_other", kind="decide")
    assert scoped_missing["is_active"] is False
    assert scoped_missing["events"] == []

    # HTTP integration: unauthenticated requests rejected with 401; authenticated streams verbatim JSONL.
    token = "test-internal-session-token"
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", token)
    with TestClient(app) as client:
        unauth_json = client.get("/api/projects/proj_003/executions/exec-newer/session")
        unauth_raw = client.get("/api/projects/proj_003/executions/exec-newer/session.jsonl")
        assert unauth_json.status_code == 401
        assert unauth_raw.status_code == 401

        auth_headers = {"X-Cairn-Internal-Token": token}
        ok_json = client.get("/api/projects/proj_003/executions/exec-newer/session", headers=auth_headers)
        assert ok_json.status_code == 200
        assert ok_json.json()["execution_id"] == "exec-newer"

        ok_raw = client.get(
            "/api/projects/proj_003/executions/exec-newer/session.jsonl?download=1",
            headers=auth_headers,
        )
        assert ok_raw.status_code == 200
        assert ok_raw.content == raw_bytes
        assert ok_raw.headers["x-content-type-options"] == "nosniff"
        assert "content-length" not in ok_raw.headers
        assert ok_raw.headers["content-disposition"] == 'attachment; filename="proj_003-exec-newer.jsonl"'

        # Symlink inside execution directory is skipped/rejected even when pointing to a valid file.
        outside = tmp_path / "outside.jsonl"
        outside.write_text('{"type":"session","cwd":"/secret"}\n', encoding="utf-8")
        sym_dir = session_root / "proj_003" / "exec-nofile"
        sym_dir.mkdir(parents=True, exist_ok=True)
        try:
            (sym_dir / "escape.jsonl").symlink_to(outside)
        except OSError:
            pass
        else:
            sym_resp = client.get(
                "/api/projects/proj_003/executions/exec-nofile/session.jsonl",
                headers=auth_headers,
            )
            assert sym_resp.status_code == 404


def test_pi_driver_execution_scoped_session_dir_and_container_sessions_volume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace
    from cairn.dispatcher.config import ContainerConfig, WorkerConfig
    from cairn.dispatcher.runtime.containers import ContainerManager
    from cairn.dispatcher.workers.adapters.pi import PiDriver
    from cairn.dispatcher.workers.base import invoke_driver_build

    worker = WorkerConfig(
        name="pi-w1",
        type="pi",
        task_types=["decide", "execute"],
        max_running=2,
        priority=0,
        env={
            "PI_MODEL": "gpt-5.4",
            "PI_BASE_URL": "https://api.example/v1",
            "PI_API_KEY": "sk-test",
            "PI_PROVIDER_API": "openai-completions",
        },
    )
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", str(tmp_path / "archive"))
    # Container mode ignores host/worker env session roots and uses the canonical
    # container-local per-execution directory.
    monkeypatch.setenv("CAIRN_PI_SESSION_VOLUME", "rabbit-pentest-sessions")
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", "/cairn/sessions")
    driver = PiDriver(local=False)
    dec = driver.build_decide(worker, "plan", None, project_id="proj_017", execution_id="exec-dec-1")
    exe = driver.build_execute(worker, "run", None, project_id="proj_017", execution_id="exec-exe-1")
    fin = driver.build_finalize(worker, "wrap", "sid-1", project_id="proj_017", execution_id="exec-exe-1")
    expected_dec = "/cairn/local-sessions/proj_017/exec-dec-1"
    expected_exe = "/cairn/local-sessions/proj_017/exec-exe-1"
    assert dec.session_dir == expected_dec
    assert exe.session_dir == expected_exe
    assert fin.session_dir == expected_exe
    assert expected_dec in dec.argv
    assert expected_exe in exe.argv
    assert expected_exe in fin.argv
    assert dec.argv[-1] == "-p"
    assert exe.argv[-1] == "-p"
    assert "session_dir=\"$agent_dir/sessions\"" not in exe.argv[2]
    assert "exit 125" in exe.argv[2]
    assert "mkdir -p \"$agent_dir\"" in exe.argv[2]

    # Unsafe segments fail closed instead of silently falling back.
    with pytest.raises(ValueError, match="unsafe"):
        driver.build_execute(worker, "run", None, project_id="../evil", execution_id="exec-1")
    with pytest.raises(ValueError, match="unsafe"):
        driver.build_execute(worker, "run", None, project_id=".hidden", execution_id="exec-1")
    with pytest.raises(ValueError, match="unsafe"):
        driver.build_execute(worker, "run", None, project_id="proj_017", execution_id=".staging-x")

    # Local mode keeps the existing env-root behavior for both --session-dir and watch_dir.
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", str(tmp_path / "local-sessions"))
    local_driver = PiDriver(local=True)
    local_exe = local_driver.build_execute(worker, "run", None, project_id="proj_017", execution_id="exec-local-1")
    expected_local_dir = str(tmp_path / "local-sessions" / "proj_017" / "exec-local-1")
    assert local_exe.watch_dir == expected_local_dir
    assert local_exe.session_dir == expected_local_dir
    assert expected_local_dir in local_exe.argv

    # Legacy sessions_volume/sessions_mount_path YAML keys are warned and dropped.
    cfg = ContainerConfig(
        image="worker:latest",
        network_mode="bridge",
        completed_action="stop",
        sessions_volume="rabbit-pentest-sessions",
        sessions_mount_path="/custom/sessions",
    )
    assert "sessions_volume" not in cfg.model_dump()
    assert "sessions_mount_path" not in cfg.model_dump()

    captured_runs: list[dict] = []
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", str(tmp_path / "archive"))

    class _FakeContainer:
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

    class _FakeContainers:
        def get(self, name):
            from docker.errors import NotFound
            raise NotFound("missing")

        def run(self, image, command, **kwargs):
            captured_runs.append(kwargs)
            return _FakeContainer()

    mgr = ContainerManager.__new__(ContainerManager)
    mgr._config = ContainerConfig(
        image="worker:latest",
        network_mode="bridge",
        completed_action="stop",
    )
    mgr._client = SimpleNamespace(containers=_FakeContainers())
    mgr._ensure_running_locks = {}
    mgr._ensure_running_locks_guard = __import__("threading").Lock()
    mgr._container_owners = {}
    mgr._container_owners_lock = __import__("threading").Lock()
    assert mgr.ensure_running("proj_017") == mgr.container_name("proj_017")
    assert "volumes" not in captured_runs[0]
    assert "binds" not in captured_runs[0]
    assert captured_runs[0]["environment"] == {"CAIRN_PI_SESSION_MODE": "container"}
    assert not hasattr(mgr, "sessions_mount_path")

    # invoke_driver_build stays backwards-compatible with 3-arg legacy drivers.
    legacy_calls: list[tuple] = []
    legacy_fn = lambda w, p, s: (legacy_calls.append((w.name, p, s)) or SimpleNamespace(argv=["legacy"]))
    invoke_driver_build(
        legacy_fn, worker, "hi", "s1",
        project_id="proj_017", execution_id="exec-1",
    )
    assert legacy_calls == [("pi-w1", "hi", "s1")]
