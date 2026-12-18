from __future__ import annotations

import io
import json
import os
import tarfile
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest
from docker.errors import NotFound

from cairn.dispatcher.config import ContainerConfig, WorkerConfig
from cairn.dispatcher.runtime import session_export
from cairn.dispatcher.runtime.containers import ContainerManager, assert_worker_has_no_mounts
from cairn.dispatcher.runtime.session_export import (
    STATUS_ALREADY_PUBLISHED,
    STATUS_CONTAINER_GONE,
    STATUS_INVALID,
    STATUS_OK,
    STATUS_TARGET_CONFLICT,
    complete_task_export,
    export_execution_sessions,
    has_pending_or_dead_letter,
    is_safe_session_segment,
    list_records,
    move_to_dead_letter,
    recover_active_pending,
    retry_pending_exports,
    update_pending_state,
    write_pending,
)
from cairn.dispatcher.workers.adapters.pi import PiDriver


def _tar_bytes(entries: list[tuple[str, str, bytes, int]]) -> bytes:
    """entries: (name, kind[file|dir|symlink|hardlink], data, mtime)."""
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w") as archive:
        for name, kind, data, mtime in entries:
            info = tarfile.TarInfo(name)
            info.mtime = mtime
            if kind == "dir":
                info.type = tarfile.DIRTYPE
                info.mode = 0o755
                archive.addfile(info)
            elif kind == "symlink":
                info.type = tarfile.SYMTYPE
                info.linkname = data.decode("utf-8")
                archive.addfile(info)
            elif kind == "hardlink":
                info.type = tarfile.LNKTYPE
                info.linkname = data.decode("utf-8")
                archive.addfile(info)
            else:
                info.type = tarfile.REGTYPE
                info.mode = 0o600
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
    return stream.getvalue()


class _ExportContainer:
    def __init__(self, container_id: str, *, archive: bytes | None = None, missing_source: bool = False):
        self.id = container_id
        self.attrs = {"Id": container_id}
        self._archive = archive or b""
        self._missing_source = missing_source
        self.reload_calls = 0

    def reload(self) -> None:
        self.reload_calls += 1

    def get_archive(self, path: str):
        if self._missing_source:
            raise NotFound("source path missing")
        payload = self._archive
        chunks = [payload[i:i + 1024] for i in range(0, len(payload), 1024)] or [b""]
        return iter(chunks), {"name": path}


class _ExportManager:
    def __init__(self, container: _ExportContainer | None):
        self.container = container
        self.lookups: list[str] = []

    def get_container_by_id(self, container_id: str):
        self.lookups.append(container_id)
        if self.container is not None and self.container.id == container_id:
            return self.container
        return None

    def container_interlock(self, name: str):
        return nullcontext()


def _archive_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "archive"
    root.mkdir(exist_ok=True)
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", str(root))
    return root


def test_shared_validator_rejects_leading_dot_and_unsafe_segments() -> None:
    assert is_safe_session_segment("proj_017")
    assert is_safe_session_segment("0f2f0d3c-1234-4abc-9def-0123456789ab")
    for bad in ("", ".", "..", ".control", ".staging-x", "-lead", "_lead", "a/b", "a\\b", "a" * 129, None, 3):
        assert not is_safe_session_segment(bad), bad


def test_pi_driver_container_mode_is_canonical_and_fail_closed(tmp_path, monkeypatch) -> None:
    worker = WorkerConfig(
        name="pi-w", type="pi", task_types=["decide", "execute"], max_running=1, priority=0,
        env={"PI_MODEL": "m", "PI_BASE_URL": "http://x", "PI_API_KEY": "k", "PI_PROVIDER_API": "openai-completions"},
    )
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", str(tmp_path / "archive"))
    monkeypatch.setenv("CAIRN_PI_SESSION_VOLUME", "rabbit-pentest-sessions")
    monkeypatch.setenv("CAIRN_PI_SESSION_MODE", "local")
    driver = PiDriver(local=False)
    result = driver.build_execute(worker, "hello", None, project_id="proj_x", execution_id="exec_x")
    assert result.session_dir == "/cairn/local-sessions/proj_x/exec_x"
    assert result.argv[2].find('session_dir="$3"') >= 0
    assert "exit 125" in result.argv[2]
    assert "$agent_dir/sessions" not in result.argv[2]
    with pytest.raises(ValueError):
        driver.build_execute(worker, "hello", None, project_id=".control", execution_id="exec_x")
    # Host-side local flag is selected only by execution mode, never env marker.
    local_driver = PiDriver(local=True)
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", str(tmp_path / "local"))
    local_result = local_driver.build_execute(worker, "hello", None, project_id="proj_x", execution_id="exec_x")
    assert local_result.watch_dir == str(tmp_path / "local" / "proj_x" / "exec_x")
    assert local_result.session_dir == local_result.watch_dir


def test_export_strips_prefix_preserves_mtime_and_is_idempotent(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    mtime = 1_700_000_123
    archive = _tar_bytes([
        ("exec-001", "dir", b"", mtime),
        ("exec-001/session.jsonl", "file", b'{"type":"session"}\n', mtime),
        ("exec-001/nested", "dir", b"", mtime),
        ("exec-001/nested/part.jsonl", "file", b"line\n", mtime + 5),
    ])
    container = _ExportContainer("cid-001", archive=archive)
    manager = _ExportManager(container)
    status = export_execution_sessions(manager, "proj_x", "exec-001", "worker", "cid-001", root=root)
    assert status == STATUS_OK
    target = root / "proj_x" / "exec-001"
    assert (target / "session.jsonl").read_bytes() == b'{"type":"session"}\n'
    assert int((target / "session.jsonl").stat().st_mtime) == mtime
    assert (target / "nested" / "part.jsonl").read_bytes() == b"line\n"
    assert (target / ".complete").is_file()
    assert (target.stat().st_mode & 0o777) == 0o755
    assert ((target / "nested").stat().st_mode & 0o777) == 0o755
    assert ((root / "proj_x").stat().st_mode & 0o777) == 0o755
    assert int((target / "nested").stat().st_mtime) == mtime
    assert not list(root.glob(".staging-*"))
    assert export_execution_sessions(manager, "proj_x", "exec-001", "worker", "cid-001", root=root) == STATUS_ALREADY_PUBLISHED


@pytest.mark.parametrize(
    "entries",
    [
        [("/exec-001/session.jsonl", "file", b"x", 1)],
        [("exec-001/../escape.jsonl", "file", b"x", 1)],
        [("exec-001\\session.jsonl", "file", b"x", 1)],
        [("other/session.jsonl", "file", b"x", 1)],
        [("exec-001/.hidden", "file", b"x", 1)],
        [("exec-001/.complete", "file", b"x", 1)],
        [("exec-001/link", "symlink", b"/etc/passwd", 1)],
        [("exec-001/hard", "hardlink", b"exec-001/session.jsonl", 1)],
        [("exec-001/same.jsonl", "file", b"a", 1), ("exec-001/same.jsonl", "file", b"b", 1)],
    ],
)
def test_export_rejects_unsafe_tar_members(tmp_path, monkeypatch, entries) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    archive = _tar_bytes([("exec-001", "dir", b"", 1), *entries]) if entries[0][0] != "other/session.jsonl" else _tar_bytes(entries)
    container = _ExportContainer("cid-x", archive=archive)
    status = export_execution_sessions(_ExportManager(container), "proj_x", "exec-001", "w", "cid-x", root=root)
    assert status == STATUS_INVALID
    assert not (root / "proj_x" / "exec-001").exists()
    assert not list(root.glob(".staging-*"))


def test_export_enforces_size_and_member_caps(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    archive = _tar_bytes([("exec-001", "dir", b"", 1), ("exec-001/a.jsonl", "file", b"1234", 1)])
    monkeypatch.setattr(session_export, "MAX_EXPORT_BYTES", 20)
    container = _ExportContainer("cid-cap", archive=archive)
    assert export_execution_sessions(_ExportManager(container), "proj_x", "exec-001", "w", "cid-cap", root=root) == STATUS_INVALID
    monkeypatch.setattr(session_export, "MAX_EXPORT_BYTES", 1024 * 1024)
    monkeypatch.setattr(session_export, "MAX_EXPORT_MEMBERS", 1)
    assert export_execution_sessions(_ExportManager(container), "proj_x", "exec-001", "w", "cid-cap", root=root) == STATUS_INVALID


def test_export_missing_source_empty_vs_missing_container(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    missing_source = _ExportContainer("cid-empty", missing_source=True)
    assert export_execution_sessions(_ExportManager(missing_source), "proj_x", "exec-001", "w", "cid-empty", root=root) == STATUS_OK
    target = root / "proj_x" / "exec-001"
    assert (target / ".complete").is_file()
    assert not list(target.glob("*.jsonl"))
    assert export_execution_sessions(_ExportManager(None), "proj_x", "exec-002", "w", "cid-gone", root=root) == STATUS_CONTAINER_GONE


def test_export_no_clobber_incomplete_target(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    target = root / "proj_x" / "exec-001"
    target.mkdir(parents=True)
    (target / "existing.jsonl").write_text("keep", encoding="utf-8")
    archive = _tar_bytes([("exec-001/s.jsonl", "file", b"new", 1)])
    status = export_execution_sessions(_ExportManager(_ExportContainer("cid-c", archive=archive)), "proj_x", "exec-001", "w", "cid-c", root=root)
    assert status == STATUS_TARGET_CONFLICT
    assert (target / "existing.jsonl").read_text(encoding="utf-8") == "keep"
    assert not (target / "s.jsonl").exists()
    assert not list(root.glob(".staging-*"))


def test_pending_le_dger_blocks_retry_until_ready_and_missing_goes_dead_letter(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    write_pending("proj_x", "exec-001", "worker-x", "cid-001", root=root)
    archive = _tar_bytes([("exec-001/s.jsonl", "file", b"ok", 1)])
    container = _ExportContainer("cid-001", archive=archive)
    manager = _ExportManager(container)
    # Active records are never auto-exported/retried, even if the container is stopped.
    assert retry_pending_exports(manager, root=root) == 0
    assert manager.lookups == []
    assert not (root / "proj_x" / "exec-001").exists()
    assert list_records("pending", root=root)[0]["state"] == "active"
    update_pending_state("proj_x", "exec-001", "ready", root=root)
    assert retry_pending_exports(manager, root=root) == 1
    assert (root / "proj_x" / "exec-001" / "s.jsonl").read_bytes() == b"ok"
    assert list_records("pending", root=root) == []

    write_pending("proj_x", "exec-missing", "worker-x", "cid-gone", state="ready", root=root)
    assert retry_pending_exports(_ExportManager(None), root=root) == 1
    assert list_records("pending", root=root) == []
    dead = list_records("dead-letter", root=root)
    assert len(dead) == 1 and dead[0]["execution_id"] == "exec-missing"


def test_complete_task_export_requires_confirmed_termination(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    write_pending("proj_x", "exec-001", "worker-x", "cid-001", root=root)
    container = _ExportContainer("cid-001", archive=_tar_bytes([("exec-001/s.jsonl", "file", b"ok", 1)]))
    manager = _ExportManager(container)
    complete_task_export(manager, "proj_x", "exec-001", "worker-x", "cid-001", termination_confirmed=False, root=root)
    assert not (root / "proj_x" / "exec-001").exists()
    assert list_records("pending", root=root)[0]["state"] == "active"
    complete_task_export(manager, "proj_x", "exec-001", "worker-x", "cid-001", termination_confirmed=True, root=root)
    assert (root / "proj_x" / "exec-001" / "s.jsonl").read_bytes() == b"ok"
    assert list_records("pending", root=root) == []


class _FakeDockerContainer:
    def __init__(self, manager, name: str, container_id: str, attrs: dict):
        self._manager = manager
        self.name = name
        self.id = container_id
        self.attrs = attrs
        self.removed = False
        self.stopped = False

    def reload(self) -> None:
        if self.removed:
            raise NotFound("gone")

    def remove(self, force: bool = False) -> None:
        self.removed = True
        self._manager.remove_container(self)

    def stop(self, timeout: int = 1) -> None:
        self.stopped = True
        self.attrs["State"]["Status"] = "exited"

    def start(self) -> None:
        self.attrs["State"]["Status"] = "running"

    def unpause(self) -> None:
        self.attrs["State"]["Status"] = "running"


class _FakeDockerContainers:
    def __init__(self, client) -> None:
        self._client = client

    def get(self, key: str):
        container = self._client.by_name.get(key) or self._client.by_id.get(key)
        if container is None:
            raise NotFound(key)
        return container

    def run(self, image, command, **kwargs):
        self._client.run_calls.append(kwargs)
        name = kwargs["name"]
        container_id = f"cid-{len(self._client.run_calls)}"
        attrs = {
            "Mounts": [],
            "HostConfig": {"Binds": None, "Mounts": None, "Tmpfs": None},
            "Config": {"Env": ["CAIRN_PI_SESSION_MODE=container"], "Volumes": None},
            "State": {"Status": "running"},
        }
        container = _FakeDockerContainer(self._client, name, container_id, attrs)
        self._client.by_name[name] = container
        self._client.by_id[container_id] = container
        return container


class _FakeDockerClient:
    def __init__(self) -> None:
        self.by_name: dict[str, _FakeDockerContainer] = {}
        self.by_id: dict[str, _FakeDockerContainer] = {}
        self.run_calls: list[dict] = []
        self.containers = _FakeDockerContainers(self)

    def remove_container(self, container) -> None:
        self.by_name.pop(container.name, None)
        self.by_id.pop(container.id, None)


def _manager_with_fake_docker(tmp_path, monkeypatch, *containers) -> tuple[ContainerManager, _FakeDockerClient]:
    _archive_root(tmp_path, monkeypatch)
    client = _FakeDockerClient()
    for name, cid, attrs in containers:
        c = _FakeDockerContainer(client, name, cid, attrs)
        client.by_name[name] = c
        client.by_id[cid] = c
    mgr = ContainerManager.__new__(ContainerManager)
    mgr._config = ContainerConfig(image="worker:test", network_mode="host", completed_action="remove")
    mgr._client = client
    mgr._ensure_running_locks = {}
    mgr._ensure_running_locks_guard = threading.Lock()
    mgr._container_owners = {}
    mgr._container_owners_lock = threading.Lock()
    return mgr, client


def _attrs(**overrides):
    attrs = {
        "Mounts": [],
        "HostConfig": {"Binds": None, "Mounts": None, "Tmpfs": None},
        "Config": {"Env": ["CAIRN_PI_SESSION_MODE=container"], "Volumes": None},
        "State": {"Status": "running"},
    }
    attrs.update(overrides)
    return attrs


def test_zero_mount_validator_rejects_mounts_tmpfs_and_env() -> None:
    assert_worker_has_no_mounts({"Mounts": [], "HostConfig": {"Tmpfs": {}}, "Config": {"Env": ["A=1"]}})
    bad_cases = [
        {"Mounts": None},
        {"Mounts": [{"Destination": "/cairn/sessions"}]},
        {"Mounts": [], "HostConfig": {"Binds": ["/a:/b"]}},
        {"Mounts": [], "HostConfig": {"Tmpfs": {"/cairn/local-sessions": "size=1m"}}},
        {"Mounts": [], "Config": {"Env": ["CAIRN_PI_SESSION_ROOT=/cairn/sessions"]}},
        {"Mounts": [], "Config": {"Env": ["CAIRN_PI_SESSION_VOLUME=rabbit-pentest-sessions"]}},
        {"Mounts": [], "Config": {"Env": ["CAIRN_PI_SESSION_MODE=local"]}},
        {"Mounts": [], "Config": {"Volumes": {"/data": {}}}},
    ]
    for attrs in bad_cases:
        with pytest.raises(ValueError):
            assert_worker_has_no_mounts(attrs)


def test_container_manager_replaces_tmpfs_worker_and_creates_no_mounts(tmp_path, monkeypatch) -> None:
    name = "cairn-dispatch-proj_x"
    mgr, client = _manager_with_fake_docker(
        tmp_path, monkeypatch,
        (name, "cid-old", _attrs(HostConfig={"Binds": None, "Mounts": None, "Tmpfs": {"/cairn/local-sessions": "size=1m"}})),
    )
    old = client.by_id["cid-old"]
    assert mgr.ensure_running("proj_x") == name
    assert old.removed is True
    assert len(client.run_calls) == 1
    run_kwargs = client.run_calls[0]
    assert "volumes" not in run_kwargs and "binds" not in run_kwargs
    assert run_kwargs["environment"] == {"CAIRN_PI_SESSION_MODE": "container"}


def test_container_manager_keeps_mounted_or_tmpfs_worker_with_pending_record(tmp_path, monkeypatch) -> None:
    name = "cairn-dispatch-proj_x"
    _root = _archive_root(tmp_path, monkeypatch)
    mgr, client = _manager_with_fake_docker(
        tmp_path, monkeypatch,
        (name, "cid-old", _attrs(HostConfig={"Binds": ["/cairn/sessions:/cairn/sessions"], "Mounts": None, "Tmpfs": None})),
    )
    write_pending("proj_x", "exec-001", name, "cid-old", root=_root)
    with pytest.raises(RuntimeError, match="pending/dead-letter"):
        mgr.ensure_running("proj_x")
    assert client.by_id["cid-old"].removed is False
    assert client.run_calls == []


def test_cleanup_retains_container_while_pending_or_dead_letter_exists(tmp_path, monkeypatch) -> None:
    name = "cairn-dispatch-proj_x"
    root = _archive_root(tmp_path, monkeypatch)
    mgr, client = _manager_with_fake_docker(tmp_path, monkeypatch, (name, "cid-1", _attrs()))
    write_pending("proj_x", "exec-001", name, "cid-1", root=root)
    assert mgr.cleanup_completed("proj_x") is False
    assert mgr.cleanup_stopped("proj_x") is False  # running container retained, not stopped
    assert mgr.cleanup_orphan(name) is False
    assert client.by_id["cid-1"].removed is False
    assert client.by_id["cid-1"].stopped is False

    move_to_dead_letter("proj_x", "exec-001", "invalid", root=root)
    assert mgr.cleanup_completed("proj_x") is False
    assert client.by_id["cid-1"].removed is False
    # Deleting the dead-letter record (operator resolution) allows removal.
    for path in (root / ".control" / "dead-letter").glob("*.json"):
        path.unlink()
    assert mgr.cleanup_completed("proj_x") is True
    assert client.by_id.get("cid-1") is None


def test_viewer_rejects_hidden_paths_and_symlinks(tmp_path, monkeypatch) -> None:
    from cairn.server.routers import web_api

    root = tmp_path / "sessions"
    root.mkdir()
    session_dir = root / "proj_x" / "exec-1"
    session_dir.mkdir(parents=True)
    old = session_dir / "old.jsonl"
    new = session_dir / "new.jsonl"
    old.write_text("{}\n", encoding="utf-8")
    new.write_text("{\"x\":1}\n", encoding="utf-8")
    os.utime(old, (100, 100))
    os.utime(new, (200, 200))
    (session_dir / ".hidden.jsonl").write_text("hidden", encoding="utf-8")
    os.utime(session_dir / ".hidden.jsonl", (300, 300))
    outside = tmp_path / "outside.jsonl"
    outside.write_text("secret\n", encoding="utf-8")
    try:
        (session_dir / "escape.jsonl").symlink_to(outside)
        (root / "proj_x" / "linkexec").symlink_to(outside.parent)
        (root / ".control").mkdir()
    except OSError:
        pass
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", root)
    assert web_api._resolve_session_dir((".control",)) is None
    assert web_api._resolve_session_dir(("proj_x", "linkexec")) is None
    resolved = web_api._resolve_session_dir(("proj_x", "exec-1"))
    assert resolved is not None
    latest = web_api._latest_session_file(*resolved)
    assert latest is not None and latest.name == "new.jsonl"


class _TaskProcess:
    def __init__(self, result):
        self._result = result
        self.started = False
        self.killed = False

    def start(self) -> None:
        self.started = True

    def communicate(self, timeout=None):
        return self._result

    def kill(self) -> None:
        self.killed = True


def _task_config(execution: str = "container"):
    return SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution=execution),
        tasks=SimpleNamespace(
            decide=SimpleNamespace(timeout=10, max_steps=3),
            execute=SimpleNamespace(timeout=10, recovery_attempts=3),
        ),
    )


def _pi_worker():
    return WorkerConfig(
        name="worker-pi", type="pi", task_types=["decide", "execute"], max_running=1, priority=0,
        env={"PI_MODEL": "m", "PI_BASE_URL": "http://x", "PI_API_KEY": "k", "PI_PROVIDER_API": "openai-completions"},
    )


def _pi_message(text: str) -> str:
    return json.dumps({
        "type": "message_end",
        "message": {"role": "assistant", "stopReason": "stop", "content": [{"type": "text", "text": text}]},
    }) + "\n"


def _task_project(step_id: str = "s001"):
    from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta, Step

    return ProjectDetail(
        project=ProjectMeta(id="proj_t", title="T", status="active", created_at="2026-01-01T00:00:00Z"),
        facts=[Fact(id="origin", description="target")],
        goals=[Goal(id="g001", description="Goal", created_at="2026-01-01T00:00:00Z")],
        steps=[Step(id=step_id, from_=["origin"], description="Run check", creator="planner", created_at="2026-01-01T00:00:00Z")],
        hints=[],
    )


class _TaskManager:
    supports_session_ledger = True

    def __init__(self, root: Path, execution_id: str, result):
        self.root = root
        self.execution_id = execution_id
        self.result = result
        self.container_label = "cairn-dispatch-proj_t"
        self.container_id = f"cid-{execution_id}"
        self.build_containers: list[str] = []
        self.build_argvs: list[list[str]] = []
        self.write_containers: list[str] = []
        self.pending_seen_at_launch: list[dict] = []
        self.files: dict[str, str] = {}
        self.container = _ExportContainer(
            self.container_id,
            archive=_tar_bytes([
                (execution_id, "dir", b"", 1),
                (f"{execution_id}/session.jsonl", "file", b'{"type":"session"}\n', 2),
            ]),
        )

    def container_name(self, project_id: str) -> str:
        return self.container_label

    def container_interlock(self, name: str):
        return nullcontext()

    def ensure_running(self, project_id: str) -> str:
        return self.container_label

    def inspect_container_id(self, name: str) -> str:
        return self.container_id

    def write_text_file(self, container, path: str, content: str, **kwargs) -> None:
        self.write_containers.append(container)
        self.files[path] = content

    def build_exec_process(self, container, env, argv, **kwargs):
        self.build_containers.append(container)
        self.build_argvs.append(list(argv))
        pending = session_export.read_pending("proj_t", self.execution_id, root=self.root)
        self.pending_seen_at_launch.append(pending or {})
        return _TaskProcess(self.result)

    def get_container_by_id(self, container_id: str):
        return self.container if container_id == self.container_id else None


def test_execute_task_pending_before_launch_and_export_by_container_id(tmp_path, monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ApiResult, ExecuteIdentity
    from cairn.dispatcher.tasks import execute as execute_module

    root = _archive_root(tmp_path, monkeypatch)
    identity = ExecuteIdentity("exec-task-exec", 0, 1, "2099-01-01T00:00:00Z")
    answer = json.dumps({"accepted": True, "data": {"description": "done", "test_result": "supported"}})
    manager = _TaskManager(root, identity.execution_id, SimpleNamespace(
        returncode=0, stdout=_pi_message(answer), stderr="", timed_out=False, cancelled=False,
    ))
    project = _task_project()
    events: list[str] = []

    class Client:
        def heartbeat_step(self, *a, **kw):
            return ApiResult(200)

        def publish_fact(self, *a, **kw):
            return ApiResult(201, data=SimpleNamespace(id="f001"))

        def finish_step(self, *a, **kw):
            assert session_export.read_pending("proj_t", identity.execution_id, root=root) is None
            assert (root / "proj_t" / identity.execution_id / ".complete").exists()
            events.append("finish")
            return ApiResult(200)

        def release_step(self, *a, **kw):
            events.append("release")
            return ApiResult(200)

    outcome = execute_module.run_execute_task(
        _task_config("container"), Client(), manager, project, "graph", project.steps[0],
        _pi_worker(), identity=identity,
    )
    assert outcome == "success"
    assert events == ["finish"]
    assert manager.build_containers and set(manager.build_containers) == {manager.container_id}
    assert manager.write_containers and set(manager.write_containers) == {manager.container_id}
    assert manager.pending_seen_at_launch
    assert all(p.get("state") == "active" and p.get("container_id") == manager.container_id for p in manager.pending_seen_at_launch)
    assert session_export.read_pending("proj_t", identity.execution_id, root=root) is None
    target = root / "proj_t" / identity.execution_id
    assert (target / "session.jsonl").is_file() and (target / ".complete").is_file()
    # Canonical host-side session path for the task execution appears in argv.
    assert manager.build_argvs
    assert "/cairn/local-sessions/proj_t/exec-task-exec" in manager.build_argvs[0]


def test_execute_task_pending_write_failure_prevents_writer_launch(tmp_path, monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ExecuteIdentity
    from cairn.dispatcher.tasks import execute as execute_module

    root = _archive_root(tmp_path, monkeypatch)
    identity = ExecuteIdentity("exec-pending-fail", 0, 1, "2099-01-01T00:00:00Z")
    manager = _TaskManager(root, identity.execution_id, SimpleNamespace(
        returncode=0, stdout="", stderr="", timed_out=False, cancelled=False,
    ))
    project = _task_project()

    def fail_pending(*a, **kw):
        raise OSError("ledger unavailable")

    monkeypatch.setattr(execute_module, "write_pending", fail_pending)

    released_reasons: list[object] = []

    class Client:
        def release_step(self, *a, **kw):
            released_reasons.append(a[-1])
            return SimpleNamespace(ok=True)

    outcome = execute_module.run_execute_task(
        _task_config("container"), Client(), manager, project, "graph", project.steps[0],
        _pi_worker(), identity=identity,
    )
    assert outcome == "failed"
    assert manager.build_containers == []
    assert not (root / "proj_t" / identity.execution_id).exists()
    # Pre-launch container/ledger failure must release as cancelled (None), not process_error.
    assert released_reasons == [None]


def test_execute_task_ensure_running_failure_releases_without_failure_count(tmp_path, monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ExecuteIdentity
    from cairn.dispatcher.tasks import execute as execute_module

    root = _archive_root(tmp_path, monkeypatch)
    identity = ExecuteIdentity("exec-ensure-fail", 0, 1, "2099-01-01T00:00:00Z")
    manager = _TaskManager(root, identity.execution_id, SimpleNamespace(
        returncode=0, stdout="", stderr="", timed_out=False, cancelled=False,
    ))
    project = _task_project()

    def fail_ensure(project_id):
        raise RuntimeError("pending/dead-letter session export references stopped container")

    monkeypatch.setattr(manager, "ensure_running", fail_ensure)
    released_reasons: list[object] = []

    class Client:
        def release_step(self, *a, **kw):
            released_reasons.append(a[-1])
            return SimpleNamespace(ok=True)

    outcome = execute_module.run_execute_task(
        _task_config("container"), Client(), manager, project, "graph", project.steps[0],
        _pi_worker(), identity=identity,
    )
    assert outcome == "failed"
    assert manager.build_containers == []
    assert released_reasons == [None]


def test_execute_task_process_start_failure_still_releases_process_error(tmp_path, monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ExecuteIdentity
    from cairn.dispatcher.tasks import execute as execute_module

    root = _archive_root(tmp_path, monkeypatch)
    identity = ExecuteIdentity("exec-start-fail", 0, 1, "2099-01-01T00:00:00Z")
    manager = _TaskManager(root, identity.execution_id, SimpleNamespace(
        returncode=0, stdout="", stderr="", timed_out=False, cancelled=False,
    ))
    project = _task_project()

    class StartFailProcess(_TaskProcess):
        def start(self) -> None:
            raise RuntimeError("exec start failed")

    def fail_start(container, env, argv, **kwargs):
        manager.build_containers.append(container)
        return StartFailProcess(SimpleNamespace())

    monkeypatch.setattr(manager, "build_exec_process", fail_start)
    released_reasons: list[object] = []

    class Client:
        def release_step(self, *a, **kw):
            released_reasons.append(a[-1])
            return SimpleNamespace(ok=True)

    outcome = execute_module.run_execute_task(
        _task_config("container"), Client(), manager, project, "graph", project.steps[0],
        _pi_worker(), identity=identity,
    )
    assert outcome == "failed"
    assert released_reasons == ["process_error"]
    # Writer launch was ambiguous/unconfirmed: pending record is retained active, not exported.
    pending = session_export.read_pending("proj_t", identity.execution_id, root=root)
    assert pending is not None and pending["state"] == "active"
    assert not (root / "proj_t" / identity.execution_id).exists()


def test_decide_task_pending_before_launch_and_export_by_container_id(tmp_path, monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ApiResult, DecisionIdentity
    from cairn.dispatcher.tasks import decide as decide_module

    root = _archive_root(tmp_path, monkeypatch)
    identity = DecisionIdentity("exec-task-decide", 0, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "snap")
    answer = json.dumps({
        "accepted": True,
        "data": {"steps": [{"from": ["origin"], "description": "Next", "goal_id": "g001"}]},
    })
    manager = _TaskManager(root, identity.execution_id, SimpleNamespace(
        returncode=0, stdout=_pi_message(answer), stderr="", timed_out=False, cancelled=False,
    ))
    project = _task_project()
    events: list[str] = []

    class Client:
        def heartbeat_decide(self, *a, **kw):
            return ApiResult(200)

        def commit_decide(self, project_id, worker_name, mutations, identity=None):
            events.append("commit")
            return ApiResult(200, data={"created_steps": 1})

        def release_decide(self, *a, **kw):
            assert session_export.read_pending("proj_t", identity.execution_id, root=root) is None
            assert (root / "proj_t" / identity.execution_id / ".complete").exists()
            events.append("release")
            return ApiResult(200)

    outcome = decide_module.run_decide_task(
        _task_config("container"), Client(), manager, project, "graph", _pi_worker(), identity=identity,
    )
    assert outcome == "success"
    assert events == ["commit", "release"]
    assert manager.build_containers and set(manager.build_containers) == {manager.container_id}
    assert manager.write_containers and set(manager.write_containers) == {manager.container_id}
    assert manager.pending_seen_at_launch[0].get("state") == "active"
    assert manager.pending_seen_at_launch[0].get("container_id") == manager.container_id
    assert session_export.read_pending("proj_t", identity.execution_id, root=root) is None
    assert (root / "proj_t" / identity.execution_id / "session.jsonl").is_file()


def test_operator_recovery_requires_quiescence_and_recorded_id_exited(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    write_pending("proj_x", "exec-act", "worker-x", "cid-act", root=root)
    container = _ExportContainer("cid-act", archive=_tar_bytes([("exec-act/s.jsonl", "file", b"ok", 1)]))
    manager = _ExportManager(container)
    # Merely stopped container without dispatcher quiescence is refused.
    container.attrs = {"State": {"Status": "exited"}}
    with pytest.raises(RuntimeError, match="not quiesced"):
        recover_active_pending("proj_x", "exec-act", manager, dispatcher_quiesced=False, root=root)
    # Dispatcher quiesced but container still running is refused.
    container.attrs = {"State": {"Status": "running"}}
    with pytest.raises(RuntimeError, match="not stopped/exited"):
        recover_active_pending("proj_x", "exec-act", manager, dispatcher_quiesced=True, root=root)
    # Rewritten active record pointing at a different/missing ID is refused even if stopped.
    container.attrs = {"State": {"Status": "exited"}}
    container.id = "cid-other"
    with pytest.raises(RuntimeError, match="not present/confirmable"):
        recover_active_pending("proj_x", "exec-act", manager, dispatcher_quiesced=True, root=root)
    # Both conditions present and exact recorded ID matches -> ready transition; retry can export it.
    container.id = "cid-act"
    recovered = recover_active_pending("proj_x", "exec-act", manager, dispatcher_quiesced=True, root=root)
    assert recovered is not None and recovered["state"] == "ready"
    assert retry_pending_exports(manager, root=root) == 1
    assert session_export.list_records("pending", root=root) == []
    assert (root / "proj_x" / "exec-act" / "s.jsonl").read_bytes() == b"ok"


def test_pending_filenames_are_unambiguous_for_colliding_id_pairs(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    write_pending("a", "b__c", "w1", "cid-1", root=root)
    write_pending("a__b", "c", "w2", "cid-2", root=root)
    records = list_records("pending", root=root)
    assert len(records) == 2
    assert session_export.read_pending("a", "b__c", root=root)["container_id"] == "cid-1"
    assert session_export.read_pending("a__b", "c", root=root)["container_id"] == "cid-2"
    assert (session_export.read_pending("a", "b__c", root=root) is not None)


def test_malformed_ledger_fails_closed_for_cleanup(tmp_path, monkeypatch) -> None:
    name = "cairn-dispatch-proj_x"
    root = _archive_root(tmp_path, monkeypatch)
    mgr, client = _manager_with_fake_docker(tmp_path, monkeypatch, (name, "cid-1", _attrs()))
    pending_dir = root / ".control" / "pending"
    pending_dir.mkdir(parents=True)
    (pending_dir / "corrupt.json").write_text("{not json", encoding="utf-8")
    assert mgr.cleanup_completed("proj_x") is False
    assert client.by_id["cid-1"].removed is False
    # A symlinked ledger directory also fails closed.
    (pending_dir / "corrupt.json").unlink()
    pending_dir.rmdir()
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    (root / ".control" / "pending").symlink_to(outside)
    assert mgr.cleanup_completed("proj_x") is False
    assert client.by_id["cid-1"].removed is False


def test_rename_noreplace_does_not_clobber_empty_target(tmp_path) -> None:
    src = tmp_path / "src"
    dst = tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    (src / "new.txt").write_text("new", encoding="utf-8")
    with pytest.raises(OSError) as exc_info:
        session_export._rename_noreplace(src, dst)
    assert exc_info.value.errno in {17, 39, 20} or exc_info.value.errno is not None
    assert (src / "new.txt").exists()
    assert list(dst.iterdir()) == []
