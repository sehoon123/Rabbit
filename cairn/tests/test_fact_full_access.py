from __future__ import annotations

import json
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from cairn.dispatcher.config import LocalConfig
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.tasks import decide as decide_module
from cairn.dispatcher.tasks.decide import _fact_file_commands, _invoke
from cairn.dispatcher.workers.base import DriverResult
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta


def _project(facts: list[Fact]) -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id="proj_access",
            title="Full Fact Access",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=facts,
        steps=[],
        goals=[
            Goal(
                id="g001",
                description="Verify the target",
                status="active",
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )


def _raw_fact() -> Fact:
    return Fact(
        id="f001",
        description="Verified claim on target.\n[Full output: artifact/art_abcdef]",
        kind="observation",
        test_result="supported",
        created_at="2026-01-01T00:00:00Z",
    )


class _RecordingProcess:
    def __init__(self, manager) -> None:
        self.manager = manager

    def start(self) -> None:
        self.manager.events.append("start")

    def communicate(self, timeout):
        self.manager.events.append("communicate")
        return SimpleNamespace(returncode=0, stdout="", stderr="", timed_out=False, cancelled=False)

    def kill(self) -> None:
        self.manager.events.append("kill")


class _FakeManager:
    def __init__(self, *, fail_write: bool = False) -> None:
        self.fail_write = fail_write
        self.events: list[object] = []
        self.writes: list[tuple[str, str, str]] = []

    def workspace_file_path(self, container: str, relative: str) -> str:
        self.events.append(("resolve", container, relative))
        return f"/root/workspace/{relative}"

    def write_text_file(self, container: str, path: str, content: str) -> None:
        self.events.append(("write", container, path))
        if self.fail_write:
            raise RuntimeError("disk full")
        self.writes.append((container, path, content))

    def build_exec_process(self, container, env, command, **kwargs):
        self.events.append(("build", container, list(command)))
        return _RecordingProcess(self)


def test_fact_file_commands_returns_exact_raw_description() -> None:
    fact = _raw_fact()
    project = _project([Fact(id="origin", description="origin", kind="observation"), fact])
    files = _fact_file_commands(project, {"f001"})
    assert files == {"fact/f001.txt": fact.description}

    assert _fact_file_commands(project, set()) == {}
    assert _fact_file_commands(project, None) == {}


def test_fact_file_commands_fails_for_missing_or_unsafe_id() -> None:
    project = _project([_raw_fact()])
    with pytest.raises(ValueError):
        _fact_file_commands(project, {"f999"})
    with pytest.raises(ValueError):
        _fact_file_commands(project, {"../f001"})


def test_invoke_stages_relative_files_before_starting_process() -> None:
    manager = _FakeManager()
    command = SimpleNamespace(
        files={
            "/tmp/prompt.txt": "prompt",
            "fact/f001.txt": "exact raw fact",
        },
        argv=["pi", "-p"],
        env=None,
        watch_dir=None,
        stdin_text=None,
    )
    worker = SimpleNamespace(env={})

    result = _invoke(
        manager, "proj_access", "container-1", worker, command, 10, lambda: None,
    )

    assert result.returncode == 0
    assert manager.writes == [
        ("container-1", "/tmp/prompt.txt", "prompt"),
        ("container-1", "/root/workspace/fact/f001.txt", "exact raw fact"),
    ]
    assert ("resolve", "container-1", "fact/f001.txt") in manager.events
    start_index = manager.events.index("start")
    assert all(
        index < start_index
        for index, event in enumerate(manager.events)
        if isinstance(event, tuple) and event[0] == "write"
    )


def test_invoke_write_failure_prevents_process_start() -> None:
    manager = _FakeManager(fail_write=True)
    command = SimpleNamespace(
        files={"fact/f001.txt": "raw"},
        argv=["pi", "-p"],
        env=None,
        watch_dir=None,
        stdin_text=None,
    )
    worker = SimpleNamespace(env={})

    with pytest.raises(RuntimeError, match="disk full"):
        _invoke(manager, "proj_access", "container-1", worker, command, 10, lambda: None)
    assert "start" not in manager.events
    assert "build" not in [event[0] for event in manager.events if isinstance(event, tuple)]


class _FakeDecideDriver:
    type_name = "fake"
    local = True

    def prepare_session(self) -> str:
        return "session"

    def build_decide(self, worker, prompt, session, **kwargs) -> DriverResult:
        return DriverResult(
            argv=["pi"],
            files={"/tmp/prompt.txt": "prompt"},
            session=session,
        )


class _FakeDecideClient:
    def heartbeat_decide(self, project_id, identity):
        return SimpleNamespace(ok=True, status_code=200)

    def release_decide(self, *args, **kwargs):
        return SimpleNamespace(ok=True, status_code=200)


def test_run_decide_task_adds_raw_fact_files_to_command(monkeypatch) -> None:
    captured: list[object] = []
    monkeypatch.setattr(decide_module, "get_driver", lambda *args: _FakeDecideDriver())

    def fake_invoke(manager, project_id, container, worker, command, *args, **kwargs):
        captured.append(command)
        return SimpleNamespace(returncode=1, timed_out=False, cancelled=False, stdout="", stderr="")

    monkeypatch.setattr(decide_module, "_invoke", fake_invoke)
    fact = _raw_fact()
    project = _project([Fact(id="origin", description="origin", kind="observation"), fact])
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="v2", execution="local"),
        tasks=SimpleNamespace(decide=SimpleNamespace(timeout=10, max_steps=3)),
    )
    worker = SimpleNamespace(type="fake", env={}, name="decide-1")
    identity = DecisionIdentity(
        "decision-1", 1, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "snapshot",
    )
    manager = SimpleNamespace()

    outcome = decide_module.run_decide_task(
        config,
        _FakeDecideClient(),
        manager,
        project,
        "graph",
        worker,
        identity=identity,
        compacted_fact_ids={"f001"},
    )

    assert outcome == "failed"
    assert len(captured) == 1
    files = captured[0].files
    assert files["/tmp/prompt.txt"] == "prompt"
    assert files["fact/f001.txt"] == fact.description
    assert files["fact/f001.txt"].encode("utf-8") == fact.description.encode("utf-8")


def test_run_decide_task_does_not_add_fact_files_when_ids_empty(monkeypatch) -> None:
    captured: list[object] = []
    monkeypatch.setattr(decide_module, "get_driver", lambda *args: _FakeDecideDriver())

    def fake_invoke(manager, project_id, container, worker, command, *args, **kwargs):
        captured.append(command)
        return SimpleNamespace(returncode=1, timed_out=False, cancelled=False, stdout="", stderr="")

    monkeypatch.setattr(decide_module, "_invoke", fake_invoke)
    project = _project([_raw_fact()])
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="default", execution="local"),
        tasks=SimpleNamespace(decide=SimpleNamespace(timeout=10, max_steps=3)),
    )
    worker = SimpleNamespace(type="fake", env={}, name="decide-1")
    identity = DecisionIdentity(
        "decision-1", 1, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "snapshot",
    )

    decide_module.run_decide_task(
        config,
        _FakeDecideClient(),
        SimpleNamespace(),
        project,
        "graph",
        worker,
        identity=identity,
    )
    assert captured[0].files == {"/tmp/prompt.txt": "prompt"}

class _PinManager(_FakeManager):
    def __init__(self) -> None:
        super().__init__()
        self.ensure_calls: list[str] = []
        self.inspect_calls: list[str] = []

    def ensure_running(self, project_id: str) -> str:
        self.events.append(("ensure", project_id))
        self.ensure_calls.append(project_id)
        return "worker-name"

    def inspect_container_id(self, ref: str) -> str:
        self.events.append(("inspect", ref))
        self.inspect_calls.append(ref)
        return "cid-pinned"


def test_invoke_pins_container_id_before_staging_and_exec() -> None:
    manager = _PinManager()
    command = SimpleNamespace(
        files={"fact/f001.txt": "raw"},
        argv=["pi"],
        env=None,
        watch_dir=None,
        stdin_text=None,
    )
    worker = SimpleNamespace(env={})

    _invoke(manager, "proj_access", None, worker, command, 10, lambda: None)

    assert manager.ensure_calls == ["proj_access"]
    assert manager.inspect_calls == ["worker-name"]
    assert manager.writes == [("cid-pinned", "/root/workspace/fact/f001.txt", "raw")]
    assert ("build", "cid-pinned", ["pi"]) in manager.events
    events = manager.events
    assert events.index(("ensure", "proj_access")) < events.index(("inspect", "worker-name"))
    assert events.index(("inspect", "worker-name")) < events.index("start")


def test_container_fact_path_is_workspace_scoped() -> None:
    class _Container:
        attrs = {"Config": {"WorkingDir": "/root/workspace"}}

    manager = ContainerManager.__new__(ContainerManager)
    manager._config = SimpleNamespace(workspace_dir=None)
    manager._client = SimpleNamespace(
        containers=SimpleNamespace(get=lambda name: _Container())
    )
    assert manager.workspace_file_path("cid", "fact/f001.txt") == "/root/workspace/fact/f001.txt"
    for path in ("../escape", "fact/../escape", "/etc/passwd", ""):
        with pytest.raises(ValueError):
            manager.workspace_file_path("cid", path)


def test_local_fact_staging_rejects_symlinked_fact_directory(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "workspaces")))
    workspace = Path(backend.ensure_running("proj_access"))
    outside = tmp_path / "outside"
    outside.mkdir()
    try:
        (workspace / "fact").symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip("Windows denied symlink creation (WinError 1314)")
        raise
    target = backend.workspace_file_path(str(workspace), "fact/f001.txt")
    with pytest.raises((ValueError, OSError)):
        backend.write_text_file(str(workspace), target, "raw")
    assert not (outside / "f001.txt").exists()


def test_run_decide_task_staging_failure_fails_before_launch_and_finalizes_pending(monkeypatch) -> None:
    events: list[object] = []
    monkeypatch.setattr(decide_module, "get_driver", lambda *args: _FakeDecideDriver())

    class _FailingManager:
        supports_session_ledger = True

        def container_name(self, project_id: str) -> str:
            return "rabbit-pentest-dispatch-proj_access"

        def container_interlock(self, name: str):
            return nullcontext()

        def ensure_running(self, project_id: str) -> str:
            events.append(("ensure", project_id))
            return "cid-1"

        def inspect_container_id(self, ref: str) -> str:
            events.append(("inspect", ref))
            return "cid-1"

        def workspace_file_path(self, container: str, relative: str) -> str:
            return f"/root/workspace/{relative}"

        def write_text_file(self, container: str, path: str, content: str) -> None:
            events.append(("write", container, path))
            if path.endswith("fact/f001.txt"):
                raise RuntimeError("staging failed")

        def build_exec_process(self, *args, **kwargs):
            raise AssertionError("process must not be built after staging failure")

        def get_container_by_id(self, container_id: str):
            return None

    monkeypatch.setattr(
        decide_module, "write_pending",
        lambda *args, **kwargs: events.append(("pending", args, kwargs)),
    )
    monkeypatch.setattr(
        decide_module, "complete_task_export",
        lambda *args, **kwargs: events.append(("complete_export", args, kwargs)),
    )

    class _Client(_FakeDecideClient):
        def __init__(self) -> None:
            self.releases: list[dict] = []

        def release_decide(self, *args, **kwargs):
            self.releases.append(kwargs)
            return SimpleNamespace(ok=True, status_code=200)

    client = _Client()
    project = _project([_raw_fact()])
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="v2", execution="container"),
        tasks=SimpleNamespace(decide=SimpleNamespace(timeout=10, max_steps=3)),
    )
    worker = SimpleNamespace(type="fake", env={}, name="decide-1")
    identity = DecisionIdentity(
        "decision-1", 1, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "snapshot",
    )

    outcome = decide_module.run_decide_task(
        config,
        client,
        _FailingManager(),
        project,
        "graph",
        worker,
        identity=identity,
        compacted_fact_ids={"f001"},
    )

    assert outcome == "failed"
    assert not any(event[0] == "build" for event in events if isinstance(event, tuple))
    assert ("inspect", "cid-1") in events
    assert ("write", "cid-1", "/tmp/prompt.txt") in events
    assert ("write", "cid-1", "/root/workspace/fact/f001.txt") in events
    pending_events = [event for event in events if isinstance(event, tuple) and event[0] == "pending"]
    assert len(pending_events) == 1
    export_events = [event for event in events if isinstance(event, tuple) and event[0] == "complete_export"]
    assert len(export_events) == 1
    assert export_events[0][2]["termination_confirmed"] is True
    assert client.releases[-1]["status"] == "failed"

def test_local_backend_invoke_stages_fact_bytes_for_process_read(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "workspaces")))
    raw = "exact raw fact ✓\nsecond line\n"
    command = SimpleNamespace(
        files={"fact/f001.txt": raw},
        argv=["/bin/sh", "-c", "cat fact/f001.txt"],
        env=None,
        watch_dir=None,
        stdin_text=None,
    )
    worker = SimpleNamespace(env={})

    result = _invoke(backend, "proj_access", None, worker, command, 10, lambda: None)

    assert result.returncode == 0
    assert result.stdout == raw
    workspace = Path(backend.ensure_running("proj_access"))
    assert (workspace / "fact" / "f001.txt").read_bytes() == raw.encode("utf-8")


def test_container_fact_file_archive_creates_nested_dir_with_exact_bytes() -> None:
    import io
    import tarfile

    content = "exact raw fact ✓\nline2"
    archive_path, raw = ContainerManager._text_file_archive(
        "/root/workspace/fact/f001.txt", content,
    )
    assert archive_path == "/root/workspace"
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r") as tar:
        names = tar.getnames()
        assert "fact" in names
        assert "fact/f001.txt" in names
        member = tar.getmember("fact/f001.txt")
        assert member.mode == 0o600
        assert tar.extractfile(member).read() == content.encode("utf-8")

