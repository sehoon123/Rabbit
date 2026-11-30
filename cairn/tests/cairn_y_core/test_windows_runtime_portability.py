from __future__ import annotations

import ctypes
import io
import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from cairn.dispatcher import config as config_module
from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.runtime import fs as runtime_fs
from cairn.dispatcher.runtime import local_process as local_process_module
from cairn.dispatcher.runtime.local_process import (
    LocalProcess,
    process_group_popen_options,
    windows_bootstrap_command,
    windows_taskkill_command,
)
from cairn.dispatcher.runtime.process import ProcessStartRejected
from cairn.dispatcher.runtime import windows_job as windows_job_module
from cairn.dispatcher.runtime.windows_job import WindowsJob
from cairn.dispatcher.workers.adapters.pi import PiDriver


def _pi_worker(tmp_path: Path, **env_overrides: str) -> WorkerConfig:
    env = {
        "PI_MODEL": "model-id",
        "PI_BASE_URL": "https://provider.invalid/v1",
        "PI_API_KEY": "not-a-real-key",
        "PI_PROVIDER_API": "openai-completions",
        "PI_CODING_AGENT_DIR": str(tmp_path / "Pi 상태 & 한글"),
        **env_overrides,
    }
    return WorkerConfig.model_validate({
        "name": "pi-local",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": env,
    })


def test_shell_free_pi_command_prefix_preserves_windows_argv(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conflicting_tmpdir = tmp_path / "conflicting-tmpdir"
    monkeypatch.setenv("TMPDIR", str(conflicting_tmpdir))
    monkeypatch.setattr(config_module, "_HOST_OS_NAME", "nt")
    prefix = [
        r"C:\Program Files\nodejs\node.exe",
        'C:\\사용자 폴더\\Pi & tools\\cli "entry".js',
    ]
    worker = _pi_worker(
        tmp_path,
        PI_CLI_COMMAND_JSON=json.dumps(prefix, ensure_ascii=False),
    )
    driver = PiDriver(local=True)

    argv = driver.build_execute(worker, "raw prompt & value", None).argv

    assert argv[:2] == prefix
    assert argv[-2:] == ["-p", "raw prompt & value"]
    assert not any(item in argv for item in ("/usr/bin/env", "/bin/sh", "cmd.exe"))
    assert "not-a-real-key" not in argv
    assert driver.local_binary(worker) == prefix[0]
    models_path = tmp_path / "Pi 상태 & 한글" / "models.json"
    assert not models_path.exists()
    process_state = driver.prepare_process_state(worker)
    attempt_dir = Path(process_state.env["PI_CODING_AGENT_DIR"])
    assert attempt_dir.parent == tmp_path / "Pi 상태 & 한글" / "attempts"
    models_path = attempt_dir / "models.json"

    payload = json.loads(models_path.read_text(encoding="utf-8"))
    model = payload["providers"]["cairn"]["models"][0]
    assert "contextWindow" not in model

    assert not (conflicting_tmpdir / "cairn-pi" / "pi-local" / "models.json").exists()
    process_state.cleanup()
    assert not models_path.exists()
    assert (tmp_path / "Pi 상태 & 한글" / "sessions").is_dir()


def test_blank_optional_context_window_is_omitted(tmp_path: Path) -> None:
    worker = _pi_worker(tmp_path, PI_MODEL_CONTEXT_WINDOW="   ")
    process_state = PiDriver(local=True).prepare_process_state(worker)

    payload = json.loads(
        (Path(process_state.env["PI_CODING_AGENT_DIR"]) / "models.json").read_text(
            encoding="utf-8",
        )
    )
    assert "contextWindow" not in payload["providers"]["cairn"]["models"][0]


def test_optional_context_window_is_emitted_only_when_configured(tmp_path: Path) -> None:
    worker = _pi_worker(tmp_path, PI_MODEL_CONTEXT_WINDOW="32768")
    driver = PiDriver(local=True)
    driver.build_decide(worker, "prompt", None)
    assert not (tmp_path / "Pi 상태 & 한글" / "models.json").exists()
    process_state = driver.prepare_process_state(worker)

    payload = json.loads(
        (Path(process_state.env["PI_CODING_AGENT_DIR"]) / "models.json").read_text(
            encoding="utf-8",
        )
    )
    assert payload["providers"]["cairn"]["models"][0]["contextWindow"] == 32768


@pytest.mark.parametrize(
    "value",
    ["{}", "[]", '["pi", ""]', '["   "]', '["pi\\u0000.exe"]', '[1]', "not-json"],
)
def test_pi_command_prefix_rejects_non_argv_json(value: str) -> None:
    with pytest.raises(ValidationError, match="PI_CLI_COMMAND_JSON"):
        _pi_worker(Path("unused"), PI_CLI_COMMAND_JSON=value)


@pytest.mark.parametrize("entry_point", [r"\Rabbit\pi.js", "/Rabbit/pi.js", "C:pi.js"])
def test_windows_pi_command_rejects_current_drive_relative_entry_point(
    entry_point: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(config_module, "_HOST_OS_NAME", "nt")

    with pytest.raises(ValidationError, match="host-absolute"):
        _pi_worker(
            Path("unused"),
            PI_CLI_COMMAND_JSON=json.dumps([r"C:\node.exe", entry_point]),
        )


def test_empty_custom_provider_values_use_host_pi_configuration(tmp_path: Path) -> None:
    worker = WorkerConfig.model_validate({
        "name": "pi-local",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_MODEL": "", "PI_BASE_URL": "", "PI_API_KEY": "", "PI_PROVIDER_API": ""},
    })
    driver = PiDriver(local=True)

    argv = driver.build_decide(worker, "prompt", None).argv

    assert argv[0] == "pi"
    assert "--provider" not in argv
    assert driver.prepare_process_state(worker).env == {}


def test_windows_filesystem_helpers_skip_posix_descriptor_operations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(runtime_fs, "PLATFORM_NAME", "nt")
    monkeypatch.setattr(
        runtime_fs.os,
        "fchmod",
        lambda *_args: (_ for _ in ()).throw(AssertionError("fchmod called")),
    )
    monkeypatch.setattr(
        runtime_fs.os,
        "open",
        lambda *_args: (_ for _ in ()).throw(AssertionError("directory open called")),
    )

    runtime_fs.restrict_private_directory(tmp_path)
    runtime_fs.restrict_private_file_descriptor(123)
    runtime_fs.fsync_directory_if_supported(tmp_path)


class _KernelFunction:
    def __init__(self, implementation):
        self.implementation = implementation
        self.argtypes = None
        self.restype = None

    def __call__(self, *args):
        return self.implementation(*args)


class _FakeKernel32:
    def __init__(self):
        self.active = 1
        self.limit_flags = None
        self.assigned = []
        self.closed = []
        self.terminated = []
        self.CreateJobObjectW = _KernelFunction(lambda *_args: 123)
        self.SetInformationJobObject = _KernelFunction(self._set_information)
        self.AssignProcessToJobObject = _KernelFunction(self._assign)
        self.QueryInformationJobObject = _KernelFunction(self._query)
        self.TerminateJobObject = _KernelFunction(self._terminate)
        self.CloseHandle = _KernelFunction(self._close)

    def _set_information(self, _handle, _kind, information, _size):
        value = ctypes.cast(
            information,
            ctypes.POINTER(windows_job_module._ExtendedLimitInformation),
        ).contents
        self.limit_flags = value.BasicLimitInformation.LimitFlags
        return 1

    def _assign(self, job_handle, process_handle):
        self.assigned.append((int(job_handle.value), int(process_handle.value)))
        return 1

    def _query(self, _handle, _kind, information, _size, _returned):
        value = ctypes.cast(
            information,
            ctypes.POINTER(windows_job_module._BasicAccountingInformation),
        ).contents
        value.ActiveProcesses = self.active
        return 1

    def _terminate(self, handle, exit_code):
        self.terminated.append((int(handle.value), int(getattr(exit_code, "value", exit_code))))
        self.active = 0
        return 1

    def _close(self, handle):
        self.closed.append(int(handle.value))
        return 1


def test_windows_job_owns_assigns_terminates_and_closes() -> None:
    kernel = _FakeKernel32()
    job = WindowsJob.create_kill_on_close(kernel)
    process = SimpleNamespace(_handle=456)

    job.assign(process)
    assert job.active_process_count() == 1
    job.terminate(exit_code=7)
    assert job.wait_empty(0.1)
    job.close()
    assert job.active_process_count() is None
    assert job.wait_empty(0) is False
    job.close()

    assert kernel.limit_flags == windows_job_module.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    assert kernel.assigned == [(123, 456)]
    assert kernel.terminated == [(123, 7)]
    assert kernel.closed == [123]


def test_windows_job_query_failure_is_unknown_not_empty() -> None:
    kernel = _FakeKernel32()
    kernel.QueryInformationJobObject = _KernelFunction(lambda *_args: 0)
    job = WindowsJob.create_kill_on_close(kernel)

    assert job.active_process_count() is None
    assert job.wait_empty(0.01) is False
    job.close()


def test_platform_spawn_options_and_absolute_taskkill_command() -> None:
    assert process_group_popen_options("posix") == {"start_new_session": True}
    assert process_group_popen_options("nt") == {
        "creationflags": getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
    }
    bootstrap = windows_bootstrap_command(["node.exe", "pi.js", "-p", "한글 & prompt"])
    assert bootstrap[1:3] == ["-I", "-S"]
    assert Path(bootstrap[3]).name == "windows_job_bootstrap.py"
    assert bootstrap[4:] == ["node.exe", "pi.js", "-p", "한글 & prompt"]
    assert windows_taskkill_command(r"C:\Windows", 42) == [
        str(Path(r"C:\Windows") / "System32" / "taskkill.exe"),
        "/PID",
        "42",
        "/T",
        "/F",
    ]


def test_windows_bootstrap_forwards_exact_argv_only_after_valid_release(tmp_path: Path) -> None:
    shadow = tmp_path / "cairn" / "dispatcher" / "runtime"
    shadow.mkdir(parents=True)
    for package in (tmp_path / "cairn", tmp_path / "cairn" / "dispatcher", shadow):
        (package / "__init__.py").write_text("", encoding="utf-8")
    shadow_marker = tmp_path / "shadow-ran"
    (shadow / "windows_job_bootstrap.py").write_text(
        f"from pathlib import Path\nPath({str(shadow_marker)!r}).touch()\n",
        encoding="utf-8",
    )
    value = "한글 & (raw value)"
    bootstrap = windows_bootstrap_command([
        sys.executable,
        "-c",
        "import sys; print(sys.argv[1])",
        value,
    ])
    released = subprocess.run(
        bootstrap,
        cwd=tmp_path,
        input="rabbit-job-assigned\n",
        text=True,
        capture_output=True,
        check=False,
        timeout=10,
    )
    assert released.returncode == 0
    assert released.stdout.strip() == value
    assert not shadow_marker.exists()

    marker = tmp_path / "must-not-exist"
    rejected = subprocess.run(
        windows_bootstrap_command([
            sys.executable,
            "-c",
            "from pathlib import Path; import sys; Path(sys.argv[1]).touch()",
            str(marker),
        ]),
        input="wrong-token\n",
        text=True,
        capture_output=True,
        check=False,
        timeout=10,
    )
    assert rejected.returncode == 125
    assert not marker.exists()


def test_windows_worker_launch_fails_closed_without_job_containment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        local_process_module.WindowsJob,
        "create_kill_on_close",
        lambda: (_ for _ in ()).throw(OSError("unavailable")),
    )
    monkeypatch.setattr(
        local_process_module.subprocess,
        "Popen",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("bootstrap must not start without a Job Object")
        ),
    )
    process = LocalProcess(["node.exe"], cwd=".", env={}, platform_name="nt")

    with pytest.raises(RuntimeError, match="containment is required"):
        process.start()


def test_windows_worker_launch_fails_closed_when_job_assignment_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = []

    class _Process:
        pid = 55
        returncode = None

        def __init__(self):
            self.stdin = io.StringIO()
            self.stdout = io.StringIO()
            self.stderr = io.StringIO()

        def kill(self):
            events.append("kill")

        def wait(self, timeout):
            events.append("wait")
            self.returncode = 1
            return 1

    class _Job:
        def assign(self, _process):
            events.append("assign")
            raise OSError("assignment denied")

        def terminate(self):
            events.append("terminate")

        def close(self):
            events.append("close")

    monkeypatch.setattr(
        local_process_module.WindowsJob,
        "create_kill_on_close",
        lambda: _Job(),
    )
    monkeypatch.setattr(
        local_process_module.subprocess,
        "Popen",
        lambda *_args, **_kwargs: _Process(),
    )
    process = LocalProcess(["node.exe"], cwd=".", env={}, platform_name="nt")

    with pytest.raises(RuntimeError, match="assignment failed"):
        process.start()

    assert events == ["assign", "terminate", "close", "kill", "wait"]
    assert not any(event == "release" for event in events)


def test_windows_cancellation_after_job_assignment_never_releases_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = []

    class _Input(io.StringIO):
        def write(self, value):
            events.append(("release", value))
            return super().write(value)

    class _Process:
        pid = 55
        returncode = None

        def __init__(self):
            self.stdin = _Input()
            self.stdout = io.StringIO()
            self.stderr = io.StringIO()

        def kill(self):
            events.append(("kill", None))

        def wait(self, timeout):
            events.append(("wait", timeout))
            self.returncode = 1
            return 1

    class _Job:
        def assign(self, _process):
            events.append(("assign", None))

        def terminate(self):
            events.append(("terminate", None))

        def close(self):
            events.append(("close", None))

    monkeypatch.setattr(
        local_process_module.WindowsJob,
        "create_kill_on_close",
        lambda: _Job(),
    )
    monkeypatch.setattr(
        local_process_module.subprocess,
        "Popen",
        lambda *_args, **_kwargs: _Process(),
    )
    process = LocalProcess(["node.exe"], cwd=".", env={}, platform_name="nt")

    def cancel_during_admission() -> bool:
        events.append(("admission", None))
        process.cancel("project stopped")
        return True

    with pytest.raises(ProcessStartRejected):
        process.start(cancel_during_admission)

    names = [event[0] for event in events]
    assert names.index("assign") < names.index("admission")
    assert "release" not in names
    assert names[-4:] == ["terminate", "close", "kill", "wait"]


def test_windows_reader_start_failure_terminates_job_before_cleanup_is_safe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = []

    class _Input(io.StringIO):
        def write(self, value):
            events.append(("release", value))
            return super().write(value)

    class _Process:
        pid = 55
        returncode = None

        def __init__(self):
            self.stdin = _Input()
            self.stdout = io.StringIO()
            self.stderr = io.StringIO()

        def kill(self):
            events.append(("kill", None))

        def wait(self, timeout):
            events.append(("wait", timeout))
            self.returncode = 1
            return 1

    class _Job:
        def assign(self, _process):
            events.append(("assign", None))

        def terminate(self):
            events.append(("terminate", None))

        def wait_empty(self, timeout):
            events.append(("empty", timeout))
            return True

        def close(self):
            events.append(("close", None))

    class _Reader:
        def __init__(self, **_kwargs):
            pass

        def start(self):
            raise RuntimeError("reader start failed")

        def is_alive(self):
            return False

    monkeypatch.setattr(
        local_process_module.WindowsJob,
        "create_kill_on_close",
        lambda: _Job(),
    )
    monkeypatch.setattr(
        local_process_module.subprocess,
        "Popen",
        lambda *_args, **_kwargs: _Process(),
    )
    monkeypatch.setattr(local_process_module.threading, "Thread", _Reader)
    process = LocalProcess(["node.exe"], cwd=".", env={}, platform_name="nt")

    with pytest.raises(RuntimeError, match="reader start failed"):
        process.start()

    names = [event[0] for event in events]
    assert names.index("release") < names.index("terminate")
    assert names.index("terminate") < names.index("empty") < names.index("close")
    assert process.transient_state_cleanup_safe() is True


def test_windows_bootstrap_is_assigned_to_job_before_target_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = []

    class _Input(io.StringIO):
        def write(self, value):
            events.append(("release", value))
            return super().write(value)

        def flush(self):
            events.append(("flush", None))
            return super().flush()

    class _Process:
        pid = 55
        returncode = None

        def __init__(self):
            self.stdin = _Input()
            self.stdout = io.StringIO("")
            self.stderr = io.StringIO("")

        def kill(self):
            events.append(("kill", None))

    class _Job:
        def assign(self, process):
            assert process.pid == 55
            events.append(("assign", None))

        def terminate(self):
            events.append(("terminate", None))

        def close(self):
            events.append(("close", None))

    job = _Job()
    monkeypatch.setattr(
        local_process_module.WindowsJob,
        "create_kill_on_close",
        lambda: events.append(("create-job", None)) or job,
    )

    def fake_popen(command, **kwargs):
        events.append(("popen", command, kwargs))
        return _Process()

    monkeypatch.setattr(local_process_module.subprocess, "Popen", fake_popen)
    process = LocalProcess(
        ["node.exe", "pi.js", "-p", "prompt & value"],
        cwd=".",
        env={},
        platform_name="nt",
    )

    process.start()

    names = [event[0] for event in events]
    assert names.index("assign") < names.index("release")
    popen = next(event for event in events if event[0] == "popen")
    assert popen[1][1:3] == ["-I", "-S"]
    assert Path(popen[1][3]).name == "windows_job_bootstrap.py"
    assert popen[1][-4:] == ["node.exe", "pi.js", "-p", "prompt & value"]
    assert popen[2]["stdin"] is subprocess.PIPE
    assert popen[2]["creationflags"] == getattr(
        subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200,
    )
    assert ("release", "rabbit-job-assigned\n") in events
    job.close()


def test_windows_job_finalizer_kills_descendants_after_console_failure_and_root_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Process:
        pid = 91
        returncode = 0

        def send_signal(self, _signal):
            raise OSError("console signal unavailable")

        def terminate(self):
            raise OSError("root already exited")

    class _Job:
        def __init__(self):
            self.terminated = 0
            self.closed = 0

        def active_process_count(self):
            return 1

        def terminate(self):
            self.terminated += 1

        def wait_empty(self, _timeout):
            return True

        def close(self):
            self.closed += 1

    monkeypatch.setattr(local_process_module.signal, "CTRL_BREAK_EVENT", 1, raising=False)
    process = LocalProcess(["unused"], cwd=".", env={}, platform_name="nt")
    process._process = _Process()
    job = _Job()
    process._windows_job = job

    assert process._signal_windows_tree(force=False) is False
    process._finalize_windows_tree()

    assert job.terminated == 1
    assert job.closed == 1
    assert process._windows_job is None
    assert process._group_absent_observed is True


def test_windows_force_uses_job_and_taskkill_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Process:
        pid = 91
        returncode = None
        _handle = 92

        def wait(self, timeout):
            raise subprocess.TimeoutExpired("pi", timeout)

        def kill(self):
            raise AssertionError("root-only kill must not be used")

    class _Job:
        def __init__(self, fail=False):
            self.fail = fail
            self.terminated = 0

        def terminate(self):
            self.terminated += 1
            if self.fail:
                raise OSError("job failed")

    process = LocalProcess(
        ["unused"],
        cwd=".",
        env={"SystemRoot": r"C:\Windows"},
        platform_name="nt",
    )
    process._process = _Process()
    job = _Job()
    process._windows_job = job
    assert process._signal_owned_process(force=True)
    assert job.terminated == 1

    captured = []
    process._windows_job = _Job(fail=True)
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda command, **kwargs: captured.append((command, kwargs))
        or SimpleNamespace(returncode=0),
    )
    process._target_released = True
    assert process._signal_owned_process(force=True)
    assert captured[0][0][-4:] == ["/PID", "91", "/T", "/F"]
    assert captured[0][1]["shell"] is False
    assert process._group_absent_observed is False
    assert process.transient_state_cleanup_safe() is False
