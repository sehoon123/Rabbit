from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from docker.errors import DockerException

from cairn.dispatcher.runtime import local_process as local_process_module
from cairn.dispatcher.runtime import process as process_module
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.process import ManagedProcess, ProcessResult


POSIX_ONLY = pytest.mark.skipif(os.name == "nt", reason="POSIX process groups are not available on Windows")


def test_process_result_observation_defaults_preserve_existing_constructors() -> None:
    result = ProcessResult(0, "stdout", "stderr")

    assert not result.reaped
    assert not result.pipes_drained
    assert result.processes_remaining is None


@POSIX_ONLY
def test_local_process_reports_normal_observations() -> None:
    process = LocalProcess(
        [sys.executable, "-c", "print('done')"],
        cwd=os.getcwd(),
        env=dict(os.environ),
        timeout_seconds=10,
    )
    process.start()

    result = process.communicate(timeout=20)

    assert result.returncode == 0
    assert result.stdout.strip() == "done"
    assert result.reaped
    assert result.pipes_drained
    assert result.processes_remaining is None


@POSIX_ONLY
def test_local_process_reports_unknown_when_child_outlives_reaped_parent(tmp_path: Path) -> None:
    pid_file = tmp_path / "child.pid"
    stop_file = tmp_path / "child.stop"
    child_code = """
import os
import pathlib
import sys
import time
with open(sys.argv[1], "w", encoding="utf-8") as handle:
    handle.write(str(os.getpid()))
stop = pathlib.Path(sys.argv[2])
deadline = time.monotonic() + 7
while not stop.exists() and time.monotonic() < deadline:
    time.sleep(0.05)
"""
    parent_code = """
import os
import subprocess
import sys
import time
subprocess.Popen([sys.executable, "-c", sys.argv[3], sys.argv[1], sys.argv[2]])
while not os.path.exists(sys.argv[1]):
    time.sleep(0.01)
"""
    process = LocalProcess(
        [sys.executable, "-c", parent_code, str(pid_file), str(stop_file), child_code],
        cwd=str(tmp_path),
        env=dict(os.environ),
        timeout_seconds=10,
        term_grace_seconds=1,
    )
    process.start()
    started = time.monotonic()

    try:
        result = process.communicate(timeout=20)

        assert time.monotonic() - started < 8
        assert pid_file.read_text().strip()
        assert result.reaped
        assert not result.pipes_drained
        assert result.processes_remaining is None
    finally:
        stop_file.write_text("stop", encoding="utf-8")


@POSIX_ONLY
def test_local_process_timeout_reports_cleanup_observations() -> None:
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        cwd=os.getcwd(),
        env=dict(os.environ),
        timeout_seconds=1,
        term_grace_seconds=1,
    )
    process.start()

    result = process.communicate(timeout=20)

    assert result.timed_out
    assert not result.cancelled
    assert result.cancel_reason is None
    assert result.reaped
    assert result.pipes_drained
    assert result.processes_remaining is None


@POSIX_ONLY
def test_local_process_cancel_reports_reason_and_cleanup_observations() -> None:
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        cwd=os.getcwd(),
        env=dict(os.environ),
        timeout_seconds=30,
        term_grace_seconds=1,
    )
    process.start()
    process.cancel("project stopped")

    result = process.communicate(timeout=20)

    assert result.cancelled
    assert result.cancel_reason == "project stopped"
    assert result.reaped
    assert result.pipes_drained
    assert result.processes_remaining is None


def test_local_process_read_error_is_not_reported_as_clean_pipe_drain() -> None:
    class ErrorPipe:
        def read(self, _size):
            raise OSError("synthetic read failure")

        def close(self):
            return None

    class EofPipe:
        def read(self, _size):
            return ""

        def close(self):
            return None

    process = LocalProcess(["unused"], cwd=".", env={})
    stdout = ErrorPipe()
    stderr = EofPipe()
    process._stdout_thread = threading.Thread(
        target=process._drain, args=(stdout, process._stdout_chunks, "stdout")
    )
    process._stderr_thread = threading.Thread(
        target=process._drain, args=(stderr, process._stderr_chunks, "stderr")
    )
    process._stdout_thread.start()
    process._stderr_thread.start()

    assert not process._finish_readers()
    assert not process._stdout_clean_eof
    assert process._stderr_clean_eof


def test_reaped_root_never_signals_a_reused_cached_process_group() -> None:
    class FakeProcess:
        returncode = None

        def wait(self, timeout=None):
            self.returncode = 0
            return 0

    process = LocalProcess(["unused"], cwd=".", env={})
    process._process = FakeProcess()  # type: ignore[assignment]
    process._process_group = 424242
    process._group_exists = lambda: True  # type: ignore[method-assign]
    signals: list[int] = []
    process._signal_group = signals.append  # type: ignore[method-assign]
    process._finish_readers = lambda: True  # type: ignore[method-assign]

    result = process.communicate(timeout=1)
    process.cancel("too late")
    process.kill()

    assert result.reaped
    assert result.processes_remaining is None
    assert signals == []


def test_cancel_and_kill_before_start_are_prompt_idempotent_requests() -> None:
    process = LocalProcess(["unused"], cwd=".", env={})

    started = time.monotonic()
    process.cancel("first reason")
    process.cancel("second reason")
    process.kill()
    process.kill()

    assert time.monotonic() - started < 0.1
    assert process._cancel_reason == "first reason"
    assert process._force_requested


def test_concurrent_cancel_never_signals_group_after_root_is_reaped() -> None:
    waiting = threading.Event()
    term_sent = threading.Event()

    class FakeProcess:
        returncode = None
        reaped = False

        def wait(self, timeout=None):
            waiting.set()
            if term_sent.wait(timeout):
                self.returncode = 0
                self.reaped = True
                return 0
            raise subprocess.TimeoutExpired("unused", timeout)

    fake = FakeProcess()
    process = LocalProcess(["unused"], cwd=".", env={}, term_grace_seconds=1)
    process._process = fake  # type: ignore[assignment]
    process._process_group = 424242
    process._group_exists = lambda: True  # type: ignore[method-assign]
    process._finish_readers = lambda: True  # type: ignore[method-assign]
    signals: list[tuple[int, bool]] = []

    def capture_signal(sig: int) -> None:
        signals.append((sig, fake.reaped))
        if sig == signal.SIGTERM:
            term_sent.set()

    process._signal_group = capture_signal  # type: ignore[method-assign]
    results: list[ProcessResult] = []
    communicate_thread = threading.Thread(target=lambda: results.append(process.communicate(10)))
    communicate_thread.start()
    assert waiting.wait(1)

    started = time.monotonic()
    process.cancel("project stopped")
    assert time.monotonic() - started < 0.1
    communicate_thread.join(timeout=2)
    assert not communicate_thread.is_alive()

    process.kill()
    assert results[0].reaped
    assert results[0].cancel_reason == "project stopped"
    assert signals == [(signal.SIGTERM, False)]


def test_concurrent_kill_returns_promptly_and_forces_directly() -> None:
    waiting = threading.Event()
    killed = threading.Event()

    class FakeProcess:
        returncode = None
        reaped = False

        def wait(self, timeout=None):
            waiting.set()
            if killed.wait(timeout):
                self.returncode = -signal.SIGKILL
                self.reaped = True
                return self.returncode
            raise subprocess.TimeoutExpired("unused", timeout)

    fake = FakeProcess()
    process = LocalProcess(["unused"], cwd=".", env={})
    process._process = fake  # type: ignore[assignment]
    process._process_group = 424242
    process._group_exists = lambda: True  # type: ignore[method-assign]
    process._finish_readers = lambda: True  # type: ignore[method-assign]
    signals: list[tuple[int, bool]] = []

    def capture_signal(sig: int) -> None:
        signals.append((sig, fake.reaped))
        killed.set()

    process._signal_group = capture_signal  # type: ignore[method-assign]
    results: list[ProcessResult] = []
    communicate_thread = threading.Thread(target=lambda: results.append(process.communicate(10)))
    communicate_thread.start()
    assert waiting.wait(1)

    started = time.monotonic()
    process.kill()
    assert time.monotonic() - started < 0.1
    communicate_thread.join(timeout=2)

    assert not communicate_thread.is_alive()
    assert results[0].reaped
    assert not results[0].cancelled
    assert signals == [(signal.SIGKILL, False)]


@POSIX_ONLY
def test_local_process_permission_ambiguous_group_probe_reports_unknown(monkeypatch) -> None:
    process = LocalProcess(
        [sys.executable, "-c", "pass"],
        cwd=os.getcwd(),
        env=dict(os.environ),
        timeout_seconds=10,
    )
    process.start()

    def deny_probe(_process_group: int, sig: int) -> None:
        assert sig == 0
        raise PermissionError

    monkeypatch.setattr(local_process_module.os, "killpg", deny_probe)
    result = process.communicate(timeout=20)

    assert result.reaped
    assert result.pipes_drained
    assert result.processes_remaining is None


class FakeAPI:
    def __init__(self, stream: Any, exit_code: int | None):
        self.stream = stream
        self.exit_code = exit_code

    def exec_create(self, *_args, **_kwargs) -> dict[str, str]:
        return {"Id": "exec-1"}

    def exec_start(self, *_args, **_kwargs):
        return self.stream

    def exec_inspect(self, _exec_id: str) -> dict[str, Any]:
        return {"Running": False, "ExitCode": self.exit_code}


class FakeStream:
    def __init__(self, chunks: list[tuple[bytes | None, bytes | None]]):
        self._chunks = iter(chunks)
        self.closed = False

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._chunks)

    def close(self) -> None:
        self.closed = True


class BrokenStream(FakeStream):
    def __next__(self):
        raise DockerException("stream failed")


def managed_process(stream: FakeStream, exit_code: int | None) -> ManagedProcess:
    api = FakeAPI(stream, exit_code)
    container = SimpleNamespace(
        id="container-1",
        name="test-container",
        client=SimpleNamespace(api=api),
    )
    return ManagedProcess(container, ["worker"], {})  # type: ignore[arg-type]


def test_managed_process_reports_observed_exec_and_stream_but_unknown_children() -> None:
    stream = FakeStream([(b"out", b"err")])
    process = managed_process(stream, 0)
    process.start()

    result = process.communicate(timeout=1)

    assert result.returncode == 0
    assert result.stdout == "out"
    assert result.stderr == "err"
    assert result.reaped
    assert result.pipes_drained
    assert result.processes_remaining is None
    assert stream.closed


def test_managed_process_does_not_report_failed_stream_as_drained() -> None:
    process = managed_process(BrokenStream([]), 0)
    process.start()

    result = process.communicate(timeout=1)

    assert result.reaped
    assert not result.pipes_drained
    assert result.processes_remaining is None


def test_managed_process_does_not_report_unobserved_exit_as_reaped(monkeypatch) -> None:
    monkeypatch.setattr(process_module, "EXEC_KILL_JOIN_TIMEOUT_SECONDS", 0.0)
    process = managed_process(FakeStream([]), None)
    process.start()

    result = process.communicate(timeout=1)

    assert not result.reaped
    assert result.pipes_drained
    assert result.processes_remaining is None
