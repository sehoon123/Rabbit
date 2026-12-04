from __future__ import annotations

import errno
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from docker.errors import DockerException

from cairn.dispatcher.runtime import local_process as local_process_module
from cairn.dispatcher.runtime import process as process_module
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.process import ManagedProcess, ProcessResult


POSIX_ONLY = pytest.mark.skipif(os.name == "nt", reason="POSIX process groups are not available on Windows")


def _install_fake_waitid(monkeypatch, waitid) -> None:
    monkeypatch.setattr(local_process_module.os, "waitid", waitid, raising=False)
    for name, value in (
        ("P_PID", 1),
        ("WEXITED", 2),
        ("WNOHANG", 4),
        ("WNOWAIT", 8),
    ):
        monkeypatch.setattr(local_process_module.os, name, value, raising=False)


def test_process_result_observation_defaults_preserve_existing_constructors() -> None:
    result = ProcessResult(0, "stdout", "stderr")

    assert not result.reaped
    assert not result.pipes_drained
    assert result.processes_remaining is None
    assert result.cleanup_supervisor_id is None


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
        target=process._drain, args=(stdout, process._stdout, "stdout")
    )
    process._stderr_thread = threading.Thread(
        target=process._drain, args=(stderr, process._stderr, "stderr")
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


@POSIX_ONLY
def test_concurrent_cancel_never_signals_group_after_root_is_reaped(monkeypatch) -> None:
    waiting = threading.Event()

    class FakeProcess:
        pid = 12345
        returncode = None
        exited = False
        reaped = False

        def wait(self, timeout=None):
            assert self.exited
            self.returncode = 0
            self.reaped = True
            return 0

    fake = FakeProcess()

    def waitid(_idtype, _pid, _options):
        waiting.set()
        return SimpleNamespace() if fake.exited else None

    _install_fake_waitid(monkeypatch, waitid)
    process = LocalProcess(["unused"], cwd=".", env={}, term_grace_seconds=1)
    process._process = fake  # type: ignore[assignment]
    process._process_group = 424242
    process._group_exists = lambda: True  # type: ignore[method-assign]
    process._finish_readers = lambda: True  # type: ignore[method-assign]
    signals: list[tuple[int, bool]] = []

    def capture_signal(sig: int) -> None:
        signals.append((sig, fake.reaped))
        fake.exited = True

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


@POSIX_ONLY
def test_waitid_enosys_permanently_falls_back_to_popen_wait(monkeypatch) -> None:
    class FakeProcess:
        pid = 12345
        returncode = None
        wait_calls = 0

        def wait(self, timeout=None):
            self.wait_calls += 1
            self.returncode = 7
            return 7

    fake = FakeProcess()
    waitid_calls = 0

    def unavailable_waitid(_idtype, _pid, _options):
        nonlocal waitid_calls
        waitid_calls += 1
        raise OSError(errno.ENOSYS, "waitid unavailable")

    _install_fake_waitid(monkeypatch, unavailable_waitid)
    process = LocalProcess(["unused"], cwd=".", env={})
    process._process = fake  # type: ignore[assignment]
    process._finish_readers = lambda: True  # type: ignore[method-assign]

    result = process.communicate(timeout=1)

    assert result.returncode == 7
    assert result.reaped
    assert not result.timed_out
    assert fake.wait_calls == 1
    assert waitid_calls == 1
    assert process._waitid_state == "unsupported"


def test_missing_waitid_attribute_uses_popen_wait_fallback(monkeypatch) -> None:
    class FakeProcess:
        pid = 12345
        returncode = None

        def wait(self, timeout=None):
            self.returncode = 4
            return 4

    _install_fake_waitid(monkeypatch, lambda *_args: None)
    monkeypatch.delattr(local_process_module.os, "WNOWAIT")
    fake = FakeProcess()
    process = LocalProcess(["unused"], cwd=".", env={})
    process._process = fake  # type: ignore[assignment]
    process._finish_readers = lambda: True  # type: ignore[method-assign]

    result = process.communicate(timeout=1)

    assert result.returncode == 4
    assert result.reaped
    assert process._waitid_state == "unsupported"


@POSIX_ONLY
def test_waitid_echild_permanently_disables_all_signalling(monkeypatch) -> None:
    class FakeProcess:
        pid = 12345
        returncode = None
        wait_calls = 0
        terminate_calls = 0
        kill_calls = 0

        def wait(self, timeout=None):
            self.wait_calls += 1
            raise AssertionError("ownership loss must not fall back to wait")

        def terminate(self):
            self.terminate_calls += 1

        def kill(self):
            self.kill_calls += 1

    def lost_waitid(_idtype, _pid, _options):
        raise ChildProcessError

    _install_fake_waitid(monkeypatch, lost_waitid)
    fake = FakeProcess()
    process = LocalProcess(["unused"], cwd=".", env={})
    process._process = fake  # type: ignore[assignment]
    process._process_group = 424242
    process._group_exists = lambda: True  # type: ignore[method-assign]
    process._finish_readers = lambda: True  # type: ignore[method-assign]
    group_signals: list[int] = []
    process._signal_group = group_signals.append  # type: ignore[method-assign]
    process.cancel("stop")

    result = process.communicate(timeout=1)
    process.cancel("too late")
    process.kill()

    assert not result.reaped
    assert result.processes_remaining is None
    assert fake.wait_calls == 0
    assert fake.terminate_calls == 0
    assert fake.kill_calls == 0
    assert group_signals == []
    assert process._root_ownership == "lost"
    assert process._process_group is None


@POSIX_ONLY
def test_unexpected_waitid_error_fails_closed_without_signalling(monkeypatch) -> None:
    class FakeProcess:
        pid = 12345
        returncode = None
        terminate_calls = 0

        def terminate(self):
            self.terminate_calls += 1

    def broken_waitid(_idtype, _pid, _options):
        raise OSError(errno.EIO, "unexpected waitid failure")

    _install_fake_waitid(monkeypatch, broken_waitid)
    fake = FakeProcess()
    process = LocalProcess(["unused"], cwd=".", env={})
    process._process = fake  # type: ignore[assignment]
    process._process_group = 424242
    process._group_exists = lambda: True  # type: ignore[method-assign]
    process._finish_readers = lambda: True  # type: ignore[method-assign]
    group_signals: list[int] = []
    process._signal_group = group_signals.append  # type: ignore[method-assign]
    process.cancel("stop")

    result = process.communicate(timeout=1)

    assert not result.reaped
    assert fake.terminate_calls == 0
    assert group_signals == []
    assert process._root_ownership == "lost"


def test_missing_sigkill_uses_popen_kill_without_group_signal(monkeypatch) -> None:
    class FakeProcess:
        pid = 12345
        returncode = None
        kill_calls = 0

        def wait(self, timeout=None):
            raise subprocess.TimeoutExpired("unused", timeout)

        def kill(self):
            self.kill_calls += 1

    _install_fake_waitid(monkeypatch, lambda *_args: None)
    monkeypatch.setattr(local_process_module, "signal", SimpleNamespace(SIGTERM=15))
    fake = FakeProcess()
    process = LocalProcess(["unused"], cwd=".", env={})
    process._process = fake  # type: ignore[assignment]
    process._process_group = 424242
    process._group_exists = lambda: None  # type: ignore[method-assign]
    group_signals: list[int] = []
    process._signal_group = group_signals.append  # type: ignore[method-assign]

    assert process._signal_owned_process(force=True)
    assert fake.kill_calls == 1
    assert group_signals == []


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
        try:
            return super().__next__()
        except StopIteration:
            raise DockerException("stream failed") from None


def managed_process(api: FakeAPI, *, exec_run: Callable[..., Any] | None = None) -> ManagedProcess:
    container = SimpleNamespace(
        id="container-1",
        name="test-container",
        client=SimpleNamespace(api=api),
        exec_run=exec_run,
    )
    return ManagedProcess(container, ["worker"], {})  # type: ignore[arg-type]


def test_managed_process_reports_observed_exec_and_stream_but_unknown_children() -> None:
    stream = FakeStream([(b"out", b"err")])
    process = managed_process(FakeAPI(stream, 0))
    process.start()

    result = process.communicate(timeout=1)

    assert result.returncode == 0
    assert result.stdout == "out"
    assert result.stderr == "err"
    assert result.reaped
    assert result.pipes_drained
    assert result.processes_remaining is None
    assert stream.closed


@pytest.mark.parametrize("complete", [False, True], ids=["failed-stream", "drained-stream"])
def test_managed_process_short_stdout_requires_complete_capture(complete: bool) -> None:
    answer = '{"accepted":true}'
    stream_type = FakeStream if complete else BrokenStream
    process = managed_process(FakeAPI(stream_type([(answer.encode(), None)]), 0))
    process.start()

    result = process.communicate(timeout=1)

    assert result.returncode == 0 and result.reaped
    assert result.pipes_drained is complete
    assert result.processes_remaining is None
    assert result.stdout == answer
    if complete:
        assert result.stdout_for_response() == answer
    else:
        with pytest.raises(ValueError, match="incomplete_response"):
            result.stdout_for_response()


def test_managed_process_does_not_report_unobserved_exit_as_reaped(monkeypatch) -> None:
    monkeypatch.setattr(process_module, "EXEC_KILL_JOIN_TIMEOUT_SECONDS", 0.0)
    process = managed_process(FakeAPI(FakeStream([]), None))
    process.start()

    result = process.communicate(timeout=1)

    assert not result.reaped
    assert result.pipes_drained
    assert result.processes_remaining is None


@pytest.mark.parametrize("stop", ["cancel", "timeout"])
def test_managed_process_stop_after_create_vetoes_delayed_reader(monkeypatch, stop) -> None:
    api = Mock(wraps=FakeAPI(FakeStream([(b"worker ran", None)]), 0))
    exec_run = Mock()
    process = managed_process(api, exec_run=exec_run)
    reader_waiting = threading.Event()
    resume_reader = threading.Event()
    read_stream = Mock(wraps=process._read_stream)

    def delayed_reader() -> None:
        reader_waiting.set()
        assert resume_reader.wait(5)
        read_stream()

    monkeypatch.setattr(process, "_read_stream", delayed_reader)
    process.start()
    try:
        assert reader_waiting.wait(5)
        api.exec_create.assert_called_once()
        if stop == "cancel":
            process.cancel("project stopped")
        else:
            monkeypatch.setattr(process_module, "EXEC_KILL_JOIN_TIMEOUT_SECONDS", 0.0)
            expired = process.communicate(timeout=0)
            assert expired.timed_out and not expired.reaped and not expired.pipes_drained
            assert not expired.docker_stop_pending
        api.exec_start.assert_not_called()
    finally:
        resume_reader.set()

    result = process.communicate(timeout=5)

    read_stream.assert_called_once_with()
    api.exec_start.assert_not_called()
    api.exec_inspect.assert_not_called()
    exec_run.assert_not_called()
    assert result.cancelled is (stop == "cancel")
    assert result.cancel_reason == ("project stopped" if stop == "cancel" else None)
    assert result.timed_out is (stop == "timeout")
    assert result.returncode != 0
    assert result.stdout == result.stderr == ""
    assert not result.reaped and not result.pipes_drained


def test_managed_process_cancel_during_exec_start_fences_running_exec() -> None:
    api = Mock(wraps=FakeAPI([], None))
    start_entered = threading.Event()
    finish_start = threading.Event()
    killed = threading.Event()

    def output() -> Iterator[tuple[bytes, None]]:
        yield b"worker ran", None
        assert killed.wait(5)

    def exec_start(*_args, **_kwargs) -> Iterator[tuple[bytes, None]]:
        start_entered.set()
        assert finish_start.wait(5)
        api.exec_inspect.return_value = {"Running": True, "Pid": 42, "ExitCode": None}
        return output()

    def kill_pid(*_args, **_kwargs) -> SimpleNamespace:
        api.exec_inspect.return_value = {"Running": False, "ExitCode": 137}
        killed.set()
        return SimpleNamespace(exit_code=0)

    api.exec_start.side_effect = exec_start
    exec_run = Mock(side_effect=kill_pid)
    process = managed_process(api, exec_run=exec_run)
    cancel_entered = threading.Event()
    cancel_returned = threading.Event()

    def cancel() -> None:
        cancel_entered.set()
        process.cancel("project stopped")
        cancel_returned.set()

    process.start()
    assert start_entered.wait(5)
    canceller = threading.Thread(target=cancel)
    canceller.start()
    try:
        assert cancel_entered.wait(5)
        assert not cancel_returned.wait(0.1)
        finish_start.set()
        assert cancel_returned.wait(5)
        exec_run.assert_called_once_with(["kill", "-KILL", "42"], stdout=False, stderr=False)
        result = process.communicate(timeout=5)
    finally:
        finish_start.set()
        killed.set()
        canceller.join(timeout=5)

    api.exec_start.assert_called_once()
    assert result.cancelled and result.cancel_reason == "project stopped"
    assert not result.timed_out and result.returncode == 137
    assert result.reaped and result.pipes_drained
    assert result.stdout == "worker ran"


def test_managed_process_stalled_exec_start_bounds_pending_stop(monkeypatch) -> None:
    monkeypatch.setattr(process_module, "EXEC_KILL_JOIN_TIMEOUT_SECONDS", 0.05)
    start_entered = threading.Event()
    finish_start = threading.Event()
    killed = threading.Event()
    api = Mock(wraps=FakeAPI([], None))

    def exec_start(*_args, **_kwargs):
        start_entered.set()
        assert finish_start.wait(5)
        return FakeStream([])

    def inspect(_exec_id):
        if killed.is_set():
            return {"Running": False, "ExitCode": 137}
        return {"Running": True, "Pid": 42, "ExitCode": None}

    def kill_pid(*_args, **_kwargs):
        killed.set()
        return SimpleNamespace(exit_code=0)

    api.exec_start.side_effect = exec_start
    api.exec_inspect.side_effect = inspect
    exec_run = Mock(side_effect=kill_pid)
    process = managed_process(api, exec_run=exec_run)
    results: list[ProcessResult] = []
    canceller = threading.Thread(target=lambda: process.cancel("project stopped"), daemon=True)
    communicator = threading.Thread(target=lambda: results.append(process.communicate(timeout=0.05)), daemon=True)
    process.start()
    try:
        assert start_entered.wait(5)
        canceller.start()
        canceller.join(timeout=1)
        assert not canceller.is_alive(), "cancel waited for the Docker start RPC"
        # The caller returned, but its Stop is still pending on start acknowledgement.
        communicator.start()
        communicator.join(timeout=1)
        assert not communicator.is_alive(), "task timeout waited for the pending Stop"
        api.exec_inspect.assert_not_called()
        exec_run.assert_not_called()
        result, = results
        assert result.timed_out and result.cancelled and result.cancel_reason == "project stopped"
        assert result.returncode == 137 and result.docker_stop_pending
        assert not result.reaped and not result.pipes_drained and result.processes_remaining is None
    finally:
        finish_start.set()
        for waiter in (canceller, communicator):
            if waiter.ident is not None:
                waiter.join(timeout=5)

    assert killed.wait(5)
    api.exec_start.assert_called_once()
    exec_run.assert_called_once_with(["kill", "-KILL", "42"], stdout=False, stderr=False)
