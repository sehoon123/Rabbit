from __future__ import annotations

import os
import sys
import time
from types import SimpleNamespace

from cairn.dispatcher.runtime import local_process as local_process_module
from cairn.dispatcher.runtime import process as process_module
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.process import ManagedProcess


def test_local_process_writes_optional_stdin_and_closes_pipe(tmp_path) -> None:
    process = LocalProcess(
        [sys.executable, "-c", "import sys; print(sys.stdin.read())"],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        stdin_data="repair prompt from stdin",
    )

    process.start()
    result = process.communicate(timeout=1)

    assert result.returncode == 0
    assert result.stdout.strip() == "repair prompt from stdin"


def test_local_process_large_stdin_does_not_block_start(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(local_process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.01)
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        stdin_data="x" * (8 * 1024 * 1024),
    )

    started_at = time.monotonic()
    process.start()
    start_duration = time.monotonic() - started_at
    result = process.communicate(timeout=0.05)

    assert start_duration < 0.5
    assert result.timed_out
    assert result.returncode != 0


def test_local_process_heartbeats_during_silent_output_and_stops_after_communicate(
    monkeypatch, tmp_path,
) -> None:
    monkeypatch.setattr(local_process_module, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    heartbeats: list[float] = []
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(0.08)"],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        heartbeat_callback=lambda: heartbeats.append(time.monotonic()),
    )

    process.start()
    result = process.communicate(timeout=1)

    assert result.returncode == 0
    assert len(heartbeats) >= 2
    heartbeat_count = len(heartbeats)
    time.sleep(0.03)
    assert len(heartbeats) == heartbeat_count


class _SilentExecApi:
    def exec_create(self, *args, **kwargs):
        return {"Id": "exec-1"}

    def exec_start(self, *args, **kwargs):
        time.sleep(0.08)
        if False:
            yield None

    def exec_inspect(self, exec_id):
        return {"Running": False, "ExitCode": 0}


def test_local_process_watchdog_allows_jsonl_progress(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(local_process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    watch_dir = tmp_path / "sessions"
    watch_dir.mkdir()
    script = (
        "import pathlib,time\n"
        f"p=pathlib.Path({str(watch_dir / 'session.jsonl')!r})\n"
        "for _ in range(6):\n"
        "    with p.open('a') as stream:\n"
        "        stream.write('event\\n')\n"
        "    time.sleep(0.03)\n"
    )
    process = LocalProcess(
        [sys.executable, "-c", script],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        no_progress_seconds=0.1,
        watch_dir=str(watch_dir),
    )

    process.start()
    result = process.communicate(timeout=None)

    assert result.returncode == 0
    assert not result.timed_out


def test_local_process_watchdog_allows_stream_progress(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(local_process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    script = (
        "import time\n"
        "for _ in range(6):\n"
        "    print('event', flush=True)\n"
        "    time.sleep(0.03)\n"
    )
    process = LocalProcess(
        [sys.executable, "-c", script],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        no_progress_seconds=0.1,
    )

    process.start()
    result = process.communicate(timeout=None)

    assert result.returncode == 0
    assert not result.timed_out
    assert result.stdout.count("event") == 6


def test_local_process_watchdog_terminates_after_no_progress(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(local_process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    watch_dir = tmp_path / "sessions"
    watch_dir.mkdir()
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        no_progress_seconds=0.03,
        watch_dir=str(watch_dir),
    )

    process.start()
    result = process.communicate(timeout=None)

    assert result.timed_out
    assert result.returncode != 0


def test_managed_process_heartbeats_during_silent_output_and_stops_after_communicate(
    monkeypatch,
) -> None:
    monkeypatch.setattr(process_module, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    api = _SilentExecApi()
    container = SimpleNamespace(id="container-1", client=SimpleNamespace(api=api))
    heartbeats: list[float] = []
    process = ManagedProcess(
        container,
        ["silent-worker"],
        {},
        heartbeat_callback=lambda: heartbeats.append(time.monotonic()),
    )

    process.start()
    result = process.communicate(timeout=1)

    assert result.returncode == 0
    assert len(heartbeats) >= 2
    heartbeat_count = len(heartbeats)
    time.sleep(0.03)
    assert len(heartbeats) == heartbeat_count
