from __future__ import annotations

import os
import sys
import time
from types import SimpleNamespace

from cairn.dispatcher.runtime import local_process as local_process_module
from cairn.dispatcher.runtime import process as process_module
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.process import ManagedProcess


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


class _StreamingExecApi:
    def __init__(self, *, chunks: int, delay: float) -> None:
        self.chunks = chunks
        self.delay = delay
        self.killed = False

    def exec_create(self, *args, **kwargs):
        return {"Id": "exec-stream"}

    def exec_start(self, *args, **kwargs):
        for idx in range(self.chunks):
            if self.killed:
                return
            yield (f"event-{idx}\n".encode("utf-8"), None)
            time.sleep(self.delay)

    def exec_inspect(self, exec_id):
        if self.killed:
            return {"Running": False, "ExitCode": 137}
        return {"Running": False, "ExitCode": 0}


class _StalledExecApi:
    def __init__(self) -> None:
        self.killed = False

    def exec_create(self, *args, **kwargs):
        return {"Id": "exec-stalled"}

    def exec_start(self, *args, **kwargs):
        deadline = time.monotonic() + 2.0
        while not self.killed and time.monotonic() < deadline:
            time.sleep(0.005)
        if False:
            yield None

    def exec_inspect(self, exec_id):
        if self.killed:
            return {"Running": False, "ExitCode": 137}
        return {"Running": True, "Pid": 4242, "ExitCode": None}


def test_managed_process_watchdog_allows_stream_progress(monkeypatch) -> None:
    monkeypatch.setattr(process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    api = _StreamingExecApi(chunks=5, delay=0.02)
    container = SimpleNamespace(id="container-1", name="c1", client=SimpleNamespace(api=api))
    process = ManagedProcess(container, ["streaming-worker"], {}, no_progress_seconds=0.08)

    process.start()
    result = process.communicate(timeout=2.0)

    assert result.returncode == 0
    assert not result.timed_out
    assert not result.no_progress
    assert result.stdout.count("event-") == 5


def test_managed_process_watchdog_terminates_after_no_progress(monkeypatch) -> None:
    monkeypatch.setattr(process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    api = _StalledExecApi()

    def _exec_run(cmd, **kwargs):
        api.killed = True
        return SimpleNamespace(exit_code=0)

    container = SimpleNamespace(
        id="container-1", name="c1", exec_run=_exec_run, client=SimpleNamespace(api=api),
    )
    process = ManagedProcess(container, ["stalled-worker"], {}, no_progress_seconds=0.03)

    process.start()
    result = process.communicate(timeout=2.0)

    assert api.killed is True
    assert result.timed_out is True
    assert result.no_progress is True
    assert result.returncode != 0


def test_managed_process_cancel_kills_tagged_tree_and_wakes_immediately() -> None:
    import threading

    created_envs: list[dict] = []
    exec_commands: list[list[str]] = []
    started = threading.Event()
    killed = threading.Event()

    class _CancellableExecApi:
        def exec_create(self, container_id, cmd, **kwargs):
            created_envs.append(dict(kwargs.get("environment") or {}))
            return {"Id": "exec-cancel"}

        def exec_start(self, *args, **kwargs):
            started.set()
            killed.wait(timeout=5.0)
            if False:
                yield None

        def exec_inspect(self, exec_id):
            if killed.is_set():
                return {"Running": False, "ExitCode": 137}
            return {"Running": True, "Pid": 999999, "ExitCode": None}

    api = _CancellableExecApi()

    def _exec_run(cmd, **kwargs):
        exec_commands.append(list(cmd))
        killed.set()
        return SimpleNamespace(exit_code=0)

    container = SimpleNamespace(
        id="container-1", name="c1", exec_run=_exec_run, client=SimpleNamespace(api=api),
    )
    process = ManagedProcess(container, ["slow-worker"], {"FOO": "bar"}, no_progress_seconds=60.0)
    process.start()
    assert started.wait(timeout=1.0)

    t0 = time.monotonic()
    canceller = threading.Timer(0.02, lambda: process.cancel("project completed"))
    canceller.start()
    try:
        result = process.communicate(timeout=60.0)
    finally:
        canceller.cancel()
    elapsed = time.monotonic() - t0

    assert elapsed < 1.0
    assert result.cancelled is True
    assert result.cancel_reason == "project completed"
    assert len(created_envs) == 1
    tag = created_envs[0]["CAIRN_EXEC_TAG"]
    assert tag
    assert any(tag in cmd for cmd in exec_commands)
    assert all("999999" not in " ".join(cmd) for cmd in exec_commands)


def test_kill_tagged_tree_uses_stdout_true_skips_redundant_scan_and_omits_host_pid_kill(caplog) -> None:
    import logging

    assert not hasattr(ManagedProcess, "_kill_pid")

    calls: list[dict] = []
    inspect_states = [{"Running": True, "Pid": 55555}, {"Running": False, "ExitCode": 0}]

    class _RaceApi:
        def exec_inspect(self, exec_id):
            return inspect_states.pop(0) if inspect_states else {"Running": False, "ExitCode": 0}

    def _exec_run(cmd, **kwargs):
        calls.append(dict(kwargs))
        return SimpleNamespace(exit_code=1)

    container = SimpleNamespace(
        id="ctr-race", name="ctr-race", exec_run=_exec_run, client=SimpleNamespace(api=_RaceApi()),
    )
    proc = ManagedProcess(container, ["cmd"], {})
    proc._exec_id = "exec-race"

    with caplog.at_level(logging.WARNING, logger=process_module.__name__):
        proc.kill()

    # stdout=True so docker-py returns integer exit_code; exit_code==1 stops without redundant fallback scan.
    assert len(calls) == 1
    assert calls[0]["stdout"] is True
    assert calls[0]["stderr"] is False
    assert calls[0]["user"] == "0"
    # Post-kill exec_inspect saw Running=False -> no spurious warning.
    assert "tagged kill found no running container processes" not in caplog.text

    # When exec is genuinely still Running after exit_code==1, warning IS emitted.
    still_running_api = SimpleNamespace(exec_inspect=lambda eid: {"Running": True, "Pid": 55555})
    container2 = SimpleNamespace(
        id="ctr-stuck", name="ctr-stuck", exec_run=_exec_run, client=SimpleNamespace(api=still_running_api),
    )
    proc2 = ManagedProcess(container2, ["cmd"], {})
    proc2._exec_id = "exec-stuck"
    with caplog.at_level(logging.WARNING, logger=process_module.__name__):
        proc2.kill()
    assert "tagged kill found no running container processes" in caplog.text
