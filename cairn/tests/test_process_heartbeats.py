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
