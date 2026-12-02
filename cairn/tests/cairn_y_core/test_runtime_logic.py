from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
import json
import subprocess
import sys
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cairn.dispatcher.config import ContainerConfig, DispatchConfig, LocalConfig
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.fs import local_dispatcher_lock
from cairn.dispatcher.runtime.heartbeat import HeartbeatLease
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from conftest import make_config


@dataclass
class FakeProcess:
    cancelled: list[str] = field(default_factory=list)
    kill_count: int = 0

    def cancel(self, reason: str) -> None:
        self.cancelled.append(reason)

    def kill(self) -> None:
        self.kill_count += 1


class FakeContainer:
    def __init__(self) -> None:
        self.client = type("Client", (), {"api": object()})()
        self.stop_count = 0
        self.archives: list[tuple[str, bytes]] = []
        self.archive_result = True

    def stop(self, timeout: int) -> None:
        assert timeout == 1
        self.stop_count += 1

    def put_archive(self, path: str, archive: bytes) -> bool:
        self.archives.append((path, archive))
        return self.archive_result


def _manager(*, completed_action: str = "stop") -> ContainerManager:
    manager = ContainerManager.__new__(ContainerManager)
    manager._config = ContainerConfig(
        image="image",
        network_mode="host",
        completed_action=completed_action,
    )
    return manager


def test_local_dispatcher_lock_rejects_a_second_process_until_release(tmp_path) -> None:
    command = [sys.executable, "-c", (
        "import sys\nfrom pathlib import Path\n"
        "from cairn.dispatcher.runtime.fs import local_dispatcher_lock\n"
        "with local_dispatcher_lock(Path(sys.argv[1])): pass\n"
    ), str(tmp_path)]
    with local_dispatcher_lock(tmp_path):
        contender = subprocess.run(command, capture_output=True, text=True, timeout=5)
        assert contender.returncode != 0
        assert "already owns runtime root" in contender.stderr
    assert subprocess.run(command, timeout=5).returncode == 0


def test_shutdown_interrupts_long_poll_delay(monkeypatch) -> None:
    from cairn.dispatcher.scheduler import loop as scheduler

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = Mock(runtime=Mock(interval=60))
    delays = []

    def request_shutdown_while_waiting(delay):
        delays.append(delay)
        loop.request_shutdown()

    monkeypatch.setattr(scheduler.time, "sleep", request_shutdown_while_waiting)
    loop._wait_for_next_tick()
    assert len(delays) == 1
    assert 0 < delays[0] <= 0.25


@pytest.mark.parametrize("execution", ["container", "local"])
@pytest.mark.parametrize("already_stopping", [True, False], ids=["before-probes", "between-probes"])
def test_startup_healthchecks_stop_admitting_probes_on_shutdown(
    monkeypatch, execution, already_stopping,
) -> None:
    from cairn.dispatcher.runtime import startup_healthcheck

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.config.runtime.execution = execution
    loop.config.runtime.max_workers = 1
    worker = loop.config.workers[0]
    loop.config.workers = [worker.model_copy(update={"name": f"worker-{n}"}) for n in range(3)]
    loop._startup_healthchecks_checked = False
    loop.worker_unhealthy_until = {}
    probes = []
    queued = threading.Event()

    class StartupExecutor(ThreadPoolExecutor):
        submissions = 0

        def submit(self, *args, **kwargs):
            future = super().submit(*args, **kwargs)
            self.submissions += 1
            if self.submissions == len(loop.config.workers):
                queued.set()
            return future

    def check_worker(_config, worker):
        if not probes and not already_stopping:
            assert queued.wait(2), "the remaining probes must be queued before shutdown"
        probes.append(worker.name)
        loop.request_shutdown()
        return startup_healthcheck.StartupHealthcheckResult(worker.name, True, None, 0, "", "-")

    def check_local(binary, **_kwargs):
        probes.append(binary)
        loop.request_shutdown()
        return (binary,), True, True

    monkeypatch.setattr(startup_healthcheck, "ThreadPoolExecutor", StartupExecutor)
    monkeypatch.setattr(startup_healthcheck, "_check_worker", check_worker)
    monkeypatch.setattr(loop, "_probe_local_cli", check_local)
    if already_stopping:
        loop.request_shutdown()

    loop.run_startup_healthchecks(force=True)

    assert len(probes) == (0 if already_stopping else 1)


@pytest.mark.parametrize("force_needed", [False, True])
def test_dispatcher_close_cancels_before_waiting_for_worker(force_needed) -> None:
    cancellation = TaskCancellation()
    signalled = threading.Event()

    class WaitingProcess(FakeProcess):
        def cancel(self, reason: str) -> None:
            super().cancel(reason)
            if not force_needed:
                signalled.set()

        def kill(self) -> None:
            super().kill()
            signalled.set()

    process = WaitingProcess()
    cancellation.attach_process(process)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.executor = ThreadPoolExecutor(max_workers=1)
    loop.cleanup_executor = ThreadPoolExecutor(max_workers=1)
    loop.container_manager = Mock()
    loop.client = Mock()
    loop.config = Mock(runtime=Mock(shutdown_grace_seconds=0 if force_needed else 1))
    future = loop.executor.submit(signalled.wait, 0.5)
    loop.futures = {future: RunningTask("project", "test", "worker", cancellation)}

    loop.close()

    assert future.result(), "worker waited through shutdown without receiving cancellation"
    assert process.cancelled == ["dispatcher_shutdown"]
    assert process.kill_count == int(force_needed)
    loop.client.close.assert_called_once()


@pytest.mark.parametrize("reason,expected_grace", [("dispatcher_shutdown", 30), ("stopped", 5)])
@pytest.mark.parametrize("supervised", [False, True], ids=["local-process", "subreaper"])
def test_local_worker_term_deadline_uses_shutdown_grace_only_on_close(
    tmp_path, monkeypatch, reason, expected_grace, supervised,
):
    from cairn.dispatcher.runtime import linux_subreaper_helper, local_process
    from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorHandle
    from cairn.dispatcher.scheduler import loop as scheduler

    config = make_config()
    config.runtime.execution = "local"
    config.runtime.shutdown_grace_seconds = 30
    config.local = LocalConfig(workspace_root=str(tmp_path / "work"))
    monkeypatch.setattr(DispatchConfig, "load", lambda _path: config)
    monkeypatch.setenv("CAIRN_RUNTIME_ROOT", str(tmp_path / "runtime"))
    loop = DispatcherLoop(tmp_path / "config.yaml")
    process = loop.container_manager.build_exec_process(str(tmp_path), {}, ["unused"])
    clock = [0.0]
    signals = []
    child = process._process = Mock(returncode=None)
    process._platform_name = "posix"
    process._uses_linux_supervisor = supervised
    monkeypatch.setattr(local_process, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    def signal_child(force):
        signals.append(("KILL" if force else "TERM", clock[0]))
        if force:
            child.returncode = 1
        return True

    def tick(_timeout):
        clock[0] += 1
        return child.returncode is not None

    if supervised:
        def receive_control_frame(encoded):
            command = linux_subreaper_helper._termination_command(json.loads(encoded), default_grace=5)
            assert command is not None
            _reason, helper_grace, force = command
            if not force:
                assert helper_grace == expected_grace
            signal_child(force)

        control = Mock()
        control.sendall.side_effect = receive_control_frame
        handle = process._linux_handle = LinuxSupervisorHandle(Mock(), child, control)
        monkeypatch.setattr(handle, "wait_record", lambda _timeout: None)
        child.poll.side_effect = lambda: child.returncode
        monkeypatch.setattr(process._request_event, "wait", tick)
    else:
        monkeypatch.setattr(process, "_signal_owned_process", signal_child)
        monkeypatch.setattr(process, "_wait_root_slice", tick)
    cancellation = TaskCancellation()
    cancellation.attach_process(process)
    task = RunningTask("project", "test", "worker", cancellation)
    if reason == "dispatcher_shutdown":
        future = Future()
        loop.futures[future] = task

        def finish_while_waiting(pending, timeout):
            assert timeout == expected_grace
            future.set_result(process.communicate(None))
            return pending, set()

        monkeypatch.setattr(scheduler, "wait", finish_while_waiting)
        loop.close()
    else:
        loop._cancel_task(task, reason)
        process.communicate(None)
        loop.close()
    assert signals == [("TERM", 0.0), ("KILL", expected_grace)]


def test_heartbeat_callback_exception_kills_attached_process() -> None:
    def failing_callback() -> ApiResult:
        raise RuntimeError("heartbeat callback failed")

    process = FakeProcess()
    lease = HeartbeatLease(failing_callback, "intent", "worker", interval=0)
    lease.attach_process(process)
    lease._run()

    assert lease.failure is not None
    assert process.kill_count == 1


def test_task_cancellation_keeps_first_reason_and_cancels_late_process() -> None:
    cancellation = TaskCancellation()

    assert cancellation.cancel("project stopped")
    assert not cancellation.cancel("second reason")
    assert cancellation.reason == "project stopped"

    process = FakeProcess()
    cancellation.attach_process(process)
    assert process.cancelled == ["project stopped"]


def test_task_cancellation_records_reason_if_process_kill_raises(caplog) -> None:
    process = Mock()
    process.kill.side_effect = OSError("process transport unavailable")
    process.cancel.side_effect = lambda _reason: process.kill()
    cancellation = TaskCancellation()
    cancellation.attach_process(process)

    assert cancellation.cancel("dispatcher_shutdown")

    process.cancel.assert_called_once_with("dispatcher_shutdown")
    process.kill.assert_called_once_with()
    assert cancellation.reason == "dispatcher_shutdown"
    assert "Failed to forward task cancellation" in caplog.text


def test_cancellation_publication_waits_for_process_launch_veto() -> None:
    cancellation = TaskCancellation()
    veto_entered = threading.Event()
    allow_veto = threading.Event()
    read_done = threading.Event()
    observed = []

    class BlockingProcess(FakeProcess):
        def cancel(self, reason: str) -> None:
            veto_entered.set()
            assert allow_veto.wait(1)
            super().cancel(reason)

    process = BlockingProcess()
    cancellation.attach_process(process)
    cancel_thread = threading.Thread(target=lambda: cancellation.cancel("stopped"))
    cancel_thread.start()
    assert veto_entered.wait(1)

    def read_reason() -> None:
        observed.append(cancellation.reason)
        read_done.set()

    reader = threading.Thread(target=read_reason)
    reader.start()
    assert not read_done.wait(0.05)
    allow_veto.set()
    cancel_thread.join(1)
    reader.join(1)

    assert process.cancelled == ["stopped"]
    assert observed == ["stopped"]


def test_heartbeat_failure_publication_waits_for_process_launch_veto() -> None:
    lease = HeartbeatLease(lambda: ApiResult(409, text="lost"), "intent", "worker", interval=60)
    veto_entered = threading.Event()
    allow_veto = threading.Event()
    read_done = threading.Event()
    observed = []

    class BlockingProcess(FakeProcess):
        def kill(self) -> None:
            veto_entered.set()
            assert allow_veto.wait(1)
            super().kill()

    process = BlockingProcess()
    lease.attach_process(process)
    failure_thread = threading.Thread(target=lambda: lease._fail(409, "lost"))
    failure_thread.start()
    assert veto_entered.wait(1)

    def read_failure() -> None:
        observed.append(lease.failure)
        read_done.set()

    reader = threading.Thread(target=read_failure)
    reader.start()
    assert not read_done.wait(0.05)
    allow_veto.set()
    failure_thread.join(1)
    reader.join(1)

    assert process.kill_count == 1
    assert observed[0] is not None
    assert observed[0].status_code == 409


def test_heartbeat_records_lease_failure_if_process_kill_raises(caplog) -> None:
    process = Mock()
    process.kill.side_effect = OSError("process transport unavailable")
    lease = HeartbeatLease(lambda: ApiResult(409, text="lost"), "intent", "worker", interval=60)
    lease.attach_process(process)

    lease._fail(409, "lost")

    process.kill.assert_called_once_with()
    assert lease.failure is not None
    assert (lease.failure.status_code, lease.failure.text) == (409, "lost")
    assert "Failed to forward heartbeat lease failure" in caplog.text


def test_heartbeat_failure_is_replayed_to_process_attached_later() -> None:
    lease = HeartbeatLease(lambda: ApiResult(409, text="lost"), "intent", "worker", interval=60)
    lease._fail(409, "lost")
    process = FakeProcess()

    lease.attach_process(process)

    assert process.kill_count == 1


def test_heartbeat_conflict_failure_kills_attached_process() -> None:
    process = FakeProcess()
    lease = HeartbeatLease(lambda: ApiResult(409, text="lost"), "intent", "worker", interval=60)
    lease.attach_process(process)

    lease._fail(409, "lost")

    assert lease.failure is not None
    assert lease.failure.status_code == 409
    assert process.kill_count == 1


def test_container_manager_build_exec_process_wraps_command_with_timeout() -> None:
    manager = _manager()
    container = FakeContainer()
    manager._require_container = lambda _name: container

    process = manager.build_exec_process("container", {"A": "B"}, ["agent", "-p", "prompt"], timeout_seconds=300)

    assert process.command == ["timeout", "-k", "5s", "300s", "agent", "-p", "prompt"]
    assert process.env == {"A": "B"}


def test_completed_container_stop_action_only_stops_running_container() -> None:
    manager = _manager()
    container = FakeContainer()
    states = iter(["running", "exited"])
    manager.inspect_state = lambda _name: next(states)
    manager._require_container = lambda _name: container

    assert manager.cleanup_completed("proj/001")
    assert manager.container_name("proj/001") == "cairn-dispatch-proj-001"
    assert container.stop_count == 1


def test_stopped_container_cleanup_is_noop_after_container_has_already_stopped() -> None:
    manager = _manager()
    manager.inspect_state = lambda _name: "exited"

    assert manager.cleanup_stopped("proj_001")


def test_write_text_file_uses_archive_api_and_rejects_false_result() -> None:
    manager = _manager()
    container = FakeContainer()
    manager._require_container = lambda _name: container

    manager.write_text_file("container", "/tmp/graph.yaml", "facts: []\n")
    assert container.archives[0][0] == "/tmp"

    container.archive_result = False
    try:
        manager.write_text_file("container", "/tmp/graph.yaml", "facts: []\n")
    except RuntimeError as exc:
        assert "failed to write container file" in str(exc)
    else:
        raise AssertionError("expected failed put_archive result to raise")
