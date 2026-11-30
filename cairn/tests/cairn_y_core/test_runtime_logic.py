from __future__ import annotations

from dataclasses import dataclass, field
import threading

from cairn.dispatcher.config import ContainerConfig
from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.heartbeat import HeartbeatLease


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


def test_task_cancellation_keeps_first_reason_and_cancels_late_process() -> None:
    cancellation = TaskCancellation()

    assert cancellation.cancel("project stopped")
    assert not cancellation.cancel("second reason")
    assert cancellation.reason == "project stopped"

    process = FakeProcess()
    cancellation.attach_process(process)
    assert process.cancelled == ["project stopped"]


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
