from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
import logging
from types import SimpleNamespace
import threading

from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.tasks import execute as execute_task


class BlockingProcess:
    def __init__(self) -> None:
        self.started = threading.Event()
        self.terminated = threading.Event()
        self.cancel_reason: str | None = None

    def start(self) -> None:
        self.started.set()

    def communicate(self, timeout: float | None) -> ProcessResult:
        assert self.terminated.wait(timeout=timeout)
        return ProcessResult(
            returncode=-15,
            stdout="",
            stderr="",
            cancelled=True,
            cancel_reason=self.cancel_reason,
        )

    def kill(self) -> None:
        self.terminated.set()

    def cancel(self, reason: str) -> None:
        self.cancel_reason = reason
        self.terminated.set()


class FakeManager:
    def __init__(self, process: BlockingProcess) -> None:
        self.process = process

    def ensure_running(self, project_id: str) -> str:
        return project_id

    def build_exec_process(self, *args, **kwargs) -> BlockingProcess:
        return self.process


class FakeClient:
    def __init__(self) -> None:
        self.releases: list[tuple] = []

    def release_step(self, *args) -> None:
        self.releases.append(args)


class FakeDriver:
    def prepare_session(self):
        return None

    def build_execute(self, worker, prompt, session):
        return SimpleNamespace(argv=["mock-worker"])


def test_execute_cancellation_terminates_process_and_releases_step(monkeypatch) -> None:
    process = BlockingProcess()
    manager = FakeManager(process)
    client = FakeClient()
    cancellation = TaskCancellation()
    identity = ExecuteIdentity("execution-1", 1, 1, "2099-01-01T00:00:00Z")
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1)),
    )
    project = SimpleNamespace(project=SimpleNamespace(id="project-1"))
    step = SimpleNamespace(id="step-1", description="Run a mock worker")
    worker = SimpleNamespace(type="mock", env={}, name="worker-1")
    monkeypatch.setattr(execute_task, "get_driver", lambda *args: FakeDriver())

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(
            execute_task.run_execute_task,
            config,
            client,
            manager,
            project,
            "graph",
            step,
            worker,
            cancellation,
            identity=identity,
        )
        assert process.started.wait(timeout=1)
        assert cancellation.cancel("project stopped")
        assert future.result(timeout=2) == "failed"

    assert process.terminated.is_set()
    assert process.cancel_reason == "project stopped"
    assert len(client.releases) == 1
    assert client.releases[0][:4] == ("project-1", "step-1", "worker-1", identity)


def test_reap_logs_task_failures(caplog) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    future: Future[str] = Future()
    future.set_exception(RuntimeError("worker crashed"))
    loop.futures = {
        future: RunningTask(
            "project-1", "execute", "worker-1", TaskCancellation(), step_id="step-1",
        )
    }

    with caplog.at_level(logging.WARNING):
        loop._reap()

    assert not loop.futures
    assert "task failed worker=worker-1 error=worker crashed" in caplog.text


def test_dispatch_cancels_stopped_projects_even_at_worker_capacity() -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    cancellation = TaskCancellation()
    future: Future[str] = Future()
    loop.futures = {
        future: RunningTask("project-1", "execute", "worker-1", cancellation, step_id="step-1")
    }
    loop.config = SimpleNamespace(runtime=SimpleNamespace(max_workers=1))
    loop.client = SimpleNamespace(
        list_projects=lambda: [SimpleNamespace(id="project-1", status="stopped")]
    )

    loop._dispatch()

    assert cancellation.is_cancelled
    assert cancellation.reason == "project stopped"
