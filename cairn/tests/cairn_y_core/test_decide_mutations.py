from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.tasks import decide as decide_task
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta, Step


SENTINEL_STDERR_SECRET = "https://admin:hunter2@example.invalid/?token=sentinel-secret"


class _DecideProcess:
    def start(self) -> None:
        pass

    def communicate(self, timeout: float | None) -> ProcessResult:
        return ProcessResult(
            returncode=0,
            stdout=(
                '{"accepted":true,"data":{"sub_goals":['
                '{"action":"create","description":"Verify prerequisite",'
                '"parent_goal_id":"g001","priority":2},'
                '{"action":"delete","id":"g002"}]}}'
            ),
            stderr="",
        )


class _DecideManager:
    def ensure_running(self, project_id: str) -> str:
        return project_id

    def build_exec_process(self, *args, **kwargs) -> _DecideProcess:
        return _DecideProcess()


class _FailedDecideProcess:
    def start(self) -> None:
        pass

    def communicate(self, timeout: float | None) -> ProcessResult:
        return ProcessResult(
            returncode=129,
            stdout="",
            stderr="subprocess failed: " + SENTINEL_STDERR_SECRET,
        )


class _FailedDecideManager(_DecideManager):
    def build_exec_process(self, *args, **kwargs) -> _FailedDecideProcess:
        return _FailedDecideProcess()


class _DecideDriver:
    def prepare_session(self):
        return None

    def build_decide(self, worker, prompt: str, session):
        return SimpleNamespace(argv=["mock-worker"])

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        return stdout


class _DecideMutationClient:
    def __init__(self) -> None:
        self.created: list[tuple] = []
        self.deleted: list[tuple] = []
        self.released: list[tuple] = []

    def create_goal(self, *args, **kwargs):
        self.created.append((args, kwargs))
        return SimpleNamespace(ok=True)

    def delete_goal(self, *args):
        self.deleted.append(args)
        return SimpleNamespace(ok=True)

    def release_decide(self, *args):
        self.released.append(args)
        return SimpleNamespace(ok=True)


def test_decide_applies_create_and_delete_sub_goal_mutations(monkeypatch):
    project = ProjectDetail(
        project=ProjectMeta(
            id="project-1",
            title="Synthetic",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=[Fact(id="origin", description="https://synthetic.invalid")],
        goals=[
            Goal(id="g001", description="Root", created_at="2026-01-01T00:00:00Z"),
            Goal(
                id="g002",
                description="Old sub-goal",
                parent_goal_id="g001",
                created_at="2026-01-01T00:00:00Z",
            ),
        ],
        steps=[
            Step(
                id="s001",
                from_=[],
                description="Existing work",
                creator="planner",
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )
    client = _DecideMutationClient()
    worker = SimpleNamespace(type="mock", env={}, name="planner-1")
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(decide=SimpleNamespace(timeout=1, max_steps=3)),
    )
    identity = DecisionIdentity(
        "decision-1", 1, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "snapshot"
    )
    monkeypatch.setattr(decide_task, "get_driver", lambda *args: _DecideDriver())

    outcome = decide_task.run_decide_task(
        config,
        client,
        _DecideManager(),
        project,
        "graph",
        worker,
        identity=identity,
    )

    assert outcome == "success"
    assert client.created == [
        (
            ("project-1", "Verify prerequisite", "planner-1"),
            {"parent_goal_id": "g001", "priority": 2},
        )
    ]
    assert client.deleted == [("project-1", "g002")]
    assert client.released == [("project-1", "planner-1")]


def test_nonzero_decide_process_logs_bounded_diagnostics(
    monkeypatch, caplog: pytest.LogCaptureFixture,
) -> None:
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[],
        goals=[],
        steps=[],
    )
    client = _DecideMutationClient()
    worker = SimpleNamespace(type="mock", env={}, name="planner-1")
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(decide=SimpleNamespace(timeout=1, max_steps=3)),
    )
    identity = DecisionIdentity(
        "decision-1", 1, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "snapshot"
    )
    monkeypatch.setattr(decide_task, "get_driver", lambda *args: _DecideDriver())

    with caplog.at_level(logging.WARNING, logger=decide_task.__name__):
        outcome = decide_task.run_decide_task(
            config,
            client,
            _FailedDecideManager(),
            project,
            "graph",
            worker,
            identity=identity,
        )

    diagnostics = [
        record for record in caplog.records
        if record.message.startswith("worker subprocess failed")
    ]
    assert outcome == "failed"
    assert len(diagnostics) == 1
    message = diagnostics[0].getMessage()
    assert "task=decide project=project-1 step=- returncode=129" in message
    assert "timed_out=False cancelled=False" in message
    assert f"stderr_len={len('subprocess failed: ' + SENTINEL_STDERR_SECRET)}" in message
    assert SENTINEL_STDERR_SECRET not in message
    assert client.released == [("project-1", "planner-1")]
