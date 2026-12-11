from __future__ import annotations

import json
from pathlib import Path
import re
from types import SimpleNamespace

import pytest

from cairn.dispatcher.config import DispatchConfig
from cairn.dispatcher.contracts import validate_execute_payload
from cairn.dispatcher.output_parser import extract_json_object, serialization_diagnostic
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.tasks import execute as execute_task


CAIRN_ROOT = Path(__file__).resolve().parents[1]


def test_finding_extra_key_error_names_offending_key() -> None:
    with pytest.raises(ValueError, match=r"unsupported keys: acquired"):
        validate_execute_payload(
            {
                "description": "Synthetic observation.",
                "finding": {
                    "title": "Synthetic finding",
                    "description": "Synthetic description.",
                    "acquired": {"type": "credential"},
                },
            }
        )


def test_test_identity_extra_key_error_names_offending_key() -> None:
    with pytest.raises(ValueError, match=r"test identity has unsupported keys: expected"):
        validate_execute_payload(
            {
                "description": "Synthetic check.",
                "test_result": "supported",
                "test": {
                    "key": "synthetic-check",
                    "question": "Was the synthetic behavior observed?",
                    "condition_fact_ids": [],
                    "expected": "unsupported metadata",
                },
            }
        )


def test_missing_outer_envelope_delimiter_reports_column_and_diagnostic() -> None:
    complete = json.dumps(
        {
            "accepted": True,
            "data": {
                "description": "Synthetic observation using fake credentials only.",
                "finding": {
                    "title": "Synthetic finding",
                    "description": "No target data is present.",
                    "data": {
                        "acquired": {
                            "type": "credential",
                            "scope": "example.invalid",
                            "value_ref": "fact_fake_001",
                        }
                    },
                },
            },
        }
    )
    missing_outer_delimiter = complete[:-1]

    with pytest.raises(
        ValueError,
        match=rf"invalid JSON response at line 1, column {len(missing_outer_delimiter) + 1}$",
    ):
        extract_json_object(missing_outer_delimiter)

    assert "1 object/array closing delimiters are missing" in serialization_diagnostic(
        missing_outer_delimiter
    )


def test_local_dispatch_example_loads_execute_recovery_settings() -> None:
    config = DispatchConfig.load(CAIRN_ROOT / "dispatch.local.example.yaml")

    assert config.tasks.execute.format_retries == 1
    assert config.tasks.execute.recovery_attempts == 3


@pytest.mark.parametrize("prompt_group", ["default", "v2", "elite"])
def test_execute_prompt_has_one_complete_acquired_envelope(prompt_group: str) -> None:
    prompt = (
        CAIRN_ROOT
        / "src"
        / "cairn"
        / "dispatcher"
        / "prompts"
        / prompt_group
        / "execute.md"
    ).read_text(encoding="utf-8")
    acquired_examples = [
        block
        for block in re.findall(r"```json\n(.*?)\n```", prompt, flags=re.DOTALL)
        if '"acquired"' in block
    ]

    assert len(acquired_examples) == 1
    envelope = json.loads(acquired_examples[0])
    acquired = envelope["data"]["finding"]["data"]["acquired"]
    assert acquired["type"] == "credential"
    assert "`acquired` belongs inside `finding.data`, never beside `data`" in prompt


class _OutputProcess:
    def __init__(self, output: str) -> None:
        self.output = output

    def start(self) -> None:
        pass

    def communicate(self, timeout: float | None) -> ProcessResult:
        return ProcessResult(returncode=0, stdout=self.output, stderr="")


class _OutputManager:
    def __init__(self, *outputs: str) -> None:
        self.outputs = list(outputs)
        self.timeouts: list[int | None] = []

    def ensure_running(self, project_id: str) -> str:
        return project_id

    def build_exec_process(self, *args, **kwargs):
        self.timeouts.append(kwargs["timeout_seconds"])
        return _OutputProcess(self.outputs.pop(0))


class _RepairDriver:
    def __init__(self) -> None:
        self.repair_prompt: str | None = None
        self.repair_session: str | None = None

    def prepare_session(self) -> str:
        return "same-session"

    def build_execute(self, worker, prompt, session):
        return SimpleNamespace(argv=["execute"], session=session)

    def build_format_repair(self, worker, prompt, session):
        self.repair_prompt = prompt
        self.repair_session = session
        return SimpleNamespace(argv=["repair"], session=session)

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        return stdout


class _RecoveryClient:
    def __init__(self, failure_count: int = 0) -> None:
        self.failure_count = failure_count
        self.updates: list[dict] = []
        self.releases: list[str | None] = []

    def release_step(self, *args):
        self.releases.append(args[-1])
        return SimpleNamespace(
            ok=True,
            data=SimpleNamespace(failure_count=self.failure_count),
        )

    def update_step(self, project_id: str, step_id: str, **changes):
        self.updates.append(changes)
        return SimpleNamespace(ok=True)


def _execute_config(*, format_retries: int, recovery_attempts: int):
    return SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(
            execute=SimpleNamespace(
                timeout=300,
                format_retries=format_retries,
                recovery_attempts=recovery_attempts,
            )
        ),
    )


def _execute_args():
    return (
        SimpleNamespace(project=SimpleNamespace(id="project-1")),
        "facts: []\n",
        SimpleNamespace(id="step-1", description="Synthetic step", failure_count=2),
        SimpleNamespace(type="mock", env={}, name="worker-1"),
    )


def test_execute_runs_one_bounded_format_repair(monkeypatch, caplog) -> None:
    caplog.set_level("INFO", logger="cairn.dispatcher.tasks.execute")
    invalid_answer = '{"accepted": true, "data": {"description": "synthetic"}'
    repaired_answer = '{"accepted": false, "reason": "policy_refusal"}'
    manager = _OutputManager(invalid_answer, repaired_answer)
    driver = _RepairDriver()
    client = _RecoveryClient()
    monkeypatch.setattr(execute_task, "get_driver", lambda *args: driver)
    project, graph, step, worker = _execute_args()

    outcome = execute_task.run_execute_task(
        _execute_config(format_retries=1, recovery_attempts=3),
        client,
        manager,
        project,
        graph,
        step,
        worker,
        identity=ExecuteIdentity("execution-1", 1, 1, "2099-01-01T00:00:00Z"),
    )

    assert outcome == "rejected"
    assert manager.timeouts == [300, 120]
    assert driver.repair_session == "same-session"
    assert invalid_answer in (driver.repair_prompt or "")
    assert "closing delimiters are missing" in (driver.repair_prompt or "")
    assert "cost component=format_repair" in caplog.text
    assert client.updates == []


def test_invalid_output_at_recovery_limit_abandons_step(monkeypatch) -> None:
    manager = _OutputManager('{"accepted": true')
    driver = _RepairDriver()
    client = _RecoveryClient(failure_count=3)
    monkeypatch.setattr(execute_task, "get_driver", lambda *args: driver)
    project, graph, step, worker = _execute_args()

    outcome = execute_task.run_execute_task(
        _execute_config(format_retries=0, recovery_attempts=3),
        client,
        manager,
        project,
        graph,
        step,
        worker,
        identity=ExecuteIdentity("execution-1", 1, 1, "2099-01-01T00:00:00Z"),
    )

    assert outcome == "failed"
    assert client.releases == ["invalid_output"]
    assert client.updates == [{"abandoned": True}]
