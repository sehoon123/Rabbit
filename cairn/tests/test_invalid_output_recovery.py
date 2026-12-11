from __future__ import annotations

import json
from pathlib import Path
import re
from types import SimpleNamespace

import pytest

from cairn.dispatcher.config import DispatchConfig, ExecuteTaskConfig
from cairn.dispatcher.contracts import validate_execute_payload
from cairn.dispatcher.output_parser import extract_json_object, serialization_diagnostic
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.workers.adapters.pi import PiDriver
from cairn.dispatcher.workers.base import DriverResult, WorkerDriver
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
    def __init__(self, output: str | ProcessResult) -> None:
        self.output = output

    def start(self) -> None:
        pass

    def communicate(self, timeout: float | None) -> ProcessResult:
        if isinstance(self.output, ProcessResult):
            return self.output
        return ProcessResult(returncode=0, stdout=self.output, stderr="")


class _OutputManager:
    def __init__(self, *outputs: str | ProcessResult) -> None:
        self.outputs = list(outputs)
        self.timeouts: list[int | None] = []
        self.stdin_data: list[str | None] = []

    def ensure_running(self, project_id: str) -> str:
        return project_id

    def build_exec_process(self, *args, **kwargs):
        self.timeouts.append(kwargs["timeout_seconds"])
        self.stdin_data.append(kwargs.get("stdin_data"))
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
        return SimpleNamespace(argv=["repair", "-p"], session=session, stdin=prompt)

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        return stdout


class _RecoveryClient:
    def __init__(self, failure_count: int = 0) -> None:
        self.failure_count = failure_count
        self.releases: list[tuple[str | None, int | None]] = []

    def release_step(self, *args):
        failure_reason, abandon_at_failure_count = args[-2:]
        self.releases.append((failure_reason, abandon_at_failure_count))
        return SimpleNamespace(
            ok=True,
            data=SimpleNamespace(
                failure_count=self.failure_count,
                abandoned=(
                    abandon_at_failure_count is not None
                    and self.failure_count >= abandon_at_failure_count
                ),
            ),
        )

    def publish_fact(self, *args, **kwargs):
        return SimpleNamespace(ok=True, data=SimpleNamespace(id="fact-1"))

    def finish_step(self, *args, **kwargs):
        return SimpleNamespace(ok=True)

    def create_finding(self, *args, **kwargs):
        return SimpleNamespace(ok=True)

    def create_capability(self, *args, **kwargs):
        return SimpleNamespace(ok=True, status_code=201)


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
    repaired_answer = '{"accepted": true, "data": {"description": "synthetic"}}'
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

    assert outcome == "success"
    assert manager.timeouts == [300, 120]
    assert driver.repair_session == "same-session"
    assert invalid_answer in (driver.repair_prompt or "")
    assert "closing delimiters are missing" in (driver.repair_prompt or "")
    assert "invalid JSON response" in (driver.repair_prompt or "")
    assert 'Required envelope: {"accepted":true,"data":' in (driver.repair_prompt or "")
    assert "preserve the original accepted decision" in (driver.repair_prompt or "")
    assert manager.stdin_data == [None, driver.repair_prompt]
    assert driver.repair_prompt not in ["execute", "repair", "-p"]
    assert "cost component=format_repair" in caplog.text
    assert client.releases == []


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
    assert client.releases == [("invalid_output", 3)]


def test_repaired_rejection_falls_through_to_invalid_output(monkeypatch) -> None:
    invalid_answer = '{"accepted": true, "data": {"description": "synthetic"}'
    repaired_answer = '{"accepted": false, "reason": "policy_refusal"}'
    manager = _OutputManager(invalid_answer, repaired_answer)
    driver = _RepairDriver()
    client = _RecoveryClient(failure_count=1)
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

    assert outcome == "failed"
    assert client.releases == [("invalid_output", 3)]


def test_repair_prompt_includes_validator_error_for_extra_key(monkeypatch) -> None:
    invalid_answer = json.dumps(
        {
            "accepted": True,
            "data": {
                "description": "synthetic",
                "finding": {
                    "title": "finding",
                    "description": "detail",
                    "acquired": {"type": "credential"},
                },
            },
        }
    )
    repaired_answer = json.dumps(
        {
            "accepted": True,
            "data": {
                "description": "synthetic",
                "finding": {
                    "title": "finding",
                    "description": "detail",
                    "data": {"acquired": {"type": "credential"}},
                },
            },
        }
    )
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

    assert outcome == "success"
    assert "finding has unsupported keys: acquired" in (driver.repair_prompt or "")


@pytest.mark.parametrize(
    ("repaired_data", "dropped_key"),
    [
        ({"description": "synthetic"}, "finding"),
        ({
            "description": "synthetic",
            "finding": {"title": "finding", "description": "detail", "data": {}},
        }, "acquired"),
    ],
)
def test_repair_rejects_dropped_finding_evidence(
    monkeypatch, caplog, repaired_data, dropped_key,
) -> None:
    invalid_answer = json.dumps(
        {
            "accepted": True,
            "data": {
                "description": "synthetic",
                "finding": {
                    "title": "finding",
                    "description": "detail",
                    "acquired": {"type": "credential"},
                },
            },
        }
    )
    repaired_answer = json.dumps({"accepted": True, "data": repaired_data})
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

    assert outcome == "failed"
    assert client.releases == [("invalid_output", 3)]
    assert f"format repair dropped {dropped_key}" in caplog.text


class _LengthRepairDriver(_RepairDriver):
    def extract_response_text(self, stdout: str, stderr: str) -> str:
        raise ValueError("Pi response is not a completed answer (stopReason=length)")


def test_pi_rejects_length_stop() -> None:
    stdout = json.dumps(
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "length",
                "content": [{"type": "text", "text": '{"accepted":true'}],
            },
        }
    )
    driver = PiDriver(local=True)

    with pytest.raises(ValueError, match="stopReason=length"):
        driver.extract_response_text(stdout, "")


def test_length_truncation_fails_without_format_repair(monkeypatch) -> None:
    partial_answer = '{"accepted": true, "data": {"description": "partial"}'
    manager = _OutputManager(partial_answer)
    driver = _LengthRepairDriver()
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

    assert outcome == "failed"
    assert manager.timeouts == [300]
    assert driver.repair_prompt is None
    assert client.releases == [("invalid_output", 3)]


def test_cancelled_format_repair_does_not_count_as_invalid_output(monkeypatch) -> None:
    invalid_answer = '{"accepted": true'
    cancelled_repair = ProcessResult(
        returncode=-15,
        stdout="",
        stderr="",
        cancelled=True,
        cancel_reason="project stopped",
    )
    manager = _OutputManager(invalid_answer, cancelled_repair)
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

    assert outcome == "failed"
    assert client.releases == [(None, None)]


class _UnsupportedRepairDriver(WorkerDriver):
    type_name = "unsupported-repair"

    def build_execute(self, worker, prompt, session) -> DriverResult:
        return DriverResult(argv=["execute"])


def test_driver_without_explicit_repair_capability_skips_repair(monkeypatch, caplog) -> None:
    manager = _OutputManager('{"accepted": true')
    client = _RecoveryClient()
    monkeypatch.setattr(
        execute_task, "get_driver", lambda *args: _UnsupportedRepairDriver(),
    )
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

    assert outcome == "failed"
    assert manager.timeouts == [300]
    assert client.releases == [("invalid_output", 3)]
    assert "format repair is unavailable for this execution mode" in caplog.text


def test_format_retries_rejects_more_than_one_attempt() -> None:
    with pytest.raises(ValueError, match="less than or equal to 1"):
        ExecuteTaskConfig.model_validate(
            {"timeout": 300, "format_retries": 2, "recovery_attempts": 3}
        )


def test_unknown_execute_config_key_logs_error_with_effective_default(caplog) -> None:
    with caplog.at_level("ERROR", logger="cairn.dispatcher.config"):
        config = ExecuteTaskConfig.model_validate(
            {"timeout": 300, "recovery_attemps": 7}
        )

    assert config.recovery_attempts == 3
    assert "recovery_attemps" in caplog.text
    assert "recovery_attempts=3" in caplog.text
