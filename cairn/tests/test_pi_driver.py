from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.workers.adapters.pi import PiDriver


def _worker(provider_api: str = "openai-completions") -> WorkerConfig:
    return WorkerConfig.model_validate(
        {
            "name": "pi-local",
            "type": "pi",
            "enabled": True,
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "PI_MODEL": "deepseekv4",
                "PI_BASE_URL": "http://model.test/v1",
                "PI_API_KEY": "secret",
                "PI_PROVIDER_API": provider_api,
            },
        }
    )


def _local_worker(**env: str) -> WorkerConfig:
    return WorkerConfig(
        name="pi-local",
        type="pi",
        task_types=["decide", "execute"],
        max_running=1,
        priority=0,
        env=env,
    )


def _sdk_worker() -> WorkerConfig:
    return WorkerConfig.model_validate(
        {
            "name": "pi-sdk",
            "type": "pi",
            "enabled": True,
            "pi_execute_backend": "sdk",
            "task_types": ["execute"],
            "max_running": 1,
            "priority": 0,
            "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret"},
        }
    )


def _jsonl(*events: dict) -> str:
    return "\n".join(json.dumps(event) for event in events)


def _agent_end(text: str = "pong.", *, stop_reason: str = "stop", error_message: str | None = None) -> dict:
    assistant = {
        "role": "assistant",
        "content": [{"type": "text", "text": text}],
        "stopReason": stop_reason,
    }
    if error_message is not None:
        assistant["errorMessage"] = error_message
    return {"type": "agent_end", "messages": [assistant]}


@pytest.mark.parametrize("alias", ["openai", "openai-chat-completions"])
def test_pi_provider_api_aliases_normalize_to_openai_completions(alias):
    worker = _worker(alias)
    assert worker.env["PI_PROVIDER_API"] == "openai-completions"


def test_pi_driver_extracts_assistant_text_from_agent_end():
    stdout = _jsonl(
        {"type": "session", "id": "session-1"},
        _agent_end('{"accepted": true, "data": {"description": "ok"}}'),
    )
    assert PiDriver().extract_response_text(stdout, "") == '{"accepted": true, "data": {"description": "ok"}}'


def test_pi_driver_accepts_compact_updates_without_truncating_final_result():
    response = json.dumps({"accepted": True, "data": {"description": "complete " * 1000}})
    stdout = _jsonl(
        {"type": "session", "id": "compact-session"},
        {
            "type": "message_update",
            "usage": {"input": 1, "output": 1},
            "assistantMessageEvent": {"type": "thinking_delta", "contentIndex": 0, "delta": "thinking"},
        },
        {
            "type": "message_update",
            "usage": {"input": 1, "output": 2},
            "assistantMessageEvent": {"type": "text_delta", "contentIndex": 1, "delta": response[:20]},
        },
        _agent_end(response),
    )
    driver = PiDriver()
    assert driver.extract_session(None, stdout, "") == "compact-session"
    assert driver.extract_response_text(stdout, "") == response


def test_pi_driver_surfaces_agent_error_instead_of_returning_jsonl():
    stdout = _jsonl(
        {"type": "session", "id": "session-1"},
        _agent_end("", stop_reason="error", error_message="No API provider registered for api: openai"),
    )
    with pytest.raises(RuntimeError, match="Pi assistant reported a provider error"):
        PiDriver().extract_response_text(stdout, "")


class _Response:
    def __init__(self, status_code: int, text: str = "") -> None:
        self.status_code = status_code
        self.text = text


def test_pi_in_process_healthcheck_reports_provider_failure(monkeypatch):
    captured = {}

    def fake_post(url, **kwargs):
        captured.update(url=url, **kwargs)
        return _Response(401, "provider unavailable")

    monkeypatch.setattr("cairn.dispatcher.workers.health.requests.post", fake_post)
    result = PiDriver().check_health(_worker(), timeout=10)

    assert result.ok is False
    assert result.status == 401
    assert result.detail == "provider unavailable"
    assert captured["url"] == "http://model.test/v1/chat/completions"
    assert captured["timeout"] == 10


def test_pi_in_process_healthcheck_accepts_success(monkeypatch):
    monkeypatch.setattr(
        "cairn.dispatcher.workers.health.requests.post",
        lambda *args, **kwargs: _Response(200),
    )
    result = PiDriver().check_health(_worker(), timeout=10)
    assert result.ok is True
    assert result.status == 200


@pytest.fixture
def local_health_driver(monkeypatch, tmp_path):
    def unexpected_io(*_args, **_kwargs):
        pytest.fail("local Pi CLI health must not launch a process or call a provider")

    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setattr("cairn.dispatcher.workers.adapters.pi.http_ping", unexpected_io)
    monkeypatch.setattr("subprocess.Popen", unexpected_io)
    return PiDriver(local=True)


def _create_local_executable(directory: Path, name: str) -> None:
    executable = directory / (f"{name}.exe" if os.name == "nt" else name)
    executable.touch(mode=0o755)


@pytest.mark.parametrize(
    ("has_interpreter", "has_entry_point", "available"),
    [
        pytest.param(False, True, False, id="missing-interpreter"),
        pytest.param(True, False, False, id="missing-entry-point"),
        pytest.param(True, True, True, id="both-present"),
    ],
)
def test_pi_check_health_resolves_interpreter_and_entry_point(
    local_health_driver, tmp_path, has_interpreter, has_entry_point, available,
):
    entry_point = tmp_path / "pi entry.js"
    if has_interpreter:
        _create_local_executable(tmp_path, "pi-interpreter")
    if has_entry_point:
        entry_point.touch()
    worker = _local_worker(
        PI_CLI_COMMAND_JSON=json.dumps(["pi-interpreter", str(entry_point)]),
    )

    result = local_health_driver.check_health(worker, timeout=1)

    assert result.ok is available
    assert result.status is None


def test_pi_check_health_searches_worker_path(local_health_driver, tmp_path):
    worker_path = tmp_path / "worker bin"
    worker_path.mkdir()
    _create_local_executable(worker_path, "pi-worker-path")
    worker = _local_worker(
        PI_CLI_COMMAND_JSON='["pi-worker-path"]', PATH=str(worker_path),
    )

    result = local_health_driver.check_health(worker, timeout=1)

    assert result.ok is True
    assert result.status is None


def test_pi_health_uses_cli_for_blank_base_url(local_health_driver, tmp_path):
    _create_local_executable(tmp_path, "pi-blank-url")
    worker = _local_worker(
        PI_BASE_URL=" \t ", PI_MODEL="", PI_API_KEY="", PI_PROVIDER_API="",
        PI_CLI_COMMAND_JSON='["pi-blank-url"]',
    )

    result = local_health_driver.check_health(worker, timeout=1)

    assert result.ok is True
    assert result.status is None
    assert local_health_driver.describe_health(worker).endswith('["pi-blank-url"]')


def test_pi_health_uses_pi_cli_override(local_health_driver, tmp_path):
    _create_local_executable(tmp_path, "pi-override")
    worker = _local_worker(PI_CLI=" pi-override ")

    result = local_health_driver.check_health(worker, timeout=1)

    assert result.ok is True
    assert result.status is None
    assert local_health_driver.describe_health(worker).endswith('["pi-override"]')


def test_pi_health_uses_default_pi_command(local_health_driver, tmp_path):
    _create_local_executable(tmp_path, "pi")
    worker = _local_worker()

    result = local_health_driver.check_health(worker, timeout=1)

    assert result.ok is True
    assert result.status is None
    assert local_health_driver.describe_health(worker).endswith('["pi"]')


def test_pi_describe_health_preserves_cli_argv_boundaries(local_health_driver, tmp_path):
    command = [str(tmp_path / "Node tools" / "node"), str(tmp_path / "Pi tools" / "cli entry.js")]
    worker = _local_worker(PI_CLI_COMMAND_JSON=json.dumps(command))

    description = local_health_driver.describe_health(worker)

    label, _, argv = description.partition(": ")
    assert label == "local Pi CLI availability check (no provider request)"
    assert json.loads(argv) == command


@pytest.mark.parametrize("configured", ['{"program": "pi"}', '["pi", 1]'])
def test_pi_health_rejects_invalid_cli_argv_if_config_validation_is_bypassed(
    local_health_driver, configured,
):
    worker = _local_worker().model_copy(update={"env": {"PI_CLI_COMMAND_JSON": configured}})

    result = local_health_driver.check_health(worker, timeout=1)

    assert result.ok is False
    assert result.status is None
    assert "PI_CLI_COMMAND_JSON" in result.detail
    assert "PI_CLI_COMMAND_JSON" in local_health_driver.describe_health(worker)


def test_pi_sdk_direct_health_refuses_network_without_key_error(monkeypatch):
    monkeypatch.setattr(
        "cairn.dispatcher.workers.health.requests.post",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("no provider request")),
    )
    driver = PiDriver()

    result = driver.check_health(_sdk_worker(), timeout=10)

    assert result.ok is False
    assert result.status is None
    assert "local startup preflight" in result.detail
    assert driver.describe_health(_sdk_worker()) == "local Pi SDK preflight (no provider request)"
