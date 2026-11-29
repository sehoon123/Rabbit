from __future__ import annotations

import hashlib
import json
import time

import pytest
from click.testing import CliRunner
from pydantic import ValidationError

import cairn.cli as cli_module
from cairn.dispatcher.config import (
    DEFAULT_PROMPT_REQUIRED_TOKENS,
    PROMPT_REQUIRED_TOKENS_BY_GROUP,
    DispatchConfig,
    WorkerConfig,
    validate_prompt_resources,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.workers.adapters.codex import CodexDriver
from cairn.dispatcher.workers.adapters.pi import PiDriver

from conftest import make_config, make_execute_identity, make_project, make_step


def test_dispatch_config_merges_common_env_with_worker_override() -> None:
    payload = make_config().model_dump()
    payload["common_env"] = {"SHARED": "common", "OVERRIDE": "common"}
    payload["workers"][0]["env"] = {"OVERRIDE": "worker"}

    config = DispatchConfig.model_validate(payload)

    assert config.workers[0].env["SHARED"] == "common"
    assert config.workers[0].env["OVERRIDE"] == "worker"


def test_dispatch_config_defaults_worker_healthcheck_and_rejects_unknown_mode() -> None:
    payload = make_config().model_dump()
    payload["runtime"].pop("worker_healthcheck")

    assert DispatchConfig.model_validate(payload).runtime.worker_healthcheck == "startup_only"

    payload["runtime"]["worker_healthcheck"] = "sometimes"
    with pytest.raises(ValidationError):
        DispatchConfig.model_validate(payload)


def test_dispatch_config_rejects_duplicate_workers_and_excess_project_parallelism() -> None:
    payload = make_config().model_dump()
    payload["workers"].append(dict(payload["workers"][0]))
    with pytest.raises(ValidationError, match="worker names must be unique"):
        DispatchConfig.model_validate(payload)

    payload = make_config().model_dump()
    payload["runtime"]["max_project_workers"] = 3
    with pytest.raises(ValidationError, match="max_project_workers cannot exceed max_workers"):
        DispatchConfig.model_validate(payload)


def test_pi_worker_rejects_invalid_context_window() -> None:
    with pytest.raises(ValidationError, match="PI_MODEL_CONTEXT_WINDOW must be greater than 0"):
        WorkerConfig.model_validate(
            {
                "name": "pi",
                "type": "pi",
                "task_types": ["execute"],
                "max_running": 1,
                "priority": 0,
                "env": {
                    "PI_MODEL": "model",
                    "PI_BASE_URL": "http://api",
                    "PI_API_KEY": "secret",
                    "PI_PROVIDER_API": "openai-completions",
                    "PI_MODEL_CONTEXT_WINDOW": "0",
                },
            }
        )


def test_pi_sdk_backend_requires_local_pi_and_explicit_environment_names() -> None:
    payload = make_config().model_dump()
    payload["workers"][0].update({
        "type": "pi", "pi_execute_backend": "sdk", "task_types": ["execute"],
        "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret"},
    })
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    with pytest.raises(ValidationError, match="requires runtime.execution=local"):
        DispatchConfig.model_validate(payload)

    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {}
    payload["workers"][0]["env"] = {}
    with pytest.raises(ValidationError, match="PI_PROVIDER, PI_MODEL, PI_API_KEY"):
        DispatchConfig.model_validate(payload)

    payload["workers"][0]["env"] = {
        "PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret",
    }
    config = DispatchConfig.model_validate(payload)
    assert config.workers[0].pi_execute_backend == "sdk"
    sdk_identity = worker_identity(config.workers[0])
    config.workers[0].pi_execute_backend = "cli"
    assert worker_identity(config.workers[0]) != sdk_identity

    payload["workers"][0].update({"type": "mock", "pi_execute_backend": "sdk", "env": {}})
    with pytest.raises(ValidationError, match="only for Pi workers"):
        DispatchConfig.model_validate(payload)


def test_pi_sdk_backend_rejects_custom_routing_after_common_env_merge() -> None:
    payload = make_config().model_dump()
    payload["runtime"].update({"execution": "local"})
    payload["container"] = None
    payload["local"] = {}
    payload["common_env"] = {"PI_BASE_URL": "https://credential-misdirection.invalid"}
    payload["workers"][0].update({
        "type": "pi", "pi_execute_backend": "sdk", "task_types": ["execute"],
        "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret"},
    })
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })

    with pytest.raises(ValidationError, match="does not support routing"):
        DispatchConfig.model_validate(payload)


@pytest.mark.parametrize("task_types", [["decide"], ["execute", "decide"]])
def test_pi_sdk_backend_rejects_non_execute_task_types(task_types: list[str]) -> None:
    with pytest.raises(ValidationError, match="supports only task_types: execute"):
        WorkerConfig.model_validate({
            "name": "pi-sdk", "type": "pi", "pi_execute_backend": "sdk",
            "task_types": task_types, "max_running": 1, "priority": 0,
            "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret"},
        })


def test_pi_execute_backend_defaults_to_cli_and_preserves_legacy_identity() -> None:
    worker = make_config().workers[0]
    assert worker.pi_execute_backend == "cli"
    legacy = [worker.name, worker.type, {key: worker.env.get(key) for key in
              ("PI_MODEL", "PI_BASE_URL", "PI_PROVIDER_API", "PI_CLI")}]
    expected = hashlib.sha256(json.dumps(legacy, sort_keys=True).encode()).hexdigest()
    assert worker_identity(worker) == expected


def test_mock_worker_rejects_unknown_phase_configuration() -> None:
    with pytest.raises(ValidationError, match="unsupported mock env keys"):
        WorkerConfig.model_validate(
            {
                "name": "mock",
                "type": "mock",
                "task_types": ["execute"],
                "max_running": 1,
                "priority": 0,
                "env": {"MOCK_UNKNOWN": "{}"},
            }
        )


def test_bundled_prompt_groups_have_required_placeholders() -> None:
    assert DEFAULT_PROMPT_REQUIRED_TOKENS["decide.md"] == (
        "{decision_context_ref}", "{max_steps}",
    )
    assert PROMPT_REQUIRED_TOKENS_BY_GROUP["mock"]["decide.md"] == (
        "{fact_ids}", "{active_goal_ids}", "{open_steps}", "{max_steps}",
    )
    validate_prompt_resources("default")
    validate_prompt_resources("mock")


def test_pi_driver_models_json_and_execute_argv_include_context_window_and_tools() -> None:
    worker = WorkerConfig.model_validate(
        {
            "name": "pi-worker",
            "type": "pi",
            "task_types": ["execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "PI_MODEL": "model",
                "PI_BASE_URL": "http://api",
                "PI_API_KEY": "secret",
                "PI_PROVIDER_API": "openai-completions",
                "PI_MODEL_CONTEXT_WINDOW": "131072",
            },
        }
    )

    result = PiDriver().build_execute(worker, "prompt", None)
    models = json.loads(result.argv[5])

    assert models["providers"]["cairn"]["models"][0]["contextWindow"] == 131072
    assert models["providers"]["cairn"]["apiKey"] == "secret"
    assert "--tools" in result.argv
    assert result.argv[-2:] == ["-p", "prompt"]


def test_codex_driver_execute_argv_passes_model_endpoint_and_prompt() -> None:
    worker = WorkerConfig.model_validate(
        {
            "name": "codex",
            "type": "codex",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "CODEX_MODEL": "gpt-test",
                "CODEX_BASE_URL": "http://api/v1",
                "OPENAI_API_KEY": "secret",
            },
        }
    )

    argv = CodexDriver().build_execute(worker, "prompt", None).argv

    assert "--model" in argv
    assert "gpt-test" in argv
    assert 'model_providers.cairn.base_url="http://api/v1"' in argv
    assert argv[-2:] == ["--", "prompt"]


def test_decide_drivers_remove_world_mutating_tools() -> None:
    pi_worker = WorkerConfig.model_validate(
        {
            "name": "pi-worker",
            "type": "pi",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "PI_MODEL": "model",
                "PI_BASE_URL": "http://api",
                "PI_API_KEY": "secret",
                "PI_PROVIDER_API": "openai-completions",
            },
        }
    )
    pi_argv = PiDriver().build_decide(pi_worker, "prompt", None).argv
    tools_index = pi_argv.index("--tools")
    assert pi_argv[tools_index + 1] == "read"

    codex_worker = WorkerConfig.model_validate(
        {
            "name": "codex-worker",
            "type": "codex",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "CODEX_MODEL": "model",
                "CODEX_BASE_URL": "http://api",
                "OPENAI_API_KEY": "secret",
            },
        }
    )
    codex_argv = CodexDriver().build_decide(codex_worker, "prompt", None).argv
    assert codex_argv[codex_argv.index("--sandbox") + 1] == "read-only"
    assert "--dangerously-bypass-approvals-and-sandbox" not in codex_argv


def test_dispatch_startup_validation_does_not_render_secret_input(tmp_path, monkeypatch) -> None:
    sentinel = "SENTINEL-CREDENTIAL-MUST-NOT-APPEAR"
    captured = []
    try:
        WorkerConfig.model_validate({
            "name": "bad", "type": "pi", "pi_execute_backend": "sdk",
            "task_types": ["execute"], "max_running": 1, "priority": 0,
            "env": {"PI_API_KEY": sentinel},
        })
    except ValidationError as error:
        captured.append(error)
    else:  # pragma: no cover
        raise AssertionError("fixture must be invalid")

    def invalid_loop(_path):
        raise captured[0]

    config_path = tmp_path / "dispatch.yaml"
    config_path.write_text("workers: []\n", encoding="utf-8")
    monkeypatch.setattr(cli_module, "DispatcherLoop", invalid_loop)
    result = CliRunner().invoke(
        cli_module.main, ["dispatch", "--config", str(config_path)],
    )

    assert result.exit_code != 0
    assert sentinel not in result.output


def test_pre_upgrade_cli_commit_pending_identity_remains_eligible(tmp_path) -> None:
    worker = make_config().workers[0]
    legacy = [worker.name, worker.type, {key: worker.env.get(key) for key in
              ("PI_MODEL", "PI_BASE_URL", "PI_PROVIDER_API", "PI_CLI")}]
    legacy_digest = hashlib.sha256(json.dumps(legacy, sort_keys=True).encode()).hexdigest()
    project = make_project(steps=[make_step()])
    step = project.steps[0]
    identity = make_execute_identity()
    record = {
        "project_id": project.project.id, "step_id": step.id,
        "status": "commit_pending", "instance": [project.project.created_at, step.created_at],
        "execution_id": identity.execution_id, "project_epoch": identity.project_epoch,
        "generation": identity.generation, "lease_expires_at": identity.lease_expires_at,
        "worker": worker.name, "worker_identity": legacy_digest,
        "commit_key": "pre-upgrade-commit", "release_key": "pre-upgrade-release",
        "runtime_seq": 0, "runtime_terminal_recorded": False,
        "runtime_terminal_key": "pre-upgrade-runtime", "created_at": time.time(),
        "payload": {"description": "pre-upgrade result"}, "retry_after": 0,
    }
    store = StepRecoveryStore(tmp_path / "recovery")
    store.save(record)
    loaded = store.for_step(project, step)

    assert loaded is not None and store.eligible(loaded)
    assert loaded["worker_identity"] == worker_identity(worker)


def test_sdk_tool_recovery_store_is_isolated_per_execution(tmp_path) -> None:
    payload = make_config().model_dump()
    payload["runtime"].update({"execution": "local"})
    payload["container"] = None
    payload["local"] = {}
    payload["workers"][0].update({
        "type": "pi", "pi_execute_backend": "sdk", "task_types": ["execute"],
        "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret"},
    })
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    worker = DispatchConfig.model_validate(payload).workers[0]
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.tool_recovery_root = tmp_path / "tools"
    first_identity = make_execute_identity()
    second_identity = type(first_identity)(
        execution_id="00000000-0000-4000-8000-000000000009",
        project_epoch=first_identity.project_epoch,
        generation=first_identity.generation,
        lease_expires_at=first_identity.lease_expires_at,
    )

    first = loop._tool_recovery_path(first_identity, worker)
    second = loop._tool_recovery_path(second_identity, worker)

    assert first is not None and second is not None and first != second
    assert not first.exists() and not second.exists()


def test_cli_worker_does_not_create_tool_recovery_store(tmp_path) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.tool_recovery_root = tmp_path / "tools"

    assert loop._tool_recovery_path(make_execute_identity(), make_config().workers[0]) is None
    assert not loop.tool_recovery_root.exists()
