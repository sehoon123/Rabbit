from __future__ import annotations

import hashlib
import json
import time

import pytest
import yaml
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
from cairn.dispatcher.contracts import validate_execute_payload
from cairn.dispatcher.decision_context_selection import _finding_cohort_summary_index
from cairn.dispatcher.prompting import load_prompt
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.workers.adapters.codex import CodexDriver
from cairn.dispatcher.workers.adapters.pi import PiDriver
from cairn.server.finding_data import read_finding_identity_fields
from cairn.server.finding_projection import is_reportable_finding
from cairn.server.models import Finding

from conftest import make_config, make_execute_identity, make_project, make_step


@pytest.mark.parametrize("value", ["value\x00suffix", "value\ud800suffix"])
def test_worker_config_rejects_environment_that_cannot_cross_subprocess_boundary(
    value: str,
) -> None:
    with pytest.raises(ValidationError, match="environment"):
        WorkerConfig.model_validate({
            "name": "mock", "type": "mock", "task_types": ["decide"],
            "max_running": 1, "priority": 0, "env": {"BROKEN": value},
        })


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


def test_builtin_pi_sdk_ignores_custom_only_max_token_metadata() -> None:
    worker = WorkerConfig.model_validate({
        "name": "pi-sdk", "type": "pi", "pi_execute_backend": "sdk",
        "task_types": ["execute"], "max_running": 1, "priority": 0,
        "env": {
            "PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret",
            "PI_MODEL_MAX_TOKENS": "not-custom-provider-metadata",
        },
    })
    assert worker.env["PI_MODEL_MAX_TOKENS"] == "not-custom-provider-metadata"


def test_pi_sdk_backend_accepts_bounded_custom_routing() -> None:
    payload = make_config().model_dump()
    payload["runtime"].update({"execution": "local"})
    payload["container"] = None
    payload["local"] = {}
    payload["workers"][0].update({
        "type": "pi", "pi_execute_backend": "sdk", "task_types": ["execute"],
        "env": {
            "PI_SDK_CUSTOM_PROVIDER": "commandcode-v1",
            "PI_PROVIDER": "rabbit-commandcode",
            "PI_MODEL": "deepseek/deepseek-v4.1-flash",
            "PI_API_KEY": "secret",
            "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
            "PI_PROVIDER_API": "openai-chat-completions",
            "PI_PROVIDER_AUTH_HEADER": "true",
            "PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1"}',
            "PI_MODEL_CONTEXT_WINDOW": "1000000",
            "PI_MODEL_MAX_TOKENS": "128000",
        },
    })
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })

    config = DispatchConfig.model_validate(payload)
    worker = config.workers[0]
    assert worker.pi_execute_backend == "sdk"
    assert worker.env["PI_PROVIDER_API"] == "openai-completions"
    identity = worker_identity(worker)
    equivalent = WorkerConfig.model_validate({
        **worker.model_dump(),
        "env": {
            **worker.env,
            "PI_PROVIDER": " rabbit-commandcode ",
            "PI_MODEL": " deepseek/deepseek-v4.1-flash ",
            "PI_PROVIDER_HEADERS_JSON": '{ "X-CMD-ZDR" : "1" }',
            "PI_MODEL_CONTEXT_WINDOW": "1000000",
            "PI_MODEL_MAX_TOKENS": "128000",
        },
    })
    assert equivalent.env["PI_PROVIDER"] == "rabbit-commandcode"
    assert equivalent.env["PI_MODEL"] == "deepseek/deepseek-v4.1-flash"
    assert worker_identity(equivalent) == identity


def test_pi_sdk_custom_route_must_be_declared_in_worker_env() -> None:
    payload = make_config().model_dump()
    payload["runtime"].update({"execution": "local"})
    payload["container"] = None
    payload["local"] = {}
    payload["common_env"] = {
        "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
        "PI_PROVIDER_API": "openai-completions",
    }
    payload["workers"][0].update({
        "type": "pi", "pi_execute_backend": "sdk", "task_types": ["execute"],
        "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret"},
    })
    payload["workers"].append({
        "name": "pi-decide", "type": "pi", "task_types": ["decide"],
        "max_running": 1, "priority": 0,
        "env": {"PI_MODEL": "model", "PI_API_KEY": "secret"},
    })

    with pytest.raises(ValidationError, match="declared in the worker env, not common_env"):
        DispatchConfig.model_validate(payload)


def test_dispatch_load_rejects_placeholders_in_sdk_provider_metadata(
    tmp_path, monkeypatch,
) -> None:
    sentinel = "SENTINEL-CREDENTIAL-MUST-NOT-ENTER-MODELS-JSON"
    monkeypatch.setenv("RABBIT_TEST_PROVIDER_METADATA", sentinel)
    payload = make_config().model_dump(mode="json")
    payload["runtime"].update({"execution": "local"})
    payload["container"] = None
    payload["local"] = {}
    payload["common_env"] = {
        "PI_MODEL_MAX_TOKENS": "${RABBIT_TEST_PROVIDER_METADATA}",
    }
    payload["workers"][0].update({
        "type": "pi", "pi_execute_backend": "sdk", "task_types": ["execute"],
        "env": {
            "PI_SDK_CUSTOM_PROVIDER": "commandcode-v1",
            "PI_PROVIDER": "rabbit-commandcode",
            "PI_MODEL": "model",
            "PI_API_KEY": "${RABBIT_TEST_PROVIDER_METADATA}",
            "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
            "PI_PROVIDER_API": "openai-completions",
            "PI_PROVIDER_AUTH_HEADER": "true",
            "PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1"}',
        },
    })
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config_path = tmp_path / "dispatch.yaml"
    config_path.write_text(yaml.safe_dump(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="metadata must not contain environment placeholders") as caught:
        DispatchConfig.load(config_path)
    assert sentinel not in str(caught.value)


@pytest.mark.parametrize(
    ("selector", "placeholder"),
    [
        ("type", "${RABBIT_TEST_WORKER_TYPE}"),
        ("pi_execute_backend", "${RABBIT_TEST_EXECUTE_BACKEND}"),
    ],
)
def test_dispatch_load_requires_literal_worker_selectors_before_metadata_expansion(
    tmp_path, monkeypatch, selector: str, placeholder: str,
) -> None:
    sentinel = "sk-review-sentinel"
    monkeypatch.setenv("RABBIT_TEST_WORKER_TYPE", "pi")
    monkeypatch.setenv("RABBIT_TEST_EXECUTE_BACKEND", "sdk")
    monkeypatch.setenv("RABBIT_TEST_COMMANDCODE_KEY", sentinel)
    payload = make_config().model_dump(mode="json")
    payload["runtime"].update({"execution": "local"})
    payload["container"] = None
    payload["local"] = {}
    payload["workers"][0].update({
        "type": "pi", "pi_execute_backend": "sdk", "task_types": ["execute"],
        "env": {
            "PI_SDK_CUSTOM_PROVIDER": "commandcode-v1",
            "PI_PROVIDER": "rabbit-commandcode",
            "PI_MODEL": "${RABBIT_TEST_COMMANDCODE_KEY}",
            "PI_API_KEY": "${RABBIT_TEST_COMMANDCODE_KEY}",
            "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
            "PI_PROVIDER_API": "openai-completions",
            "PI_PROVIDER_AUTH_HEADER": "true",
            "PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1"}',
        },
        selector: placeholder,
    })
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config_path = tmp_path / f"dispatch-{selector}.yaml"
    config_path.write_text(yaml.safe_dump(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="selectors must be literal") as caught:
        DispatchConfig.load(config_path)
    assert sentinel not in str(caught.value)


@pytest.mark.parametrize(
    ("selector", "placeholder", "resolved"),
    [
        ("type", "${RABBIT_TEST_NON_SDK_TYPE}", "mock"),
        ("pi_execute_backend", "${RABBIT_TEST_NON_SDK_BACKEND}", "cli"),
    ],
)
def test_dispatch_load_allows_interpolated_non_sdk_selectors(
    tmp_path, monkeypatch, selector: str, placeholder: str, resolved: str,
) -> None:
    monkeypatch.setenv("RABBIT_TEST_NON_SDK_TYPE", "mock")
    monkeypatch.setenv("RABBIT_TEST_NON_SDK_BACKEND", "cli")
    payload = make_config().model_dump(mode="json")
    payload["workers"][0][selector] = placeholder
    config_path = tmp_path / f"dispatch-non-sdk-{selector}.yaml"
    config_path.write_text(yaml.safe_dump(payload), encoding="utf-8")

    config = DispatchConfig.load(config_path)

    assert getattr(config.workers[0], selector) == resolved


def test_dispatch_load_expands_shared_yaml_alias_only_once(tmp_path, monkeypatch) -> None:
    sentinel = "alias-secret-must-not-reach-provider-metadata"
    monkeypatch.setenv(
        "RABBIT_TEST_ALIAS_TYPE_STAGE", "${RABBIT_TEST_ALIAS_TYPE_FINAL}",
    )
    monkeypatch.setenv("RABBIT_TEST_ALIAS_TYPE_FINAL", "pi")
    monkeypatch.setenv(
        "RABBIT_TEST_ALIAS_MODEL_STAGE", "${RABBIT_TEST_ALIAS_MODEL_FINAL}",
    )
    monkeypatch.setenv("RABBIT_TEST_ALIAS_MODEL_FINAL", sentinel)
    payload = make_config().model_dump(mode="json")
    payload["runtime"].update({"execution": "local"})
    payload["container"] = None
    payload["local"] = {}
    shared_worker = payload["workers"][0]
    shared_worker.update({
        "type": "${RABBIT_TEST_ALIAS_TYPE_STAGE}",
        "pi_execute_backend": "sdk",
        "task_types": ["execute"],
        "env": {
            "PI_SDK_CUSTOM_PROVIDER": "commandcode-v1",
            "PI_PROVIDER": "rabbit-commandcode",
            "PI_MODEL": "${RABBIT_TEST_ALIAS_MODEL_STAGE}",
            "PI_API_KEY": "different-secret",
            "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
            "PI_PROVIDER_API": "openai-completions",
            "PI_PROVIDER_AUTH_HEADER": "true",
            "PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1"}',
        },
    })
    payload["runtime"]["ignored_alias"] = shared_worker
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    payload = {"runtime": payload.pop("runtime"), **payload}
    config_path = tmp_path / "dispatch-shared-alias.yaml"
    rendered = yaml.safe_dump(payload, sort_keys=False)
    assert "&id" in rendered and "*id" in rendered
    config_path.write_text(rendered, encoding="utf-8")

    with pytest.raises(ValidationError) as caught:
        DispatchConfig.load(config_path)

    assert sentinel not in str(caught.value)


def test_pi_sdk_rejects_reserved_commandcode_provider_without_profile() -> None:
    with pytest.raises(ValidationError, match="requires PI_SDK_CUSTOM_PROVIDER=commandcode-v1"):
        WorkerConfig.model_validate({
            "name": "pi-sdk", "type": "pi", "pi_execute_backend": "sdk",
            "task_types": ["execute"], "max_running": 1, "priority": 0,
            "env": {
                "PI_PROVIDER": "rabbit-commandcode",
                "PI_MODEL": "deepseek/deepseek-v4.1-flash",
                "PI_API_KEY": "secret",
            },
        })


@pytest.mark.parametrize(
    ("updates", "message"),
    [
        ({"PI_SDK_CUSTOM_PROVIDER": ""}, "commandcode-v1"),
        ({"PI_BASE_URL": "https://user:pass@api.example.test"}, "Commandcode endpoint"),
        ({"PI_BASE_URL": "http://127.0.0.1:8766/provider/v1"}, "fixed Commandcode endpoint"),
        ({"PI_BASE_URL": "https://api.commandcode.ai/provider/v1?"}, "safe absolute URL"),
        ({"PI_PROVIDER_HEADERS_JSON": '{"Authorization":"secret"}'}, "forbidden header"),
        ({"PI_PROVIDER_API": "openai-responses"}, "not supported by Pi SDK"),
        (
            {"PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1","X-CMD-ZDR":"0"}'},
            "contain only x-cmd-zdr",
        ),
        (
            {"PI_MODEL_CONTEXT_WINDOW": "1024", "PI_MODEL_MAX_TOKENS": "2048"},
            "must not exceed",
        ),
        ({"PI_PROVIDER": "unsafe/provider"}, "must be rabbit-commandcode"),
        ({"PI_MODEL": "prefix-secret-suffix"}, "must not contain PI_API_KEY"),
        ({"PI_PROVIDER_AUTH_HEADER": "false"}, "must be true"),
        ({"PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"0"}'}, "requires x-cmd-zdr=1"),
    ],
)
def test_pi_sdk_backend_rejects_incomplete_or_credential_bearing_custom_routing(
    updates: dict[str, str], message: str,
) -> None:
    env = {
        "PI_SDK_CUSTOM_PROVIDER": "commandcode-v1",
        "PI_PROVIDER": "rabbit-commandcode",
        "PI_MODEL": "model",
        "PI_API_KEY": "secret",
        "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
        "PI_PROVIDER_API": "openai-completions",
        "PI_PROVIDER_AUTH_HEADER": "true",
        "PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1"}',
        **updates,
    }
    with pytest.raises(ValidationError, match=message):
        WorkerConfig.model_validate({
            "name": "pi-sdk", "type": "pi", "pi_execute_backend": "sdk",
            "task_types": ["execute"], "max_running": 1, "priority": 0,
            "env": env,
        })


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


@pytest.mark.parametrize(("prompt_name", "expected_identity"), [
    ("execute.md", {
        "endpoint": "https://example.test/api/login",
        "vulnerability_class": "sql_injection",
        "input_point": "username",
    }),
    ("execute_conclude.md", {
        "endpoint": "https://example.test/search",
        "vulnerability_class": "xss",
        "input_point": "q",
    }),
])
def test_default_finding_examples_supply_strict_cohort_identity(
    prompt_name: str, expected_identity: dict[str, str],
) -> None:
    example_line = next(
        line for line in load_prompt("default", prompt_name).splitlines()
        if '"finding":' in line
    )
    kind, data = validate_execute_payload(json.loads(example_line))
    assert kind == "fact" and data is not None

    # The server supplies the IDs, linked Fact and timestamp, not the model.
    project = make_project()
    project.findings = [
        Finding(**data["finding"], id=f"finding-{fact.id}", fact_id=fact.id, created_at=project.project.created_at)
        for fact in project.facts
    ]
    example, repeat = project.findings
    assert is_reportable_finding(example.kind, example.severity, example.fact_id)
    assert example.data == expected_identity
    assert read_finding_identity_fields(example.data) == expected_identity

    [cohort] = _finding_cohort_summary_index(project, goal_premise_fact_ids=(), endpoint_only=True)
    assert (cohort["finding_id"], cohort["latest_finding_id"], cohort["occurrence_count"]) == (example.id, repeat.id, 2)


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


def test_decide_drivers_expose_full_tools() -> None:
    """The Decide role is prompt-controlled, not harness-restricted.

    The decide.md prompt directs the model to plan without executing.
    The driver must not remove tools as a harness-level constraint.
    """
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
    assert "bash" in pi_argv[tools_index + 1]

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
