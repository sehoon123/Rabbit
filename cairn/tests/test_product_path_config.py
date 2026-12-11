from __future__ import annotations

import json
from pathlib import Path
import sys

import pytest
import yaml

from cairn.dispatcher.config import DispatchConfig, RuntimeConfig, WorkerConfig
from cairn.dispatcher.workers.adapters.pi import PiDriver
from cairn.server.routers import web_api


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


def test_dispatch_yaml_path_resolution_order(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(web_api.Path, "home", lambda: tmp_path)
    monkeypatch.delenv("CAIRN_DISPATCH_CONFIG", raising=False)
    monkeypatch.delenv("CAIRN_REPORT_COMPOSER_CONFIG_PATH", raising=False)

    mac_path = (
        tmp_path / "Library" / "Application Support" / "Rabbit" / "local" / "dispatch.yaml"
    )
    mac_path.parent.mkdir(parents=True)
    mac_path.touch()
    assert web_api._dispatch_yaml_path() == mac_path

    report_composer_path = tmp_path / "report-composer.yaml"
    monkeypatch.setenv("CAIRN_REPORT_COMPOSER_CONFIG_PATH", str(report_composer_path))
    assert web_api._dispatch_yaml_path() == report_composer_path

    dispatch_path = tmp_path / "dispatch.yaml"
    monkeypatch.setenv("CAIRN_DISPATCH_CONFIG", str(dispatch_path))
    assert web_api._dispatch_yaml_path() == dispatch_path

    monkeypatch.delenv("CAIRN_DISPATCH_CONFIG")
    monkeypatch.delenv("CAIRN_REPORT_COMPOSER_CONFIG_PATH")
    mac_path.unlink()
    assert web_api._dispatch_yaml_path() == tmp_path / ".config" / "rabbit" / "dispatch.yaml"


@pytest.mark.parametrize(
    "relative_path",
    ["dispatch.yaml", "cairn/dispatch.local.example.yaml"],
)
def test_dispatch_examples_round_trip(relative_path: str, tmp_path: Path) -> None:
    config = DispatchConfig.load(REPOSITORY_ROOT / relative_path)

    serialized_path = tmp_path / "dispatch.yaml"
    serialized_path.write_text(
        yaml.safe_dump(config.model_dump(mode="json"), sort_keys=False),
        encoding="utf-8",
    )

    assert DispatchConfig.load(serialized_path) == config


@pytest.mark.parametrize(
    ("env_name", "field_name"),
    [
        ("CAIRN_MAX_WORKERS", "max_workers"),
        ("CAIRN_MAX_PROJECT_WORKERS", "max_project_workers"),
        ("CAIRN_MAX_RUNNING_PROJECTS", "max_running_projects"),
    ],
)
def test_runtime_concurrency_env_overrides(
    monkeypatch, env_name: str, field_name: str
) -> None:
    monkeypatch.setenv(env_name, "5")

    config = RuntimeConfig.model_validate(
        {
            "max_workers": 2,
            "max_project_workers": 2,
            "max_running_projects": 2,
            "interval": 3,
            "execution": "local",
            "prompt_group": "default",
        }
    )

    assert getattr(config, field_name) == 5


def test_runtime_concurrency_uses_config_without_env(monkeypatch) -> None:
    monkeypatch.delenv("CAIRN_MAX_WORKERS", raising=False)
    monkeypatch.delenv("CAIRN_MAX_PROJECT_WORKERS", raising=False)
    monkeypatch.delenv("CAIRN_MAX_RUNNING_PROJECTS", raising=False)

    config = RuntimeConfig.model_validate(
        {
            "max_workers": 2,
            "max_project_workers": 3,
            "max_running_projects": 4,
            "interval": 3,
            "execution": "local",
            "prompt_group": "default",
        }
    )

    assert config.max_workers == 2
    assert config.max_project_workers == 3
    assert config.max_running_projects == 4


def test_windows_launcher_pi_settings_are_consumed(tmp_path: Path) -> None:
    command = [sys.executable, str(tmp_path / "pi-cli.js")]
    agent_dir = tmp_path / "pi-agent"
    worker = WorkerConfig.model_validate(
        {
            "name": "local-pi",
            "type": "pi",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "PI_CLI_COMMAND_JSON": json.dumps(command),
                "PI_CODING_AGENT_DIR": str(agent_dir),
                "PI_MODEL": "model-id",
                "PI_BASE_URL": "https://provider.example/v1",
                "PI_PROVIDER_API": "openai-completions",
                "PI_API_KEY": "test-key",
            },
        }
    )

    driver = PiDriver(local=True)
    invocation = driver.build_execute(worker, "prompt", None)
    repair = driver.build_format_repair(worker, "rejected answer with secret", None)

    assert invocation.argv[:2] == command
    assert "--provider" in invocation.argv
    assert invocation.watch_dir == str(agent_dir / "sessions")
    assert (agent_dir / "models.json").is_file()
    assert repair is not None
    assert repair.stdin == "rejected answer with secret"
    assert "rejected answer with secret" not in repair.argv
    assert repair.argv[-1] == "-p"
    assert PiDriver(local=False).build_format_repair(
        worker, "rejected answer with secret", None,
    ) is None
