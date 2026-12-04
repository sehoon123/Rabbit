from __future__ import annotations

import asyncio
import errno
import json
from pathlib import Path
import threading
from urllib.parse import urlsplit

import anyio
from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
import yaml

from cairn.dispatcher.config import DispatchConfig
from cairn.dispatcher.internal_api import SECRET_MASK, _write_dispatch_config, create_internal_app
from cairn.dispatcher.runtime.startup_healthcheck import StartupHealthcheckResult
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.sessions.pi_sdk import PiSdkBridgeError
from cairn.server.routers import workers as workers_router


def _config(workers: list[dict]) -> DispatchConfig:
    return DispatchConfig.model_validate(
        {
            "server": "http://server",
            "runtime": {
                "max_workers": 4,
                "max_running_projects": 2,
                "max_project_workers": 2,
                "interval": 1,
                "healthcheck_timeout": 1,
                "prompt_group": "mock",
            },
            "tasks": {
                "bootstrap": {"timeout": 1, "conclude_timeout": 1},
                "reason": {"timeout": 1, "max_intents": 3},
                "explore": {"timeout": 1, "conclude_timeout": 1},
            },
            "container": {
                "image": "cairn-agent:latest",
                "network_mode": "bridge",
                "completed_action": "remove",
            },
            "workers": workers,
        }
    )


class _Loop:
    def __init__(self, config_path, config: DispatchConfig):
        self.config_path = config_path
        self.config = config
        self.worker_unhealthy_until = {"removed": 123.0}
        self.worker_rejected_until = {("proj", "explore", "removed"): 123.0}
        self._config_lock = threading.RLock()
        self.container_manager = object()

    def apply_config(self, config: DispatchConfig) -> None:
        with self._config_lock:
            worker_names = {worker.name for worker in config.workers}
            self.config = config
            for name in list(self.worker_unhealthy_until):
                if name not in worker_names:
                    self.worker_unhealthy_until.pop(name, None)
            for key in list(self.worker_rejected_until):
                if key[2] not in worker_names:
                    self.worker_rejected_until.pop(key, None)


class _ProductionApplyLoop(_Loop):
    apply_config = DispatcherLoop.apply_config

    def __init__(self, config_path, config: DispatchConfig):
        super().__init__(config_path, config)
        self._local_ready_sdk = True
        self._local_ready_probe_prefixes = set()
        self._local_ready_worker_signatures = {
            DispatcherLoop._local_probe_signature(worker)
            for worker in config.workers
            if worker.enabled
        }
        self.local_startup_unready_workers = set()


def _client(
    tmp_path, config: DispatchConfig, *, loop_class: type[_Loop] = _Loop,
) -> tuple[TestClient, _Loop]:
    path = tmp_path / "dispatch.yaml"
    path.write_text(
        yaml.safe_dump(config.model_dump(mode="json"), sort_keys=False),
        encoding="utf-8",
    )
    loop = loop_class(path, config)
    return TestClient(create_internal_app(loop)), loop


def _local_mock_config(tmp_path, *, common_env: dict[str, str] | None = None) -> DispatchConfig:
    payload = _config([{
        "name": "mock-both", "type": "mock", "enabled": True,
        "task_types": ["decide", "execute"], "max_running": 1, "priority": 0, "env": {},
    }]).model_dump(mode="json")
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["common_env"] = common_env or {}
    return DispatchConfig.model_validate(payload)


def _sdk_config(tmp_path) -> DispatchConfig:
    payload = _config([
        {
            "name": "mock-decide", "type": "mock", "enabled": True,
            "task_types": ["decide"], "max_running": 1, "priority": 0, "env": {},
        },
        {
            "name": "mock-execute", "type": "mock", "enabled": True,
            "task_types": ["execute"], "max_running": 1, "priority": 0, "env": {},
        },
    ]).model_dump(mode="json")
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][1] = {
        "name": "pi-sdk", "type": "pi", "enabled": True,
        "pi_execute_backend": "sdk", "task_types": ["execute"],
        "max_running": 1, "priority": 0,
        "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret-token"},
    }
    return DispatchConfig.model_validate(payload)


def test_internal_worker_config_masks_secret_env_values(tmp_path):
    client, _loop = _client(
        tmp_path,
        _config(
            [
                {
                    "name": "claude-1",
                    "type": "claudecode",
                    "enabled": True,
                    "task_types": ["bootstrap", "reason", "explore"],
                    "max_running": 1,
                    "priority": 0,
                    "env": {
                        "ANTHROPIC_MODEL": "model-a",
                        "ANTHROPIC_BASE_URL": "https://example.test",
                        "ANTHROPIC_AUTH_TOKEN": "secret-token",
                    },
                }
            ]
        ),
    )

    body = client.get("/internal/workers/config").json()
    worker = body["workers"][0]
    assert worker["env"]["ANTHROPIC_AUTH_TOKEN"] == SECRET_MASK
    assert "ANTHROPIC_AUTH_TOKEN" in worker["secret_env_keys"]
    assert "secret-token" not in str(body)


@pytest.mark.parametrize("via_shell", [False, True], ids=["executable", "shell-entry-point"])
def test_public_worker_config_displays_literal_pi_wrapper_model(tmp_path, monkeypatch, via_shell):
    wrapper = tmp_path / "Pi wrapper"
    model = "rits/deepseek-ai/DeepSeek-V4.1-Flash-1017"
    model_arg = f'--model="{model}"' if via_shell else f"--model '{model}'"
    sentinel = tmp_path / "wrapper-must-not-run"
    wrapper.write_text(
        "#!/usr/bin/env bash\nset -eu\n# --model commented-out\n"
        f'export CHECK="$(touch \'{sentinel}\')"\n'
        'export WRAPPER_TOKEN=never-echo-script-contents\n'
        'exec "/opt/Pi Tools/pi" --provider example \\\n'
        f'  {model_arg} --thinking high "$@"\n',
        encoding="utf-8",
    )
    wrapper.chmod(0o700)
    command = ["/bin/bash", str(wrapper)] if via_shell else [str(wrapper)]
    env = {"PI_CLI_COMMAND_JSON": json.dumps(command)}
    payload = _local_mock_config(tmp_path).model_dump(mode="json")
    payload["workers"][0].update(name="pi-wrapper", type="pi", env=env)
    dispatcher, loop = _client(tmp_path, DispatchConfig.model_validate(payload))
    app = FastAPI()
    app.include_router(workers_router.router)
    monkeypatch.setattr(
        workers_router.requests, "request",
        lambda method, url, **kwargs: dispatcher.request(method, urlsplit(url).path, json=kwargs["json"]),
    )

    response = TestClient(app).get("/api/workers/config")
    assert response.status_code == 200
    worker = response.json()["workers"][0]
    assert worker["display_model"] == model
    assert worker["env"] == env
    assert "never-echo-script-contents" not in response.text

    worker["display_model"] = "client-supplied"
    saved = dispatcher.put("/internal/workers/config", json={"workers": [worker]})
    assert saved.status_code == 200
    assert saved.json()["workers"][0]["display_model"] == model
    assert loop.config.workers[0].env == env
    assert "display_model" not in loop.config_path.read_text(encoding="utf-8")
    assert not sentinel.exists()


def test_internal_worker_config_older_update_preserves_sdk_backend(tmp_path):
    payload = _config([
        {
            "name": "mock-decide", "type": "mock", "enabled": True,
            "task_types": ["decide"], "max_running": 1, "priority": 0, "env": {},
        },
        {
            "name": "mock-decide-spare", "type": "mock", "enabled": True,
            "task_types": ["decide", "execute"], "max_running": 1, "priority": 0, "env": {},
        },
    ]).model_dump(mode="json")
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"].append({
        "name": "pi-sdk", "type": "pi", "enabled": True,
        "pi_execute_backend": "sdk", "task_types": ["execute"],
        "max_running": 1, "priority": 0,
        "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret-token"},
    })
    config = DispatchConfig.model_validate(payload)
    client, loop = _client(tmp_path, config)
    body = client.get("/internal/workers/config").json()
    assert body["workers"][2]["pi_execute_backend"] == "sdk"
    body["workers"][0]["enabled"] = False
    body["workers"][2].pop("pi_execute_backend")  # old dashboard payload

    response = client.put("/internal/workers/config", json=body)

    assert response.status_code == 200, response.text
    assert loop.config.workers[2].pi_execute_backend == "sdk"


def test_internal_worker_config_preserves_masked_secret_on_update(tmp_path):
    client, loop = _client(
        tmp_path,
        _config(
            [
                {
                    "name": "claude-1",
                    "type": "claudecode",
                    "enabled": True,
                    "task_types": ["bootstrap", "reason", "explore"],
                    "max_running": 1,
                    "priority": 0,
                    "env": {
                        "ANTHROPIC_MODEL": "model-a",
                        "ANTHROPIC_BASE_URL": "https://example.test",
                        "ANTHROPIC_AUTH_TOKEN": "secret-token",
                    },
                }
            ]
        ),
    )

    response = client.put(
        "/internal/workers/config",
        json={
            "workers": [
                {
                    "name": "claude-1",
                    "type": "claudecode",
                    "enabled": True,
                    "task_types": ["bootstrap", "reason"],
                    "max_running": 2,
                    "priority": 1,
                    "env": {
                        "ANTHROPIC_MODEL": "model-a",
                        "ANTHROPIC_BASE_URL": "https://example.test",
                        "ANTHROPIC_AUTH_TOKEN": SECRET_MASK,
                    },
                }
            ]
        },
    )

    assert response.status_code == 200
    worker = loop.config.workers[0]
    assert worker.max_running == 2
    assert worker.env["ANTHROPIC_MODEL"] == "model-a"
    assert worker.env["ANTHROPIC_AUTH_TOKEN"] == "secret-token"
    assert "removed" not in loop.worker_unhealthy_until
    assert loop.worker_rejected_until == {}


@pytest.mark.parametrize("raw_worker_name", ["pi-sdk", "${SDK_WORKER_NAME}"])
def test_internal_worker_config_preserves_sdk_api_key_binding_on_priority_update(
    tmp_path, monkeypatch, raw_worker_name,
):
    credential = "commandcode-credential-without-name-marker"
    server_credential = "http://server.invalid/resolved-credential-regression-value"
    model = "deepseek/deepseek-v4.1-flash"
    monkeypatch.setenv("COMMANDCODE_CREDENTIAL", credential)
    monkeypatch.setenv("RABBIT_SERVER_URL_TOKEN", server_credential)
    monkeypatch.setenv("SDK_WORKER_NAME", "pi-sdk")
    monkeypatch.setenv("UNRELATED_TOKEN", model)
    payload = _sdk_config(tmp_path).model_dump(mode="json")
    payload["server"] = "${RABBIT_SERVER_URL_TOKEN}"
    payload["workers"][1]["name"] = raw_worker_name
    payload["workers"][1]["env"] = {
        "PI_SDK_CUSTOM_PROVIDER": "commandcode-v1",
        "PI_PROVIDER": "rabbit-commandcode",
        "PI_MODEL": model,
        "PI_API_KEY": "${COMMANDCODE_CREDENTIAL}",
        "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
        "PI_PROVIDER_API": "openai-completions",
        "PI_PROVIDER_AUTH_HEADER": "true",
        "PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1"}',
    }
    config_path = tmp_path / "dispatch.yaml"
    config_path.write_text(
        yaml.safe_dump(payload, sort_keys=False), encoding="utf-8",
    )
    loop = _Loop(config_path, DispatchConfig.load(config_path))
    client = TestClient(create_internal_app(loop))
    body = client.get("/internal/workers/config").json()
    body["workers"][1]["priority"] = 1

    response = client.put("/internal/workers/config", json=body)

    assert response.status_code == 200, response.text
    saved_text = config_path.read_text(encoding="utf-8")
    saved = yaml.safe_load(saved_text)
    assert saved["workers"][1]["name"] == raw_worker_name
    assert saved["workers"][1]["env"]["PI_API_KEY"] == "${COMMANDCODE_CREDENTIAL}"
    assert saved["workers"][1]["env"]["PI_MODEL"] == model
    assert saved["server"] == "${RABBIT_SERVER_URL_TOKEN}"
    assert credential not in saved_text
    assert server_credential not in saved_text
    reloaded = DispatchConfig.load(config_path)
    assert reloaded.server == server_credential
    assert reloaded.workers[1].name == "pi-sdk"
    assert reloaded.workers[1].env["PI_MODEL"] == model


def test_internal_worker_config_preserves_raw_null_environment(tmp_path) -> None:
    path = tmp_path / "dispatch.yaml"
    raw_config = _config([{
        "name": "mock-both", "type": "mock", "enabled": True,
        "task_types": ["decide", "execute"], "max_running": 1,
        "priority": 0, "env": {},
    }]).model_dump(mode="json")
    raw_config["workers"][0]["env"] = None
    path.write_text(yaml.safe_dump(raw_config, sort_keys=False), encoding="utf-8")
    config = DispatchConfig.load(path)
    loop = _Loop(path, config)
    client = TestClient(create_internal_app(loop))
    body = client.get("/internal/workers/config").json()
    body["workers"][0]["priority"] = 3

    response = client.put("/internal/workers/config", json=body)

    assert response.status_code == 200
    saved = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert saved["workers"][0]["env"] is None
    assert saved["workers"][0]["priority"] == 3
    assert DispatchConfig.load(path).workers[0].priority == 3


def test_internal_worker_config_rejects_stale_raw_document_that_diverges_from_apply(
    tmp_path,
) -> None:
    workers = [
        {
            "name": "mock-a", "type": "mock", "enabled": True,
            "task_types": ["decide", "execute"], "max_running": 1,
            "priority": 0, "env": {},
        },
        {
            "name": "mock-b", "type": "mock", "enabled": True,
            "task_types": ["decide"], "max_running": 1,
            "priority": 1, "env": {},
        },
    ]
    path = tmp_path / "dispatch.yaml"
    config = _config(workers)
    raw_config = config.model_dump(mode="json")
    raw_config["workers"][1]["enabled"] = False
    path.write_text(yaml.safe_dump(raw_config, sort_keys=False), encoding="utf-8")
    loop = _Loop(path, config)
    client = TestClient(create_internal_app(loop))
    body = client.get("/internal/workers/config").json()
    body["workers"][0]["task_types"] = ["decide"]
    body["workers"][1]["task_types"] = ["decide", "execute"]

    response = client.put("/internal/workers/config", json=body)

    assert response.status_code == 500
    saved = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert saved["workers"][0]["task_types"] == ["decide", "execute"]
    assert saved["workers"][1]["enabled"] is False
    assert loop.config.workers[0].task_types == ["decide", "execute"]


def test_internal_worker_config_rejects_stale_host_priority_edit(tmp_path) -> None:
    config = _config([{
        "name": "mock-both", "type": "mock", "enabled": True,
        "task_types": ["decide", "execute"], "max_running": 1,
        "priority": 0, "env": {},
    }])
    path = tmp_path / "dispatch.yaml"
    raw_config = config.model_dump(mode="json")
    raw_config["workers"][0]["priority"] = 9
    path.write_text(yaml.safe_dump(raw_config, sort_keys=False), encoding="utf-8")
    loop = _Loop(path, config)
    client = TestClient(create_internal_app(loop))
    body = client.get("/internal/workers/config").json()
    body["workers"][0]["priority"] = 2

    response = client.put("/internal/workers/config", json=body)

    assert response.status_code == 500
    assert DispatchConfig.load(path).workers[0].priority == 9
    assert loop.config.workers[0].priority == 0
    assert list(tmp_path.glob(".dispatch.yaml.*.tmp")) == []


def test_internal_worker_config_serializes_concurrent_settings_writes(tmp_path) -> None:
    client, loop = _client(tmp_path, _config([{
        "name": "mock-both", "type": "mock", "enabled": True,
        "task_types": ["decide", "execute"], "max_running": 1,
        "priority": 0, "env": {},
    }]))
    bodies = []
    for priority in (1, 2):
        body = client.get("/internal/workers/config").json()
        body["workers"][0]["priority"] = priority
        bodies.append(body)

    async def update_both():
        transport = httpx.ASGITransport(app=client.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as async_client:
            return await asyncio.gather(*[
                async_client.put("/internal/workers/config", json=body)
                for body in bodies
            ])

    responses = asyncio.run(update_both())

    assert sorted(response.status_code for response in responses) == [200, 200]
    saved = DispatchConfig.load(loop.config_path)
    assert saved.workers[0].priority == loop.config.workers[0].priority
    assert saved.workers[0].priority in {1, 2}
    assert list(tmp_path.glob(".dispatch.yaml.*.tmp")) == []


def test_internal_worker_config_async_lock_works_with_one_thread_token(tmp_path) -> None:
    client, loop = _client(tmp_path, _config([{
        "name": "mock-both", "type": "mock", "enabled": True,
        "task_types": ["decide", "execute"], "max_running": 1,
        "priority": 0, "env": {},
    }]))
    bodies = []
    for priority in (1, 2):
        body = client.get("/internal/workers/config").json()
        body["workers"][0]["priority"] = priority
        bodies.append(body)

    async def update_both():
        transport = httpx.ASGITransport(app=client.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as async_client:
            limiter = anyio.to_thread.current_default_thread_limiter()
            original_tokens = limiter.total_tokens
            limiter.total_tokens = 1
            try:
                return await asyncio.wait_for(
                    asyncio.gather(*[
                        async_client.put("/internal/workers/config", json=body)
                        for body in bodies
                    ]),
                    timeout=5,
                )
            finally:
                limiter.total_tokens = original_tokens

    responses = asyncio.run(update_both())

    assert sorted(response.status_code for response in responses) == [200, 200]
    saved = DispatchConfig.load(loop.config_path)
    assert saved.workers[0].priority == loop.config.workers[0].priority
    assert saved.workers[0].priority in {1, 2}


def test_internal_worker_config_cancellation_holds_lock_until_transaction_finishes(
    tmp_path, monkeypatch,
) -> None:
    client, loop = _client(tmp_path, _config([{
        "name": "mock-both", "type": "mock", "enabled": True,
        "task_types": ["decide", "execute"], "max_running": 1,
        "priority": 0, "env": {},
    }]))
    bodies = []
    for priority in (1, 2):
        body = client.get("/internal/workers/config").json()
        body["workers"][0]["priority"] = priority
        bodies.append(body)
    first_at_replace = threading.Event()
    release_first = threading.Event()
    original_replace = Path.replace

    def pause_first_replace(self, target):
        staged = yaml.safe_load(self.read_text(encoding="utf-8"))
        if staged["workers"][0]["priority"] == 1:
            first_at_replace.set()
            if not release_first.wait(timeout=5):
                raise TimeoutError("cancelled transaction was not released")
        return original_replace(self, target)

    monkeypatch.setattr(Path, "replace", pause_first_replace)

    async def run_cancelled_update():
        transport = httpx.ASGITransport(app=client.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as async_client:
            first = asyncio.create_task(
                async_client.put("/internal/workers/config", json=bodies[0]),
            )
            for _ in range(200):
                if first_at_replace.is_set():
                    break
                await asyncio.sleep(0.01)
            assert first_at_replace.is_set()
            first.cancel()
            second = asyncio.create_task(
                async_client.put("/internal/workers/config", json=bodies[1]),
            )
            await asyncio.sleep(0.05)
            assert not first.done()
            assert not second.done()
            release_first.set()
            with pytest.raises(asyncio.CancelledError):
                await first
            return await asyncio.wait_for(second, timeout=5)

    try:
        response = asyncio.run(run_cancelled_update())
    finally:
        release_first.set()

    assert response.status_code == 200
    saved = DispatchConfig.load(loop.config_path)
    assert saved.workers[0].priority == 2
    assert loop.config.workers[0].priority == 2
    assert list(tmp_path.glob(".dispatch.yaml.*.tmp")) == []


def test_internal_worker_config_preserves_shared_environment_alias(tmp_path) -> None:
    shared_env = {"SHARED_VALUE": "same"}
    raw_config = _config([
        {
            "name": "mock-a", "type": "mock", "enabled": True,
            "task_types": ["decide", "execute"], "max_running": 1,
            "priority": 0, "env": {},
        },
        {
            "name": "mock-b", "type": "mock", "enabled": True,
            "task_types": ["decide"], "max_running": 1,
            "priority": 1, "env": {},
        },
    ]).model_dump(mode="json")
    raw_config["workers"][0]["env"] = shared_env
    raw_config["workers"][1]["env"] = shared_env
    path = tmp_path / "dispatch.yaml"
    path.write_text(yaml.safe_dump(raw_config, sort_keys=False), encoding="utf-8")
    config = DispatchConfig.load(path)
    loop = _Loop(path, config)
    client = TestClient(create_internal_app(loop))
    body = client.get("/internal/workers/config").json()
    body["workers"][0]["priority"] = 2

    response = client.put("/internal/workers/config", json=body)

    assert response.status_code == 200
    saved = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert saved["workers"][0]["env"] is saved["workers"][1]["env"]
    assert saved["workers"][0]["priority"] == 2
    assert DispatchConfig.load(path).workers[0].priority == 2


def test_internal_worker_config_rejects_session_authored_launch_environment(tmp_path):
    client, loop = _client(
        tmp_path,
        _config([{
            "name": "claude-1",
            "type": "claudecode",
            "enabled": True,
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "ANTHROPIC_MODEL": "model-a",
                "ANTHROPIC_BASE_URL": "https://example.test",
                "ANTHROPIC_AUTH_TOKEN": "secret-token",
            },
        }]),
    )
    body = client.get("/internal/workers/config").json()
    body["workers"][0]["env"]["PATH"] = "/browser/supplied"

    response = client.put("/internal/workers/config", json=body)

    assert response.status_code == 403
    assert "browser/supplied" not in response.text
    assert "PATH" not in loop.config.workers[0].env


def test_internal_worker_config_update_preserves_container_isolation(tmp_path):
    config = _config(
        [
            {
                "name": "mock-1",
                "type": "mock",
                "enabled": True,
                "task_types": ["bootstrap"],
                "max_running": 1,
                "priority": 0,
                "env": {},
            }
        ]
    )
    config = config.model_copy(
        update={
            "server": "http://rabbit-pentest-server:8000",
            "container": config.container.model_copy(
                update={
                    "network_mode": "rabbit-pentest-net",
                    "name_prefix": "rabbit-pentest-dispatch-",
                    "startup_name_prefix": "rabbit-pentest-startup-healthcheck-",
                }
            ),
        }
    )
    client, loop = _client(tmp_path, config)

    response = client.put(
        "/internal/workers/config",
        json={
            "workers": [
                {
                    "name": "mock-1",
                    "type": "mock",
                    "enabled": True,
                    "task_types": ["bootstrap"],
                    "max_running": 1,
                    "priority": 1,
                    "env": {},
                }
            ]
        },
    )

    assert response.status_code == 200
    assert loop.config.server == "http://rabbit-pentest-server:8000"
    assert loop.config.container.network_mode == "rabbit-pentest-net"
    assert loop.config.container.name_prefix == "rabbit-pentest-dispatch-"
    assert loop.config.container.startup_name_prefix == "rabbit-pentest-startup-healthcheck-"
    saved = yaml.safe_load((tmp_path / "dispatch.yaml").read_text(encoding="utf-8"))
    assert saved["server"] == "http://rabbit-pentest-server:8000"
    assert saved["container"]["network_mode"] == "rabbit-pentest-net"
    assert saved["container"]["name_prefix"] == "rabbit-pentest-dispatch-"
    assert saved["container"]["startup_name_prefix"] == "rabbit-pentest-startup-healthcheck-"


def test_internal_worker_config_validation_failure_does_not_apply(tmp_path):
    client, loop = _client(
        tmp_path,
        _config(
            [
                {
                    "name": "mock-1",
                    "type": "mock",
                    "enabled": True,
                    "task_types": ["bootstrap"],
                    "max_running": 1,
                    "priority": 0,
                    "env": {},
                }
            ]
        ),
    )

    response = client.put(
        "/internal/workers/config",
        json={
            "workers": [
                {
                    "name": "mock-1",
                    "type": "mock",
                    "enabled": True,
                    "task_types": ["bootstrap"],
                    "max_running": 0,
                    "priority": 0,
                    "env": {},
                }
            ]
        },
    )

    assert response.status_code == 422
    assert [worker.name for worker in loop.config.workers] == ["mock-1"]


def test_internal_worker_config_rejects_all_disabled_workers(tmp_path):
    client, loop = _client(
        tmp_path,
        _config(
            [
                {
                    "name": "mock-1",
                    "type": "mock",
                    "enabled": True,
                    "task_types": ["bootstrap"],
                    "max_running": 1,
                    "priority": 0,
                    "env": {},
                }
            ]
        ),
    )

    response = client.put(
        "/internal/workers/config",
        json={
            "workers": [
                {
                    "name": "mock-1",
                    "type": "mock",
                    "enabled": False,
                    "task_types": ["bootstrap"],
                    "max_running": 1,
                    "priority": 0,
                    "env": {},
                }
            ]
        },
    )

    assert response.status_code == 422
    assert loop.config.workers[0].enabled is True


def test_sdk_worker_connectivity_uses_bounded_local_preflight_and_masked_secret(
    tmp_path, monkeypatch,
):
    client, _loop = _client(tmp_path, _sdk_config(tmp_path))
    worker = client.get("/internal/workers/config").json()["workers"][1]
    assert worker["env"]["PI_API_KEY"] == SECRET_MASK
    monkeypatch.setattr(
        "cairn.dispatcher.runtime.startup_healthcheck.default_adapter_argv",
        lambda: ("/usr/bin/node", "/app/adapter.mjs"),
    )
    monkeypatch.setattr(
        "cairn.dispatcher.workers.health.requests.post",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("no provider request")),
    )

    response = client.post("/internal/workers/test", json={"worker": worker})

    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert body["http_status"] is None
    assert body["response_preview"] == "Pi SDK local preflight passed (metadata only)"
    assert "no provider request" in body["command"]
    assert "secret-token" not in response.text


def test_sdk_worker_connectivity_reports_coded_node_preflight_failure(
    tmp_path, monkeypatch,
):
    client, _loop = _client(tmp_path, _sdk_config(tmp_path))
    worker = client.get("/internal/workers/config").json()["workers"][1]

    def unavailable():
        raise PiSdkBridgeError("node_unavailable")

    monkeypatch.setattr(
        "cairn.dispatcher.runtime.startup_healthcheck.default_adapter_argv", unavailable,
    )
    response = client.post("/internal/workers/test", json={"worker": worker})

    assert response.status_code == 200
    assert response.json()["ok"] is False
    assert response.json()["response_preview"] == "Pi SDK preflight failed: node_unavailable"
    assert "secret-token" not in response.text


def test_internal_worker_test_rejects_mixed_sdk_tasks(tmp_path, monkeypatch):
    client, _loop = _client(tmp_path, _sdk_config(tmp_path))
    worker = client.get("/internal/workers/config").json()["workers"][1]
    worker["task_types"] = ["execute", "decide"]
    monkeypatch.setattr(
        "cairn.dispatcher.internal_api._run_single_startup_healthcheck_compat",
        lambda *_args: (_ for _ in ()).throw(AssertionError("probe must not run")),
    )

    response = client.post("/internal/workers/test", json={"worker": worker})

    assert response.status_code == 422
    assert "supports only task_types: execute" in response.text


@pytest.mark.parametrize(
    ("config_factory", "draft_env", "status_code", "message"),
    [
        (
            lambda path: _config([{
                "name": "mock-both", "type": "mock", "task_types": ["decide", "execute"],
                "max_running": 1, "priority": 0, "env": {},
            }]),
            {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "new-secret"},
            403,
            "host-owned",
        ),
        (
            lambda path: _local_mock_config(path),
            {"PI_PROVIDER": "${PI_PROVIDER}", "PI_MODEL": "model", "PI_API_KEY": "new-secret"},
            422,
            "missing Pi SDK env names: PI_PROVIDER",
        ),
        (
            lambda path: _local_mock_config(path, common_env={"PI_BASE_URL": "https://unsupported.invalid"}),
            {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "new-secret"},
            403,
            "host-owned",
        ),
    ],
)
def test_sdk_draft_full_config_validation_precedes_probe(
    tmp_path, monkeypatch, config_factory, draft_env, status_code, message,
):
    client, _loop = _client(tmp_path, config_factory(tmp_path))
    monkeypatch.setattr(
        "cairn.dispatcher.internal_api._run_single_startup_healthcheck_compat",
        lambda *_args: (_ for _ in ()).throw(AssertionError("probe must not run")),
    )
    response = client.post("/internal/workers/test", json={"worker": {
        "name": "pi-draft", "type": "pi", "pi_execute_backend": "sdk",
        "task_types": ["execute"], "max_running": 1, "priority": 0, "env": draft_env,
    }})

    assert response.status_code == status_code
    assert message in response.text
    assert "new-secret" not in response.text


def test_worker_draft_cannot_remove_the_only_decide_capability(tmp_path, monkeypatch):
    client, _loop = _client(tmp_path, _local_mock_config(tmp_path))
    monkeypatch.setattr(
        "cairn.dispatcher.internal_api._run_single_startup_healthcheck_compat",
        lambda *_args: (_ for _ in ()).throw(AssertionError("probe must not run")),
    )
    response = client.post("/internal/workers/test", json={"worker": {
        "name": "mock-both", "type": "mock", "task_types": ["execute"],
        "max_running": 1, "priority": 0, "env": {},
    }})

    assert response.status_code == 422
    assert "at least one worker must support decide" in response.text


def test_worker_test_probes_worker_after_full_common_env_validation(tmp_path, monkeypatch):
    client, _loop = _client(
        tmp_path, _local_mock_config(tmp_path, common_env={"HTTP_PROXY": "http://proxy.test"}),
    )
    seen = {}

    def probe(config, _manager, worker):
        seen["config"] = config
        seen["worker"] = worker
        return StartupHealthcheckResult(worker.name, True, None, 0, "ok", "mock")

    monkeypatch.setattr(
        "cairn.dispatcher.internal_api._run_single_startup_healthcheck_compat", probe,
    )
    worker = client.get("/internal/workers/config").json()["workers"][0]
    response = client.post("/internal/workers/test", json={"worker": worker})

    assert response.status_code == 200
    assert seen["worker"] is next(
        worker for worker in seen["config"].workers if worker.name == "mock-both"
    )
    assert seen["worker"].env["HTTP_PROXY"] == "http://proxy.test"


def test_unsaved_same_name_draft_does_not_change_live_unhealthy_hold(tmp_path, monkeypatch):
    client, loop = _client(tmp_path, _sdk_config(tmp_path))
    loop.worker_unhealthy_until["pi-sdk"] = 123.0
    worker = client.get("/internal/workers/config").json()["workers"][1]
    worker["env"]["PI_MODEL"] = "unsaved-model"

    def unavailable():
        raise PiSdkBridgeError("node_unavailable")

    monkeypatch.setattr(
        "cairn.dispatcher.runtime.startup_healthcheck.default_adapter_argv", unavailable,
    )
    response = client.post("/internal/workers/test", json={"worker": worker})

    assert response.status_code == 403
    assert "host-owned" in response.text
    assert "unsaved-model" not in response.text
    assert loop.worker_unhealthy_until["pi-sdk"] == 123.0


@pytest.mark.parametrize("probe_ok", [True, False])
def test_replaced_same_name_worker_is_not_changed_by_inflight_probe(
    tmp_path, monkeypatch, probe_ok,
):
    client, loop = _client(
        tmp_path, _sdk_config(tmp_path), loop_class=_ProductionApplyLoop,
    )
    if probe_ok:
        loop.worker_unhealthy_until["pi-sdk"] = 123.0
    started = threading.Event()
    release = threading.Event()

    def probe(_config, _manager, worker):
        started.set()
        assert release.wait(5)
        return StartupHealthcheckResult(worker.name, probe_ok, None, 0, "result", "sdk")

    monkeypatch.setattr(
        "cairn.dispatcher.internal_api._run_single_startup_healthcheck_compat", probe,
    )
    worker = client.get("/internal/workers/config").json()["workers"][1]
    outcome = {}

    def request_probe():
        outcome["response"] = client.post("/internal/workers/test", json={"worker": worker})

    thread = threading.Thread(target=request_probe)
    thread.start()
    assert started.wait(5)
    replacement = client.get("/internal/workers/config").json()
    replacement["workers"][1]["priority"] = 10
    update = client.put("/internal/workers/config", json=replacement)
    assert update.status_code == 200, update.text
    assert loop.config.workers[1].priority == 10
    release.set()
    thread.join(5)

    assert not thread.is_alive()
    assert outcome["response"].status_code == 200
    assert outcome["response"].json()["ok"] is probe_ok
    if probe_ok:
        assert loop.worker_unhealthy_until["pi-sdk"] == 123.0
    else:
        assert "pi-sdk" not in loop.worker_unhealthy_until


def test_write_dispatch_config_falls_back_when_bind_mount_replace_is_busy(
    tmp_path, monkeypatch
):
    config = _config(
        [
            {
                "name": "mock-1",
                "type": "mock",
                "enabled": True,
                "task_types": ["bootstrap"],
                "max_running": 1,
                "priority": 0,
                "env": {},
            }
        ]
    )
    path = tmp_path / "dispatch.yaml"
    path.write_text(
        yaml.safe_dump(config.model_dump(mode="json"), sort_keys=False),
        encoding="utf-8",
    )
    loop = _Loop(path, config)

    original_replace = Path.replace

    def busy_replace(self, target):
        if self.name.startswith(".dispatch.yaml.") and self.name.endswith(".tmp"):
            raise OSError(errno.EBUSY, "Device or resource busy")
        return original_replace(self, target)

    monkeypatch.setattr(Path, "replace", busy_replace)

    _write_dispatch_config(loop, config)

    text = path.read_text(encoding="utf-8")
    assert "mock-1" in text
    assert list(tmp_path.glob(".dispatch.yaml.*.tmp")) == []
