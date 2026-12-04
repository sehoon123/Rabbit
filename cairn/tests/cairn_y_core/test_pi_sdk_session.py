from __future__ import annotations

import base64
import copy
from concurrent.futures import Future
from contextlib import suppress
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import sys
import threading
import time
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest
import requests

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.protocol.client import ApiResult, CairnClient, DecisionClaim, ExecuteIdentity
from cairn.dispatcher.runtime import startup_healthcheck
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.cleanup_delivery import CleanupDeliveryStore
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.runtime.runtime_terminal import CleanupAttempt, LegacyCleanupAttempt
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.sessions import pi_sdk
from cairn.dispatcher.sessions.pi_sdk import (
    MAX_FRAME_BYTES,
    InteractiveJsonlProcess,
    PiSdkBridgeError,
    build_child_environment,
    decode_tool_call,
    rabbit_call_id,
    PiSdkRunResult,
    _json_loads_strict,
    run_pi_sdk_execute,
)
from cairn.dispatcher.tasks import execute
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task
from cairn.dispatcher.tools import ExecutionToolContext, ToolDispatcher, ToolRecoveryStore
from cairn.dispatcher.tools.domain import StepRef, ToolResult
from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY
from cairn.server import db
from cairn.server.app import app
from cairn.server.models import TEST_IDENTITY_FIELDS
from conftest import (
    FakeClient, FakeLease, configure_authenticated_test_client, make_config,
    make_execute_identity, make_project, make_step,
)


@pytest.fixture
def server(tmp_path, monkeypatch) -> TestClient:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cairn.db")
    context_root = tmp_path / "context"
    context_root.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context_root))
    headers = configure_authenticated_test_client(monkeypatch)
    with TestClient(app, headers=headers) as client:
        yield client


def _protocol(server: TestClient, monkeypatch) -> CairnClient:
    protocol = CairnClient("http://in-process")

    def request(method, path, json, headers, **kwargs):
        guard = kwargs.get("send_guard")
        if guard is not None:
            guard()
        response = server.request(method, path, json=json, headers=headers)
        data = response.json() if response.headers.get("content-type", "").startswith("application/json") else None
        return ApiResult(response.status_code, data, response.text, response.headers)

    class Session(requests.Session):
        def send(self, request, **_kwargs):
            response = server.get(request.url.removeprefix("http://in-process"))
            response.iter_content = lambda chunk_size: (
                response.content[index:index + chunk_size]
                for index in range(0, len(response.content), chunk_size)
            )
            response.close = lambda: None
            return response

    monkeypatch.setattr(protocol, "_request_json", request)
    monkeypatch.setattr(protocol, "_session", lambda: Session())
    return protocol


def _run_cleanup_scheduler_sweep(
    tmp_path: Path,
    config: DispatchConfig,
    client: CairnClient,
    backend: LocalBackend,
    recovery_store: StepRecoveryStore,
) -> bool:
    scheduler = DispatcherLoop.__new__(DispatcherLoop)
    scheduler.config = config
    scheduler.client = client
    scheduler.container_manager = backend
    scheduler.step_recovery = recovery_store
    scheduler.decision_recovery = DecisionRecoveryStore(tmp_path / "decision-recovery")
    scheduler.cleanup_delivery = CleanupDeliveryStore(tmp_path / "cleanup-delivery")
    scheduler.futures = {}
    return scheduler._reconcile_linux_cleanup()


def _worker() -> WorkerConfig:
    return WorkerConfig.model_validate(
        {
            "name": "pi-sdk",
            "type": "pi",
            "pi_execute_backend": "sdk",
            "task_types": ["execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "PI_PROVIDER": "anthropic",
                "PI_MODEL": "test-model",
                "PI_API_KEY": "sdk-secret-value",
                "CAIRN_INTERNAL_TOKEN": "must-not-cross",
                "DATABASE_URL": "must-not-cross",
                "NODE_OPTIONS": "--require=must-not-cross",
            },
        }
    )


def _custom_worker() -> WorkerConfig:
    payload = _worker().model_dump()
    payload["env"].update({
        "PI_SDK_CUSTOM_PROVIDER": "commandcode-v1",
        "PI_PROVIDER": "rabbit-commandcode",
        "PI_MODEL": "deepseek/deepseek-v4.1-flash",
        "PI_BASE_URL": "https://api.commandcode.ai/provider/v1",
        "PI_PROVIDER_API": "openai-completions",
        "PI_PROVIDER_AUTH_HEADER": "true",
        "PI_PROVIDER_HEADERS_JSON": '{"x-cmd-zdr":"1"}',
        "PI_MODEL_CONTEXT_WINDOW": "1000000",
        "PI_MODEL_MAX_TOKENS": "128000",
    })
    return WorkerConfig.model_validate(payload)


def _fake_sidecar(path: Path, *, digest: str = DEFAULT_TOOL_REGISTRY.sha256, finish: bool = True) -> tuple[str, ...]:
    program = f'''import json, os, sys

def send(value):
    sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\\n")
    sys.stdout.flush()

send({{"v":1,"type":"hello","pi_package":"@earendil-works/pi-coding-agent","pi_version":"1.6.0","registry_sha256":"{digest}"}})
start = json.loads(sys.stdin.readline())
assert start["type"] == "start" and isinstance(start["budget_ms"], int)
assert isinstance(start["prompt"], str) and len(start["prompt"].encode("utf-8")) <= 256 * 1024
assert "bounded Rabbit Execute worker" in start["system_prompt"]
assert "Assistant prose never completes the Step." in start["system_prompt"]
assert "Execute working context" not in start["system_prompt"]
assert "sdk-secret-value" not in json.dumps(start)
assert "CAIRN_INTERNAL_TOKEN" not in os.environ and "DATABASE_URL" not in os.environ and "NODE_OPTIONS" not in os.environ
sys.stderr.write("sdk-secret-value must be suppressed\\n"); sys.stderr.flush()
pi_id = "pi_" + "1" * 64
args = {{"description":"bridge evidence","artifact":{{"content":"{base64.b64encode(b'bridge bytes').decode()}","kind":"tool_output","media_type":"text/plain","redaction":"none"}}}}
send({{"v":1,"type":"event","event":"session_started"}})
send({{"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":pi_id,"name":"publish_observation"}})
send({{"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":pi_id,"name":"publish_observation","arguments":args}})
published = json.loads(sys.stdin.readline())
assert published["status"] == "success" and published["terminate"] is False
fact_id = published["fact"]["fact_id"]
send({{"v":1,"type":"event","event":"tool_execution_end","pi_tool_call_id":pi_id,"name":"publish_observation","is_error":False}})
'''
    if finish:
        program += '''finish_id = "pi_" + "2" * 64
send({"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":finish_id,"name":"finish_step"})
send({"v":1,"type":"tool_call","request_id":2,"pi_tool_call_id":finish_id,"name":"finish_step","arguments":{"outcome_fact_id":fact_id}})
finished = json.loads(sys.stdin.readline())
assert finished["status"] == "success" and finished["terminate"] is True
send({"v":1,"type":"event","event":"tool_execution_end","pi_tool_call_id":finish_id,"name":"finish_step","is_error":False})
send({"v":1,"type":"event","event":"provider_turn","stop_category":"tool_use","usage":{"input":3,"output":5,"cacheRead":7,"cacheWrite":11,"cost":{"total":0.0000011}}})
send({"v":1,"type":"event","event":"provider_turn","stop_category":"stop","usage":{"input":13,"output":17,"cacheRead":19,"cacheWrite":23,"cost":{"total":0.0000022}}})
send({"v":1,"type":"event","event":"agent_end","will_retry":False})
send({"v":1,"type":"event","event":"agent_settled","aborted":False})
send({"v":1,"type":"terminal","outcome":"domain_finished","exit_code":0})
'''
    else:
        program += '''send({"v":1,"type":"event","event":"agent_settled","aborted":False})
send({"v":1,"type":"terminal","outcome":"session_ended","exit_code":0})
'''
    path.write_text(program, encoding="utf-8")
    return (sys.executable, str(path))


def test_execute_sdk_branch_preserves_finish_and_null_unknown_exit(
    monkeypatch, tmp_path,
) -> None:
    payload = make_config().model_dump()
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    project = make_project(steps=[make_step()])
    client = FakeClient(project)
    lease = FakeLease()
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_args, **_kwargs: lease)

    def successful_run(**kwargs):
        kwargs["on_domain_finish"]("f002")
        return PiSdkRunResult(
            agent_settled=False, aborted=False, domain_finished=True,
            outcome_fact_id="f002", usage=None,
            usage_unavailable_reason="provider_usage_not_emitted",
            process=ProcessResult(1, "", "sidecar_failed_after_finish"),
            terminal_outcome=None,
        )

    monkeypatch.setattr(execute, "run_pi_sdk_execute", successful_run)
    outcome = execute.run_execute_task(
        config, client, LocalBackend(config.local), project, "facts: []", project.steps[0],
        config.workers[0], make_execute_identity(), "release-key", "unused-conclude-key",
        TaskCancellation(),
        recovery_store=StepRecoveryStore(tmp_path / "execute-recovery"),
        tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
    )
    assert outcome == "success"
    assert lease.started and lease.stopped
    assert client.concluded == [] and client.released == []
    assert client.runtime_events[0][4] == {
        "outcome": "lost", "exit_code": None,
        "reason": "process_exit_not_observed",
    }


def test_execute_sdk_near_prompt_limit_preserves_task_and_execution_suffix(
    monkeypatch, tmp_path,
) -> None:
    payload = make_config().model_dump()
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    description = "y" * 255_000
    step = make_step().model_copy(update={"description": description})
    project = make_project(steps=[step])
    lease = FakeLease()
    captured: dict[str, str] = {}
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_a, **_k: lease)

    def capture(**kwargs):
        captured["prompt"] = kwargs["prompt"]
        kwargs["on_domain_finish"]("f002")
        return PiSdkRunResult(
            agent_settled=True, aborted=False, domain_finished=True,
            outcome_fact_id="f002", usage=None,
            usage_unavailable_reason="provider_usage_not_emitted",
            process=ProcessResult(0, "", ""), terminal_outcome="domain_finished",
        )

    monkeypatch.setattr(execute, "run_pi_sdk_execute", capture)
    outcome = execute.run_execute_task(
        config, FakeClient(project), LocalBackend(config.local), project, "facts: []",
        step, config.workers[0], make_execute_identity(), "release-key", "conclude-key",
        TaskCancellation(),
        recovery_store=StepRecoveryStore(tmp_path / "prompt-limit-recovery"),
        tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
    )

    assert outcome == "success"
    prompt = captured["prompt"]
    assert len(prompt.encode("utf-8")) <= pi_sdk.PI_SDK_PROMPT_MAX_UTF8_BYTES
    assert prompt.count(description) == 1
    assert "publish_observation" in prompt
    assert "finish_step" in prompt


def test_python_sdk_prompt_limit_matches_node_adapter_byte_limit() -> None:
    adapter = (Path(__file__).parents[2] / "pi-sdk" / "adapter.mjs").read_text(
        encoding="utf-8",
    )
    assert pi_sdk.PI_SDK_PROMPT_MAX_UTF8_BYTES == 256 * 1024
    assert 'boundedString(value.prompt, 1, 256 * 1024, "invalid_prompt")' in adapter


@pytest.mark.parametrize("resource_present", [False, True])
def test_execute_sdk_prompt_replaces_workflow_before_untrusted_graph_and_step_text(
    monkeypatch, tmp_path, resource_present: bool,
) -> None:
    payload = make_config().model_dump()
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    step = make_step().model_copy(
        update={"description": "step literal {observation_workflow}"}
    )
    project = make_project(steps=[step])
    project_root = tmp_path / project.project.id
    project_root.mkdir()
    fixture_bytes = b'{"fixture":"must-not-leak"}'
    if resource_present:
        task_input = project_root / ".rabbit" / "observations" / "task-input.json"
        task_input.parent.mkdir(parents=True)
        task_input.write_bytes(fixture_bytes)
        task_input.chmod(0o600)
    lease = FakeLease()
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_args, **_kwargs: lease)
    prompts: list[str] = []

    def capture_prompt(**kwargs):
        prompts.append(kwargs["prompt"])
        kwargs["on_domain_finish"]("f002")
        return PiSdkRunResult(
            agent_settled=False, aborted=False, domain_finished=True,
            outcome_fact_id="f002", usage=None,
            usage_unavailable_reason="provider_usage_not_emitted",
            process=ProcessResult(1, "", "sidecar_failed_after_finish"),
            terminal_outcome=None,
        )

    monkeypatch.setattr(execute, "run_pi_sdk_execute", capture_prompt)
    graph_yaml = "facts:\n- id: f-token\n  description: fact literal {observation_workflow}"
    outcome = execute.run_execute_task(
        config,
        FakeClient(project),
        LocalBackend(config.local),
        project,
        graph_yaml,
        step,
        config.workers[0],
        make_execute_identity(),
        "release-key",
        "unused-conclude-key",
        TaskCancellation(),
        recovery_store=StepRecoveryStore(tmp_path / "prompt-recovery"),
        tool_recovery_store=ToolRecoveryStore(tmp_path / "prompt-tools.sqlite"),
    )

    assert outcome == "success" and len(prompts) == 1
    assert prompts[0].startswith("# Execute working context\n")
    assert prompts[0].index("# Execute working context") < prompts[0].index("# Project hints")
    assert prompts[0].index("# Project hints") < prompts[0].index("# Full immutable graph snapshot")
    assert prompts[0].count(graph_yaml) == 1
    assert prompts[0].count("{observation_workflow}") == 3
    assert fixture_bytes.decode() not in prompts[0]
    expected_tool = "capture_local_observation" if resource_present else "publish_observation"
    assert f"Call `{expected_tool}`" in prompts[0]


def test_execute_sdk_rejects_symlinked_project_root_before_session(
    monkeypatch, tmp_path,
) -> None:
    payload = make_config().model_dump()
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    project = make_project(steps=[make_step()])
    replacement = tmp_path / "replacement"
    task_input = replacement / ".rabbit" / "observations" / "task-input.json"
    task_input.parent.mkdir(parents=True)
    task_input.write_text('{"signal":"amber"}', encoding="utf-8")
    task_input.chmod(0o600)
    (tmp_path / project.project.id).symlink_to(replacement, target_is_directory=True)
    lease = FakeLease()
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_args, **_kwargs: lease)
    sdk_started = False

    def must_not_start_sdk(**_kwargs):
        nonlocal sdk_started
        sdk_started = True
        raise AssertionError("SDK session must not start for a symlinked project root")

    monkeypatch.setattr(execute, "run_pi_sdk_execute", must_not_start_sdk)
    outcome = execute.run_execute_task(
        config,
        FakeClient(project),
        LocalBackend(config.local),
        project,
        "facts: []",
        project.steps[0],
        config.workers[0],
        make_execute_identity(),
        "release-key",
        "unused-conclude-key",
        TaskCancellation(),
        recovery_store=StepRecoveryStore(tmp_path / "symlink-recovery"),
        tool_recovery_store=ToolRecoveryStore(tmp_path / "symlink-tools.sqlite"),
    )

    assert outcome == "failed"
    assert not sdk_started
    assert lease.started and lease.stopped


def test_runtime_payload_does_not_infer_physical_exit_from_synthetic_returncode() -> None:
    successful_terminal = PiSdkRunResult(
        agent_settled=True, aborted=False, domain_finished=True,
        outcome_fact_id="f002", usage=None, usage_unavailable_reason=None,
        process=ProcessResult(1, "", "", reaped=False),
        terminal_outcome="domain_finished", terminal_validated=True,
        protocol_eof_clean=True,
    )
    failure_terminal = PiSdkRunResult(
        agent_settled=False, aborted=False, domain_finished=False,
        outcome_fact_id=None, usage=None, usage_unavailable_reason=None,
        process=ProcessResult(0, "", "", reaped=False),
        terminal_outcome="model_not_found", terminal_validated=True,
        protocol_eof_clean=True,
    )

    assert successful_terminal.runtime_terminal_payload == {
        "outcome": "lost", "exit_code": None,
        "reason": "process_exit_not_observed",
    }
    assert failure_terminal.runtime_terminal_payload == {
        "outcome": "failed", "exit_code": None, "reason": "model_not_found",
    }


def test_execute_sdk_wrapper_preserves_finish_with_forced_terminal_evidence(
    monkeypatch, tmp_path,
) -> None:
    payload = make_config().model_dump()
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    project = make_project(steps=[make_step()])
    client = FakeClient(project)
    lease = FakeLease()
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_args, **_kwargs: lease)

    def finish_then_deadline(**kwargs):
        kwargs["on_domain_finish"]("f002")
        return PiSdkRunResult(
            agent_settled=False, aborted=False, domain_finished=True,
            outcome_fact_id="f002", usage=None,
            usage_unavailable_reason="provider_usage_not_emitted",
            process=ProcessResult(1, "", "", reaped=True, pipes_drained=True),
            terminal_outcome="deadline_exceeded", terminal_validated=True,
            protocol_eof_clean=True,
        )

    monkeypatch.setattr(execute, "run_pi_sdk_execute", finish_then_deadline)
    outcome = execute.run_execute_task(
        config, client, LocalBackend(config.local), project, "facts: []", project.steps[0],
        config.workers[0], make_execute_identity(), "release-key", "unused-conclude-key",
        TaskCancellation(),
        recovery_store=StepRecoveryStore(tmp_path / "forced-terminal-recovery"),
        tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
    )

    assert outcome == "success"
    assert client.released == []
    assert client.runtime_events[0][4] == {
        "outcome": "failed", "exit_code": 1, "reason": "deadline_exceeded",
    }


def test_call_identity_decode_result_and_environment_are_strict(monkeypatch) -> None:
    pi_id = "pi_" + "a" * 64
    expected = "pi1-" + hashlib.sha256(b"execution\0" + pi_id.encode()).hexdigest()
    assert rabbit_call_id("execution", pi_id) == expected
    call = decode_tool_call(
        "execution", "publish_observation", pi_id,
        {
            "description": "evidence",
            "artifact": {
                "content": base64.b64encode(b"bytes").decode(),
                "kind": "tool_output", "media_type": "text/plain", "redaction": "none",
            },
        },
    )
    assert call.call_id == expected and call.arguments.artifact.content == b"bytes"
    with pytest.raises(PiSdkBridgeError, match="invalid_tool_arguments"):
        decode_tool_call("execution", "finish_step", pi_id, {"outcome_fact_id": "f001", "extra": 1})

    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "ambient-token")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "ambient-cloud")
    monkeypatch.setenv("NODE_OPTIONS", "--inspect")
    child = build_child_environment(_worker())
    assert child["PI_API_KEY"] == "sdk-secret-value"
    assert "CAIRN_INTERNAL_TOKEN" not in child
    assert "AWS_SECRET_ACCESS_KEY" not in child
    assert "NODE_OPTIONS" not in child

    custom_child = build_child_environment(_custom_worker())
    provider = json.loads(custom_child["PI_SDK_PROVIDER_CONFIG_JSON"])
    assert provider == {
        "api": "openai-completions",
        "authHeader": True,
        "baseUrl": "https://api.commandcode.ai/provider/v1",
        "headers": {"x-cmd-zdr": "1"},
        "models": [{
            "contextWindow": 1000000,
            "compat": {
                "maxTokensField": "max_tokens",
                "supportsDeveloperRole": False,
                "supportsReasoningEffort": False,
                "supportsStore": False,
            },
            "cost": {"cacheRead": 0, "cacheWrite": 0, "input": 0, "output": 0},
            "id": "deepseek/deepseek-v4.1-flash",
            "input": ["text"],
            "maxTokens": 128000,
            "name": "deepseek/deepseek-v4.1-flash",
            "reasoning": False,
        }],
        "name": "rabbit-commandcode",
    }
    assert "sdk-secret-value" not in custom_child["PI_SDK_PROVIDER_CONFIG_JSON"]
    assert "PI_BASE_URL" not in custom_child
    assert "PI_PROVIDER_API" not in custom_child

    for malformed in ("https://api.commandcode.ai/provider/v1#", None, 7):
        invalid = _custom_worker()
        invalid.env = {**invalid.env, "PI_BASE_URL": malformed}
        with pytest.raises(PiSdkBridgeError, match="invalid_provider_config") as caught:
            build_child_environment(invalid)
        assert caught.value.runtime_terminal_payload == {
            "outcome": "failed", "exit_code": None, "reason": "invalid_provider_config",
        }

    for updates in (
        {"PI_API_KEY": "secret\x00suffix"},
        {"HOME": "invalid\ud800home"},
    ):
        invalid = _worker()
        invalid.env = {**invalid.env, **updates}
        with pytest.raises(PiSdkBridgeError, match="invalid_provider_config"):
            build_child_environment(invalid)


@pytest.mark.parametrize("metadata,malformed_heartbeat", [
    pytest.param({}, False, id="legacy"),
    pytest.param({
        "test_key": "fixture-ready", "test_question": "Is the fixture ready?",
        "test_method": "Read fixture status", "test_condition_fact_ids": ["origin"],
    }, False, id="test-metadata"),
    pytest.param({
        "test_key": "fixture-ready", "test_question": "Is the fixture ready?",
        "test_condition_fact_ids": [],
    }, False, id="empty-conditions-no-method"),
    pytest.param({}, True, id="null-conditions-on-heartbeat"),
])
def test_execute_claim_heartbeat_and_finish_validate_step_test_metadata(
    server: TestClient, monkeypatch, tmp_path, metadata: dict, malformed_heartbeat: bool,
) -> None:
    responses: list[requests.Response] = []

    class InProcessAdapter(requests.adapters.BaseAdapter):
        def send(self, request, **_kwargs):
            wire = server.request(
                request.method, request.path_url, headers=dict(request.headers),
                content=request.body, follow_redirects=False,
            )
            response = requests.Response()
            response.request = request
            response.url = request.url
            response.status_code = wire.status_code
            response.headers.update(wire.headers)
            if malformed_heartbeat and request.path_url.endswith("/heartbeat"):
                assert wire.status_code == 200, wire.text
                response._content = json.dumps({**wire.json(), "test_condition_fact_ids": None}).encode()
            else:
                response._content = wire.content
            response._content_consumed = True
            responses.append(response)
            return response

        def close(self):
            pass

    protocol = CairnClient("http://in-process.invalid")
    session = protocol._session()
    session.mount("http://", InProcessAdapter())
    monkeypatch.setattr(protocol, "_session", lambda: session)
    try:
        created = server.post(
            "/projects", headers={"Idempotency-Key": "step-response-project"},
            json={"title": "Step response test", "origin": "fixture", "goal": "finish"},
        )
        assert created.status_code == 201, created.text
        project_id = created.json()["project"]["id"]
        decision = protocol.claim_decision(project_id, "planner", "initial", "plan-claim")
        assert decision.ok and isinstance(decision.data, DecisionClaim), decision.text
        applied = protocol.apply_plan(project_id, decision.data.identity, {
            "basis": decision.data.identity.basis(),
            "steps": [{
                "client_key": "check-fixture", "from": ["origin"],
                "description": "Check fixture status", **metadata,
            }],
        }, "apply-plan")
        assert applied.ok, applied.text
        step_id = applied.data.created_steps["check-fixture"]

        worker = _worker()
        claim = protocol.claim_step(project_id, step_id, worker.name, "step-claim")
        assert claim.ok, claim.text
        identity = ExecuteIdentity.from_headers(claim.headers)
        project = protocol.get_project(project_id)
        [step] = project.steps
        assert step.id == step_id

        payload = make_config().model_dump()
        payload["runtime"]["execution"] = "local"
        payload["container"] = None
        payload["local"] = {"workspace_root": str(tmp_path)}
        payload["workers"].append(worker.model_dump())
        config = DispatchConfig.model_validate(payload)
        sidecar_path = tmp_path / "step_response_sidecar.py"
        monkeypatch.setattr(pi_sdk, "default_adapter_argv", lambda: _fake_sidecar(sidecar_path))
        outcome = execute.run_execute_task(
            config, protocol, SimpleNamespace(ensure_running=lambda _project_id: str(tmp_path)),
            project, "facts: []", step, worker, identity, "step-release", "unused-conclude",
            TaskCancellation(), tool_recovery_store=ToolRecoveryStore(tmp_path / "step-tools.sqlite"),
        )

        prefix = f"/projects/{project_id}/steps/{step_id}/"
        step_responses = [r for r in responses if r.request.path_url.startswith(prefix)]
        commands = [r.request.path_url.removeprefix(prefix) for r in step_responses]
        if malformed_heartbeat:
            assert outcome == "failed" and not sidecar_path.exists()
            assert commands == ["claim", "heartbeat", "release"]
            after = protocol.get_project(project_id)
            assert after.steps[0].to is None and [fact.id for fact in after.facts] == ["origin"]
            return
        assert outcome == "success"
        assert commands == ["claim", "heartbeat", "heartbeat", "facts", "finish"]
        _, admission, launch_admission, published, finished = step_responses
        for response in (admission, launch_admission, finished):
            assert response.status_code == 200, response.text
            body = response.json()
            assert {name: body[name] for name in TEST_IDENTITY_FIELDS if name in body} == metadata
        assert finished.json()["to"] == published.json()["id"]
        [terminal_step] = protocol.get_project(project_id).steps
        assert terminal_step.to == published.json()["id"] and terminal_step.concluded_at is not None
    finally:
        protocol.close()


def test_fake_sidecar_commits_one_fact_finishes_and_next_decision_sees_provenance(
    server: TestClient, monkeypatch, tmp_path,
) -> None:
    created = server.post(
        "/projects", headers={"Idempotency-Key": "pi-sdk-project"},
        json={"title": "sdk", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    made_step = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    )
    step_id = made_step.json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "pi-sdk-claim"}, json={"worker": "pi-sdk"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    context = ExecutionToolContext(
        project_id=project_id,
        step_id=step_id,
        identity=identity,
        deadline_monotonic=time.monotonic() + 20,
        max_calls=8,
        max_artifact_bytes=1024 * 1024,
        max_result_bytes=1024 * 1024,
        cancellation=TaskCancellation(),
    )
    recovery_path = tmp_path / "tool-recovery.sqlite"
    dispatcher = ToolDispatcher(protocol, context, ToolRecoveryStore(recovery_path))
    finished: list[str] = []
    result = run_pi_sdk_execute(
        worker=_worker(), prompt="full graph is embedded", cwd=tmp_path,
        dispatcher=dispatcher, cancellation=context.cancellation,
        deadline_monotonic=context.deadline_monotonic,
        on_domain_finish=finished.append,
        adapter_argv=_fake_sidecar(tmp_path / "fake_sidecar.py"),
    )

    assert result.domain_finished and result.agent_settled and not result.aborted
    assert finished == [result.outcome_fact_id]
    assert result.usage == {
        "input": 16, "output": 22, "cacheRead": 26, "cacheWrite": 34,
        "cost": {"total": pytest.approx(0.0000033)},
    }
    assert result.provider_turn_count == result.usage_bearing_turn_count == 2
    assert dict(result.usage_field_counts) == {
        "cacheRead": 2, "cacheWrite": 2, "cost.total": 2, "input": 2, "output": 2,
    }
    assert result.agent_end_count == 1 and result.retry_count == 0
    assert (result.tool_call_count, result.tool_start_count, result.tool_end_count) == (2, 2, 2)
    assert result.emitted_usage_complete and not result.usage_all_attempts_observed
    assert result.cost_microusd_lower_bound == 5
    assert set(result.usage_integral_fields) >= {"input", "output", "cacheRead", "cacheWrite"}
    assert result.process.processes_remaining is None
    assert "sdk-secret-value" not in result.process.stderr
    assert result.process.stderr.startswith("sidecar_stderr_suppressed")

    detail = server.get(f"/projects/{project_id}").json()
    fact = next(item for item in detail["facts"] if item["id"] == result.outcome_fact_id)
    terminal_step = next(item for item in detail["steps"] if item["id"] == step_id)
    assert terminal_step["to"] == fact["id"]
    assert fact["producer_step_id"] == step_id
    assert fact["producer_execution_id"] == identity.execution_id
    assert len(fact["artifact_ids"]) == 1
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_execution_id = ?",
            (project_id, identity.execution_id),
        ).fetchone()[0] == 1
        revisions = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
    assert tuple(revisions)[0] >= 1 and tuple(revisions)[1] >= 2 and tuple(revisions)[2] >= 4

    pi_id = "pi_" + "1" * 64
    original = decode_tool_call(
        identity.execution_id, "publish_observation", pi_id,
        {
            "description": "bridge evidence",
            "artifact": {
                "content": base64.b64encode(b"bridge bytes").decode(),
                "kind": "tool_output", "media_type": "text/plain", "redaction": "none",
            },
        },
    )
    replay = ToolDispatcher(protocol, context, ToolRecoveryStore(recovery_path)).invoke(original)
    assert replay.status == "success" and replay.fact.fact_id == fact["id"]
    changed = dispatcher.invoke(
        decode_tool_call(
            identity.execution_id, "publish_observation", pi_id,
            {
                "description": "changed",
                "artifact": {
                    "content": base64.b64encode(b"changed").decode(),
                    "kind": "tool_output", "media_type": "text/plain", "redaction": "none",
                },
            },
        )
    )
    assert changed.status == "refusal"

    decision = server.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "pi-sdk-successor-decision"},
        json={"worker": "decider", "trigger": "event"},
    )
    assert decision.status_code == 200, decision.text
    decision_identity = decision.headers["X-Rabbit-Execution-Id"]
    snapshot = server.get(
        f"/projects/{project_id}/decisions/{decision_identity}/snapshot",
        headers={
            "X-Rabbit-Execution-Id": decision_identity,
            "X-Rabbit-Project-Epoch": decision.headers["X-Rabbit-Project-Epoch"],
            "X-Rabbit-Generation": decision.headers["X-Rabbit-Generation"],
        },
    )
    assert snapshot.status_code == 200
    snapshot_json = snapshot.json()
    snapshot_fact = next(item for item in snapshot_json["facts"] if item["id"] == fact["id"])
    assert snapshot_fact["producer_execution_id"] == identity.execution_id
    protocol.close()


@pytest.mark.parametrize(
    ("name", "arguments"),
    [
        (
            "publish_observation",
            {
                "description": "must not publish",
                "artifact": {
                    "content": base64.b64encode(b"blocked").decode(),
                    "kind": "tool_output", "media_type": "text/plain", "redaction": "none",
                },
            },
        ),
        ("finish_step", {"outcome_fact_id": "f001"}),
    ],
)
def test_real_api_unpaired_managed_call_has_no_effects(
    server: TestClient, monkeypatch, tmp_path, name: str, arguments: dict[str, object],
) -> None:
    created = server.post(
        "/projects", headers={"Idempotency-Key": f"unpaired-{name}"},
        json={"title": "sdk", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    step_id = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    ).json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": f"unpaired-claim-{name}"}, json={"worker": "pi-sdk"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    managed_sends: list[str] = []
    request = protocol._request_json

    def observe_managed_send(method, path, json, headers, **kwargs):
        managed_sends.append(path)
        return request(method, path, json, headers, **kwargs)

    monkeypatch.setattr(protocol, "_request_json", observe_managed_send)
    context = ExecutionToolContext(
        project_id=project_id, step_id=step_id, identity=identity,
        deadline_monotonic=time.monotonic() + 10, max_calls=8,
        max_artifact_bytes=1024 * 1024, max_result_bytes=1024 * 1024,
        cancellation=TaskCancellation(),
    )
    dispatcher = ToolDispatcher(protocol, context, ToolRecoveryStore(tmp_path / f"{name}.sqlite"))
    body = (
        'send({"v":1,"type":"event","event":"session_started"})\n'
        f'send({json.dumps({"v": 1, "type": "tool_call", "request_id": 1, "pi_tool_call_id": "pi_" + "a" * 64, "name": name, "arguments": arguments})})'
    )

    with pytest.raises(PiSdkBridgeError, match="tool_call_without_start"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=dispatcher, cancellation=context.cancellation,
            deadline_monotonic=context.deadline_monotonic,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / f"unpaired_{name}.py", body),
        )

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE producer_execution_id = ?", (identity.execution_id,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT to_fact_id FROM steps WHERE id = ?", (step_id,),
        ).fetchone()[0] is None
    assert managed_sends == []
    protocol.close()


def _protocol_only_sidecar(path: Path, body: str) -> tuple[str, ...]:
    path.write_text(
        f'''import json, sys, time\ndef send(value):\n sys.stdout.write(json.dumps(value) + "\\n"); sys.stdout.flush()\nsend({{"v":1,"type":"hello","pi_package":"@earendil-works/pi-coding-agent","pi_version":"1.6.0","registry_sha256":"{DEFAULT_TOOL_REGISTRY.sha256}"}})\njson.loads(sys.stdin.readline())\n{body}\n''',
        encoding="utf-8",
    )
    return (sys.executable, str(path))


def test_session_ended_without_finish_is_not_domain_success(tmp_path) -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000098",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )
    class ContextDispatcher:
        context = type("Context", (), {"identity": identity})()
        def invoke(self, _call):
            raise AssertionError("must not invoke")

    result = run_pi_sdk_execute(
        worker=_worker(), prompt="prompt", cwd=tmp_path,
        dispatcher=ContextDispatcher(), cancellation=TaskCancellation(),
        deadline_monotonic=time.monotonic() + 5,
        on_domain_finish=lambda _fact: None,
        adapter_argv=_protocol_only_sidecar(
            tmp_path / "ended.py",
            'send({"v":1,"type":"event","event":"session_started"})\n'
            'send({"v":1,"type":"event","event":"agent_settled","aborted":False})\n'
            'send({"v":1,"type":"terminal","outcome":"session_ended","exit_code":0})',
        ),
    )
    assert result.agent_settled and not result.domain_finished


def test_provider_usage_missing_turn_and_retry_remain_incomplete(tmp_path) -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000096",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )

    class ContextDispatcher:
        context = type("Context", (), {"identity": identity})()

        def invoke(self, _call):
            raise AssertionError("must not invoke")

    body = (
        'send({"v":1,"type":"event","event":"session_started"})\n'
        'send({"v":1,"type":"event","event":"provider_turn","stop_category":"tool_use",'
        '"usage":{"input":1,"output":2,"cacheRead":3,"cost":{"total":0.1}}})\n'
        'send({"v":1,"type":"event","event":"provider_turn","stop_category":"error"})\n'
        'send({"v":1,"type":"event","event":"agent_end","will_retry":True})\n'
        'send({"v":1,"type":"event","event":"agent_end","will_retry":False})\n'
        'send({"v":1,"type":"event","event":"agent_settled","aborted":False})\n'
        'send({"v":1,"type":"terminal","outcome":"session_ended","exit_code":0})'
    )
    result = run_pi_sdk_execute(
        worker=_worker(), prompt="prompt", cwd=tmp_path,
        dispatcher=ContextDispatcher(), cancellation=TaskCancellation(),
        deadline_monotonic=time.monotonic() + 5,
        on_domain_finish=lambda _fact: None,
        adapter_argv=_protocol_only_sidecar(tmp_path / "usage-incomplete.py", body),
    )

    assert result.usage == {
        "input": 1, "output": 2, "cacheRead": 3, "cost": {"total": 0.1},
    }
    assert result.provider_turn_count == 2 and result.usage_bearing_turn_count == 1
    assert dict(result.usage_field_counts)["input"] == 1
    assert "cacheWrite" not in dict(result.usage_field_counts)
    assert result.agent_end_count == 2 and result.retry_count == 1
    assert not result.emitted_usage_complete and not result.usage_all_attempts_observed


def test_fractional_tokens_are_incomplete_but_cost_rounds_each_turn(tmp_path) -> None:
    body = (
        'send({"v":1,"type":"event","event":"session_started"})\n'
        'send({"v":1,"type":"event","event":"provider_turn","stop_category":"tool_use",'
        '"usage":{"input":1.5,"output":2,"cacheRead":3,"cacheWrite":4,'
        '"cost":{"total":0.0000011}}})\n'
        'send({"v":1,"type":"event","event":"provider_turn","stop_category":"stop",'
        '"usage":{"input":1,"output":2,"cacheRead":3,"cacheWrite":4,'
        '"cost":{"total":0.0000022}}})\n'
        'send({"v":1,"type":"event","event":"agent_settled","aborted":False})\n'
        'send({"v":1,"type":"terminal","outcome":"session_ended","exit_code":0})'
    )
    result = run_pi_sdk_execute(
        worker=_worker(), prompt="prompt", cwd=tmp_path,
        dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
        deadline_monotonic=time.monotonic() + 5,
        on_domain_finish=lambda _fact: None,
        adapter_argv=_protocol_only_sidecar(tmp_path / "fractional.py", body),
    )
    assert result.usage is not None and result.usage["input"] == 2.5
    assert "input" not in result.usage_integral_fields
    assert result.cost_microusd_lower_bound == 5
    assert not result.emitted_usage_complete


@pytest.mark.parametrize("bad", [-1, 2**53])
def test_provider_usage_invalid_numbers_are_protocol_failure(tmp_path, bad) -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000095",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )

    class ContextDispatcher:
        context = type("Context", (), {"identity": identity})()

    literal = json.dumps(bad)
    body = (
        'send({"v":1,"type":"event","event":"session_started"})\n'
        f'send({{"v":1,"type":"event","event":"provider_turn","stop_category":"stop",'
        f'"usage":{{"input":{literal}}}}})'
    )
    with pytest.raises(PiSdkBridgeError, match="invalid_usage"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=ContextDispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / f"usage-bad-{bad}.py", body),
        )


def test_eof_oversize_and_cancellation_fail_closed(tmp_path) -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000097",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )
    class ContextDispatcher:
        context = type("Context", (), {"identity": identity})()
        def invoke(self, _call):
            raise AssertionError("must not invoke")

    common = dict(
        worker=_worker(), prompt="prompt", cwd=tmp_path,
        dispatcher=ContextDispatcher(), deadline_monotonic=time.monotonic() + 5,
        on_domain_finish=lambda _fact: None,
    )
    with pytest.raises(PiSdkBridgeError, match="unexpected_eof"):
        run_pi_sdk_execute(
            **common, cancellation=TaskCancellation(),
            adapter_argv=_protocol_only_sidecar(tmp_path / "eof.py", "sys.exit(3)"),
        )

    with pytest.raises(PiSdkBridgeError, match="frame_too_large"):
        run_pi_sdk_execute(
            **common, cancellation=TaskCancellation(),
            adapter_argv=_protocol_only_sidecar(
                tmp_path / "oversize.py",
                f'sys.stdout.buffer.write(b"x" * {MAX_FRAME_BYTES + 1}); sys.stdout.buffer.flush(); time.sleep(2)',
            ),
        )

    with pytest.raises(PiSdkBridgeError, match="cancel_grace_exceeded"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=ContextDispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 0.1,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / "deadline.py", "time.sleep(5)"),
        )

    cancellation = TaskCancellation()
    threading.Timer(0.1, lambda: cancellation.cancel("operator_update")).start()
    with pytest.raises(PiSdkBridgeError, match="cancel"):
        run_pi_sdk_execute(
            **common, cancellation=cancellation,
            adapter_argv=_protocol_only_sidecar(tmp_path / "cancel.py", "time.sleep(5)"),
        )


def test_malformed_hello_and_session_without_finish_fail_closed(
    server: TestClient, monkeypatch, tmp_path,
) -> None:
    # No domain calls are needed to prove handshake closure.
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000099",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )
    class ContextDispatcher:
        context = type("Context", (), {"identity": identity})()
        def invoke(self, _call):
            raise AssertionError("must not invoke")

    with pytest.raises(PiSdkBridgeError, match="hello_mismatch"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=ContextDispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_fake_sidecar(tmp_path / "bad.py", digest="0" * 64),
        )


def _no_tool_dispatcher():
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000096",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Dispatcher:
        context = type("Context", (), {"identity": identity})()

        def invoke(self, _call):
            raise AssertionError("must not invoke")

    return Dispatcher()


@pytest.mark.skipif(sys.platform == "win32", reason="requires POSIX detached process cleanup")
def test_successful_finish_with_live_detached_no_pipe_descendant_keeps_cleanup_unknown(
    server: TestClient, monkeypatch, tmp_path,
) -> None:
    created = server.post(
        "/projects", headers={"Idempotency-Key": "detached-project"},
        json={"title": "sdk", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    made_step = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    )
    step_id = made_step.json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "detached-claim"}, json={"worker": "pi-sdk"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    context = ExecutionToolContext(
        project_id=project_id, step_id=step_id, identity=identity,
        deadline_monotonic=time.monotonic() + 20, max_calls=2,
        max_artifact_bytes=1024 * 1024, max_result_bytes=0,
        cancellation=TaskCancellation(),
    )
    dispatcher = ToolDispatcher(
        protocol, context, ToolRecoveryStore(tmp_path / "detached-recovery.sqlite"),
    )
    descendant_pid = tmp_path / "clean-descendant.pid"
    adapter = _fake_sidecar(tmp_path / "clean-detached.py")
    sidecar = Path(adapter[1])
    sidecar.write_text(
        "import subprocess, sys\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], "
        "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, "
        "start_new_session=True)\n"
        f"open({str(descendant_pid)!r}, 'w', encoding='utf-8').write(str(child.pid))\n"
        + sidecar.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    finished: list[str] = []
    try:
        result = run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=dispatcher, cancellation=context.cancellation,
            deadline_monotonic=context.deadline_monotonic,
            on_domain_finish=finished.append,
            adapter_argv=adapter,
        )
        pid = int(descendant_pid.read_text(encoding="utf-8"))
        os.kill(pid, 0)
        assert result.domain_finished and finished == [result.outcome_fact_id]
        assert result.terminal_outcome == "domain_finished" and result.protocol_eof_clean
        assert result.process.returncode == 0
        assert result.process.reaped and result.process.pipes_drained
        assert result.process.processes_remaining is None
    finally:
        if descendant_pid.exists():
            with suppress(ProcessLookupError):
                os.kill(int(descendant_pid.read_text(encoding="utf-8")), signal.SIGKILL)


@pytest.mark.skipif(sys.platform == "win32", reason="requires POSIX detached process cleanup")
def test_detached_stdin_holder_cannot_block_owner_close_or_root_reap(tmp_path) -> None:
    descendant = tmp_path / "descendant.py"
    descendant.write_text("import time\ntime.sleep(30)\n", encoding="utf-8")
    descendant_pid = tmp_path / "descendant.pid"
    sidecar = tmp_path / "detached_stdin.py"
    sidecar.write_text(
        f'''import json, subprocess, sys
sys.stdout.write(json.dumps({{"v":1,"type":"hello","pi_package":"@earendil-works/pi-coding-agent","pi_version":"1.6.0","registry_sha256":"{DEFAULT_TOOL_REGISTRY.sha256}"}}) + "\\n")
sys.stdout.flush()
child = subprocess.Popen(
    [sys.executable, {str(descendant)!r}], stdin=sys.stdin,
    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
)
open({str(descendant_pid)!r}, "w", encoding="utf-8").write(str(child.pid))
''',
        encoding="utf-8",
    )
    started = time.monotonic()
    try:
        with pytest.raises(PiSdkBridgeError, match="sidecar_write") as failure:
            run_pi_sdk_execute(
                worker=_worker(), prompt="x" * (256 * 1024), cwd=tmp_path,
                dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
                deadline_monotonic=time.monotonic() + 0.2,
                on_domain_finish=lambda _fact: None,
                adapter_argv=(sys.executable, str(sidecar)),
            )
        assert time.monotonic() - started < 4
        assert failure.value.result is not None and failure.value.result.process.reaped
        assert failure.value.result.process.processes_remaining is None
    finally:
        if descendant_pid.exists():
            with suppress(ProcessLookupError):
                os.kill(int(descendant_pid.read_text(encoding="utf-8")), signal.SIGKILL)


def test_process_group_is_never_signalled_after_root_ownership_loss(
    monkeypatch, tmp_path,
) -> None:
    process = InteractiveJsonlProcess((sys.executable, "sidecar.py"), tmp_path, {})

    class Root:
        pid = 12345
        returncode = None
        terminate_calls = 0
        kill_calls = 0

        def terminate(self):
            self.terminate_calls += 1

        def kill(self):
            self.kill_calls += 1

    root = Root()
    process._process = root
    process._process_group = root.pid
    group_signals = []
    monkeypatch.setattr(
        pi_sdk.os, "waitid", lambda *_args: (_ for _ in ()).throw(ChildProcessError()),
        raising=False,
    )
    for name, value in {
        "P_PID": 1, "WEXITED": 2, "WNOHANG": 4, "WNOWAIT": 8,
    }.items():
        monkeypatch.setattr(pi_sdk.os, name, value, raising=False)
    monkeypatch.setattr(pi_sdk.os, "killpg", lambda *args: group_signals.append(args))

    assert process._signal_owned_process(force=True) is False
    assert process._root_ownership == "lost"
    assert process._process_group is None
    assert group_signals == [] and root.kill_calls == 0


def test_safe_request_id_is_rejected_before_dispatch(tmp_path) -> None:
    class Dispatcher:
        context = _no_tool_dispatcher().context
        calls = 0

        def invoke(self, _call):
            self.calls += 1
            raise AssertionError("unsafe request id reached the dispatcher")

    dispatcher = Dispatcher()
    body = '''send({"v":1,"type":"event","event":"session_started"})
send({"v":1,"type":"tool_call","request_id":9007199254740992,"pi_tool_call_id":"pi_" + "1" * 64,"name":"finish_step","arguments":{"outcome_fact_id":"f001"}})'''
    with pytest.raises(PiSdkBridgeError, match="invalid_tool_call"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=dispatcher, cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / "unsafe_request.py", body),
        )
    assert dispatcher.calls == 0


@pytest.mark.parametrize(
    ("body", "code", "expected_calls"),
    [
        (
            'send({"v":1,"type":"event","event":"session_started"})\n'
            'send({"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":"pi_" + "2" * 64,"name":"read_artifact"})\n'
            'send({"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":"pi_" + "2" * 64,"name":"finish_step","arguments":{"outcome_fact_id":"f001"}})',
            "tool_call_name_mismatch", 0,
        ),
        (
            'send({"v":1,"type":"event","event":"session_started"})\n'
            'send({"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":"pi_" + "2" * 64,"name":"finish_step"})\n'
            'call = {"v":1,"type":"tool_call","pi_tool_call_id":"pi_" + "2" * 64,"name":"finish_step","arguments":{"outcome_fact_id":"f001"}}\n'
            'send(dict(call, request_id=1))\n'
            'json.loads(sys.stdin.readline())\n'
            'send(dict(call, request_id=2))',
            "duplicate_tool_request", 1,
        ),
    ],
)
def test_tool_call_requires_exact_unused_active_start(
    tmp_path, body: str, code: str, expected_calls: int,
) -> None:
    class Dispatcher:
        context = _no_tool_dispatcher().context
        calls = 0

        def invoke(self, call):
            self.calls += 1
            return ToolResult(call.call_id, call.name, "refusal", "blocked")

    dispatcher = Dispatcher()
    with pytest.raises(PiSdkBridgeError, match=code):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=dispatcher, cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / f"{code}.py", body),
        )
    assert dispatcher.calls == expected_calls


def test_cancel_grace_expires_while_endless_events_arrive(tmp_path) -> None:
    body = (
        'send({"v":1,"type":"event","event":"session_started"})\n'
        'while True:\n'
        ' send({"v":1,"type":"event","event":"provider_turn","stop_category":"other"})\n'
        ' time.sleep(0.005)'
    )
    cancellation = TaskCancellation()
    threading.Timer(0.1, lambda: cancellation.cancel("operator_update")).start()
    started = time.monotonic()
    with pytest.raises(PiSdkBridgeError, match="cancel_grace_exceeded"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=cancellation,
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / "events.py", body),
        )
    assert time.monotonic() - started < 3


@pytest.mark.parametrize(
    ("body", "code"),
    [
        (
            'send({"v":1,"type":"event","event":"session_started"})\n'
            'send({"v":1,"type":"event","event":"agent_settled","aborted":False})\n'
            'send({"v":1,"type":"terminal","outcome":"session_ended","exit_code":0})\n'
            'send({"v":1,"type":"event","event":"provider_turn","stop_category":"other"})',
            "frame_after_terminal",
        ),
        (
            'send({"v":1,"type":"event","event":"session_started"})\n'
            'send({"v":1,"type":"error","code":"invalid_json"})\n'
            'send({"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":"pi_" + "3" * 64,"name":"finish_step","arguments":{"outcome_fact_id":"f001"}})',
            "frame_after_error",
        ),
        (
            'send({"v":1,"type":"event","event":"session_started"})\n'
            'send({"v":1,"type":"event","event":[]})',
            "invalid_event",
        ),
    ],
)
def test_protocol_rejects_trailing_error_then_tool_and_nonprimitive_event(
    tmp_path, body: str, code: str,
) -> None:
    with pytest.raises(PiSdkBridgeError, match=code):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / f"{code}.py", body),
        )


def test_uncertain_write_stops_before_new_pi_id(tmp_path) -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000095",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Dispatcher:
        context = type("Context", (), {"identity": identity})()
        calls = 0

        def invoke(self, call):
            self.calls += 1
            return ToolResult(
                call.call_id, call.name, "uncertain", "response lost",
                artifact_key="artifact-key", fact_key="fact-key",
            )

    dispatcher = Dispatcher()
    encoded = base64.b64encode(b"same effect").decode()
    body = f'''send({{"v":1,"type":"event","event":"session_started"}})
args = {{"description":"same","artifact":{{"content":"{encoded}","kind":"tool_output","media_type":"text/plain","redaction":"none"}}}}
send({{"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":"pi_" + "4" * 64,"name":"publish_observation"}})
send({{"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":"pi_" + "4" * 64,"name":"publish_observation","arguments":args}})
send({{"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":"pi_" + "5" * 64,"name":"publish_observation"}})
send({{"v":1,"type":"tool_call","request_id":2,"pi_tool_call_id":"pi_" + "5" * 64,"name":"publish_observation","arguments":args}})
time.sleep(2)'''

    with pytest.raises(PiSdkBridgeError, match="managed_write_uncertain"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=dispatcher, cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / "uncertain.py", body),
        )
    assert dispatcher.calls == 1


def test_hello_rejects_bool_protocol_version(tmp_path) -> None:
    sidecar = tmp_path / "bool_version.py"
    sidecar.write_text(
        f'''import json, sys
sys.stdout.write(json.dumps({{"v":True,"type":"hello","pi_package":"@earendil-works/pi-coding-agent","pi_version":"1.6.0","registry_sha256":"{DEFAULT_TOOL_REGISTRY.sha256}"}}) + "\\n")
sys.stdout.flush()
''',
        encoding="utf-8",
    )
    with pytest.raises(PiSdkBridgeError, match="hello_mismatch"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=(sys.executable, str(sidecar)),
        )


def test_fact_commit_with_both_responses_lost_stops_new_pi_id_without_duplicate(
    server: TestClient, monkeypatch, tmp_path,
) -> None:
    created = server.post(
        "/projects", headers={"Idempotency-Key": "uncertain-project"},
        json={"title": "sdk", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    step_id = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    ).json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "uncertain-claim"}, json={"worker": "pi-sdk"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    request = protocol._request_json
    fact_sends = 0

    def commit_then_drop(method, path, json, headers, **kwargs):
        nonlocal fact_sends
        result = request(method, path, json, headers, **kwargs)
        if path.endswith("/facts"):
            fact_sends += 1
            return ApiResult(0, text="response lost", uncertain=True)
        return result

    monkeypatch.setattr(protocol, "_request_json", commit_then_drop)
    context = ExecutionToolContext(
        project_id=project_id, step_id=step_id, identity=identity,
        deadline_monotonic=time.monotonic() + 10, max_calls=8,
        max_artifact_bytes=1024 * 1024, max_result_bytes=1024 * 1024,
        cancellation=TaskCancellation(),
    )
    dispatcher = ToolDispatcher(protocol, context, ToolRecoveryStore(tmp_path / "uncertain.sqlite"))
    encoded = base64.b64encode(b"single effect").decode()
    body = f'''send({{"v":1,"type":"event","event":"session_started"}})
args = {{"description":"single","artifact":{{"content":"{encoded}","kind":"tool_output","media_type":"text/plain","redaction":"none"}}}}
send({{"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":"pi_" + "6" * 64,"name":"publish_observation"}})
send({{"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":"pi_" + "6" * 64,"name":"publish_observation","arguments":args}})
send({{"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":"pi_" + "7" * 64,"name":"publish_observation"}})
send({{"v":1,"type":"tool_call","request_id":2,"pi_tool_call_id":"pi_" + "7" * 64,"name":"publish_observation","arguments":args}})
time.sleep(2)'''

    with pytest.raises(PiSdkBridgeError, match="managed_write_uncertain"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=dispatcher, cancellation=context.cancellation,
            deadline_monotonic=context.deadline_monotonic,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / "commit_drop.py", body),
        )

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_execution_id = ?",
            (project_id, identity.execution_id),
        ).fetchone()[0] == 1
    assert fact_sends == 2  # same idempotency key retry only
    protocol.close()


def test_sdk_shutdown_remains_attached_during_finish(tmp_path, monkeypatch) -> None:
    cancellation = TaskCancellation()
    finish = pi_sdk.InteractiveJsonlProcess.finish

    def cancel_during_finish(process, **kwargs):
        cancellation.cancel("dispatcher_shutdown")
        assert process.cancel_reason == "dispatcher_shutdown"
        return finish(process, **kwargs)

    monkeypatch.setattr(pi_sdk.InteractiveJsonlProcess, "finish", cancel_during_finish)
    with pytest.raises(PiSdkBridgeError, match="unexpected_eof") as failure:
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=cancellation,
            deadline_monotonic=time.monotonic() + 5, on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / "finish.py", "sys.exit(3)"),
        )
    assert failure.value.result.process.cancel_reason == "dispatcher_shutdown"
    assert cancellation._process is None


def test_provider_failure_keeps_terminal_and_process_runtime_evidence(tmp_path) -> None:
    body = (
        'send({"v":1,"type":"event","event":"session_started"})\n'
        'send({"v":1,"type":"error","code":"model_not_found"})\n'
        'send({"v":1,"type":"terminal","outcome":"model_not_found","exit_code":1})\n'
        'sys.exit(1)'
    )
    with pytest.raises(PiSdkBridgeError, match="model_not_found") as failure:
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            adapter_argv=_protocol_only_sidecar(tmp_path / "provider_error.py", body),
        )
    assert failure.value.result is not None
    assert failure.value.result.terminal_validated
    assert failure.value.result.protocol_eof_clean
    assert failure.value.runtime_terminal_payload == {
        "outcome": "failed", "exit_code": 1, "reason": "model_not_found",
    }


def test_python_error_allowlist_covers_adapter_protocol_codes() -> None:
    source = (Path(pi_sdk.__file__).resolve().parents[4] / "pi-sdk" / "adapter.mjs").read_text()
    emitted = set(re.findall(
        r'(?:fail|new ProtocolError)\(\s*["\']([a-z][a-z0-9_]+)', source,
    ))
    emitted.update(re.findall(
        r'exactKeys\([^;]*?["\']([a-z][a-z0-9_]+)["\']\s*\)', source, re.S,
    ))
    emitted.update(re.findall(
        r'boundedString\([^;]*?["\']([a-z][a-z0-9_]+)["\']\s*\)', source, re.S,
    ))
    emitted.discard("utf8")  # Buffer encoding argument crossed by the boundedString source regex.
    emitted.update({
        "duplicate_start", "invalid_content_base64", "output_queue_too_large",
        "teardown_timeout", "total_output_too_large",
    })
    assert emitted <= pi_sdk._ADAPTER_ERROR_CODES


def test_json_limits_return_fixed_host_codes() -> None:
    deep = (b'{"x":' * 70) + b"0" + (b"}" * 70)
    with pytest.raises(PiSdkBridgeError) as depth:
        _json_loads_strict(deep)
    assert depth.value.code == "json_depth_exceeded"
    with pytest.raises(PiSdkBridgeError) as integer:
        _json_loads_strict(b'{"v":999999999999999999999999999999999999}')
    assert integer.value.code == "invalid_json_number"


def _write_valid_adapter_metadata(root: Path) -> None:
    package = root / "node_modules" / pi_sdk.PI_PACKAGE
    package.mkdir(parents=True)
    (package / "package.json").write_text('{"version":"1.6.0"}', encoding="utf-8")
    (root / "package-lock.json").write_text(
        '{"packages":{"node_modules/@earendil-works/pi-coding-agent":{"version":"1.6.0"}}}',
        encoding="utf-8",
    )
    (root / "registry.json").write_text(
        json.dumps({
            "tools": list(DEFAULT_TOOL_REGISTRY.schemas()),
            "sha256": DEFAULT_TOOL_REGISTRY.sha256,
        }),
        encoding="utf-8",
    )
    (root / "adapter.mjs").write_text("", encoding="utf-8")


def _patch_default_adapter_runtime(monkeypatch, node: Path, root: Path) -> None:
    monkeypatch.setattr(pi_sdk.shutil, "which", lambda _name: str(node))
    monkeypatch.setattr(pi_sdk, "_adapter_root", lambda: root)
    monkeypatch.setattr(
        pi_sdk.subprocess, "run",
        lambda *_args, **_kwargs: type("Result", (), {"stdout": "v22.19.0\n"})(),
    )


def test_default_node_argv_resolves_relative_path_before_workspace_launch(
    tmp_path, monkeypatch,
) -> None:
    node = tmp_path / "relative-bin" / "node"
    node.parent.mkdir()
    node.write_text("", encoding="utf-8")
    root = tmp_path / "pi-sdk"
    package = root / "node_modules" / pi_sdk.PI_PACKAGE
    package.mkdir(parents=True)
    (package / "package.json").write_text('{"version":"1.6.0"}', encoding="utf-8")
    (root / "package-lock.json").write_text(
        '{"packages":{"node_modules/@earendil-works/pi-coding-agent":{"version":"1.6.0"}}}',
        encoding="utf-8",
    )
    (root / "registry.json").write_text(
        json.dumps({
            "tools": list(DEFAULT_TOOL_REGISTRY.schemas()),
            "sha256": DEFAULT_TOOL_REGISTRY.sha256,
        }),
        encoding="utf-8",
    )
    (root / "adapter.mjs").write_text("", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(pi_sdk.shutil, "which", lambda _name: "relative-bin/node")
    monkeypatch.setattr(pi_sdk, "_adapter_root", lambda: root)
    monkeypatch.setattr(
        pi_sdk.subprocess, "run",
        lambda *_args, **_kwargs: type("Result", (), {"stdout": "v22.19.0\n"})(),
    )

    argv = pi_sdk.default_adapter_argv()

    assert Path(argv[0]).is_absolute() and argv[0] == str(node.resolve())
    assert Path(argv[1]).is_absolute()


@pytest.mark.parametrize(
    ("relative_path", "content", "code"),
    [
        ("node_modules/@earendil-works/pi-coding-agent/package.json", b'\xffsecret', "pi_package_unavailable"),
        (
            "node_modules/@earendil-works/pi-coding-agent/package.json",
            b'{"version":"1.6.0","version":"shadowed-secret"}',
            "pi_package_unavailable",
        ),
        ("registry.json", b'\xffsecret', "registry_digest_mismatch"),
        (
            "registry.json",
            b'{"sha256":"shadowed-secret","sha256":"shadowed-again","tools":[]}',
            "registry_digest_mismatch",
        ),
    ],
)
def test_default_node_argv_maps_invalid_metadata_to_fixed_codes(
    tmp_path, monkeypatch, relative_path: str, content: bytes, code: str,
) -> None:
    node = tmp_path / "node"
    node.write_text("", encoding="utf-8")
    root = tmp_path / "pi-sdk"
    _write_valid_adapter_metadata(root)
    (root / relative_path).write_bytes(content)
    _patch_default_adapter_runtime(monkeypatch, node, root)

    with pytest.raises(PiSdkBridgeError) as error:
        pi_sdk.default_adapter_argv()

    assert error.value.code == code
    assert "secret" not in str(error.value)
    assert str(root) not in str(error.value)


@pytest.mark.parametrize(
    ("mutation", "code"),
    [
        ("package_nan", "pi_package_unavailable"),
        ("registry_oversized_integer", "registry_digest_mismatch"),
    ],
)
def test_malformed_installed_metadata_is_health_and_execute_safe(
    tmp_path, monkeypatch, mutation: str, code: str,
) -> None:
    node = tmp_path / "node"
    node.write_text("", encoding="utf-8")
    root = tmp_path / "pi-sdk"
    _write_valid_adapter_metadata(root)
    if mutation == "package_nan":
        package = root / "node_modules" / pi_sdk.PI_PACKAGE / "package.json"
        package.write_text('{"version":"1.6.0","unused":NaN}', encoding="utf-8")
    else:
        registry_path = root / "registry.json"
        registry = registry_path.read_text(encoding="utf-8")
        registry_path.write_text(
            registry[:-1] + ', "unused":' + ("9" * 5000) + "}", encoding="utf-8",
        )
    _patch_default_adapter_runtime(monkeypatch, node, root)

    health = startup_healthcheck.run_single_startup_healthcheck(
        make_config(), object(), _worker(),
    )
    assert health.ok is False
    assert health.detail == f"Pi SDK preflight failed: {code}"
    assert str(root) not in health.detail

    with pytest.raises(PiSdkBridgeError) as error:
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact_id: None,
        )
    assert error.value.code == code
    assert "999999" not in str(error.value)
    assert str(root) not in str(error.value)


@pytest.mark.parametrize(
    ("mutation", "code"),
    [
        ("stale_registry", "registry_digest_mismatch"),
        ("missing_registry", "registry_digest_mismatch"),
        ("missing_package", "pi_package_unavailable"),
    ],
)
def test_default_node_argv_checks_metadata_beside_resolved_symlink_target(
    tmp_path, monkeypatch, mutation: str, code: str,
) -> None:
    node = tmp_path / "node"
    node.write_text("", encoding="utf-8")
    linked_root = tmp_path / "linked-pi-sdk"
    actual_root = tmp_path / "actual-pi-sdk"
    _write_valid_adapter_metadata(linked_root)
    _write_valid_adapter_metadata(actual_root)
    (linked_root / "adapter.mjs").unlink()
    (linked_root / "adapter.mjs").symlink_to(actual_root / "adapter.mjs")
    if mutation == "stale_registry":
        (actual_root / "registry.json").write_text('{"sha256":"actual-root-stale"}', encoding="utf-8")
    elif mutation == "missing_registry":
        (actual_root / "registry.json").unlink()
    else:
        (actual_root / "node_modules" / pi_sdk.PI_PACKAGE / "package.json").unlink()
    _patch_default_adapter_runtime(monkeypatch, node, linked_root)

    with pytest.raises(PiSdkBridgeError) as error:
        pi_sdk.default_adapter_argv()

    assert error.value.code == code


def test_default_node_argv_maps_cyclic_adapter_link_to_fixed_code(
    tmp_path, monkeypatch,
) -> None:
    node = tmp_path / "node"
    node.write_text("", encoding="utf-8")
    root = tmp_path / "pi-sdk"
    root.mkdir()
    (root / "adapter.mjs").symlink_to("adapter.mjs")
    _patch_default_adapter_runtime(monkeypatch, node, root)

    with pytest.raises(PiSdkBridgeError) as error:
        pi_sdk.default_adapter_argv()

    assert error.value.code == "pi_package_unavailable"
    assert str(root) not in str(error.value)


def test_default_node_argv_rejects_stale_registry(tmp_path, monkeypatch) -> None:
    node = tmp_path / "node"
    node.write_text("", encoding="utf-8")
    root = tmp_path / "pi-sdk"
    package = root / "node_modules" / pi_sdk.PI_PACKAGE
    package.mkdir(parents=True)
    (package / "package.json").write_text('{"version":"1.6.0"}', encoding="utf-8")
    (root / "package-lock.json").write_text(
        '{"packages":{"node_modules/@earendil-works/pi-coding-agent":{"version":"1.6.0"}}}',
        encoding="utf-8",
    )
    (root / "registry.json").write_text('{"sha256":"stale"}', encoding="utf-8")
    (root / "adapter.mjs").write_text("", encoding="utf-8")
    monkeypatch.setattr(pi_sdk.shutil, "which", lambda _name: str(node))
    monkeypatch.setattr(pi_sdk, "_adapter_root", lambda: root)
    monkeypatch.setattr(
        pi_sdk.subprocess, "run",
        lambda *_args, **_kwargs: type("Result", (), {"stdout": "v22.19.0\n"})(),
    )

    with pytest.raises(PiSdkBridgeError, match="registry_digest_mismatch"):
        pi_sdk.default_adapter_argv()


@pytest.mark.parametrize(
    ("package_json", "lock_json"),
    [
        ("[]", '{"packages":{}}'),
        ('{"version":"1.6.0"}', '{"packages":{"node_modules/@earendil-works/pi-coding-agent":false}}'),
    ],
)
def test_default_node_argv_maps_malformed_package_shapes_to_fixed_code(
    tmp_path, monkeypatch, package_json: str, lock_json: str,
) -> None:
    node = tmp_path / "node"
    node.write_text("", encoding="utf-8")
    root = tmp_path / "pi-sdk"
    package = root / "node_modules" / pi_sdk.PI_PACKAGE
    package.mkdir(parents=True)
    (package / "package.json").write_text(package_json, encoding="utf-8")
    (root / "package-lock.json").write_text(lock_json, encoding="utf-8")
    monkeypatch.setattr(pi_sdk.shutil, "which", lambda _name: str(node))
    monkeypatch.setattr(pi_sdk, "_adapter_root", lambda: root)
    monkeypatch.setattr(
        pi_sdk.subprocess, "run",
        lambda *_args, **_kwargs: type("Result", (), {"stdout": "v22.19.0\n"})(),
    )

    with pytest.raises(PiSdkBridgeError) as error:
        pi_sdk.default_adapter_argv()
    assert error.value.code == "pi_package_unavailable"


@pytest.mark.parametrize("mutation", ["tools", "extra", "scalar_type"])
def test_default_node_argv_rejects_noncanonical_registry_with_valid_digest(
    tmp_path, monkeypatch, mutation: str,
) -> None:
    node = tmp_path / "node"
    node.write_text("", encoding="utf-8")
    root = tmp_path / "pi-sdk"
    package = root / "node_modules" / pi_sdk.PI_PACKAGE
    package.mkdir(parents=True)
    (package / "package.json").write_text('{"version":"1.6.0"}', encoding="utf-8")
    (root / "package-lock.json").write_text(
        '{"packages":{"node_modules/@earendil-works/pi-coding-agent":{"version":"1.6.0"}}}',
        encoding="utf-8",
    )
    registry = {
        "sha256": DEFAULT_TOOL_REGISTRY.sha256,
        "tools": json.loads(json.dumps(list(DEFAULT_TOOL_REGISTRY.schemas()))),
    }
    if mutation == "tools":
        registry["tools"] = []
    elif mutation == "extra":
        registry["unexpected"] = True
    else:
        registry["tools"][0]["input_schema"]["additionalProperties"] = 0
    (root / "registry.json").write_text(json.dumps(registry), encoding="utf-8")
    (root / "adapter.mjs").write_text("", encoding="utf-8")
    monkeypatch.setattr(pi_sdk.shutil, "which", lambda _name: str(node))
    monkeypatch.setattr(pi_sdk, "_adapter_root", lambda: root)
    monkeypatch.setattr(
        pi_sdk.subprocess, "run",
        lambda *_args, **_kwargs: type("Result", (), {"stdout": "v22.19.0\n"})(),
    )

    with pytest.raises(PiSdkBridgeError, match="registry_digest_mismatch"):
        pi_sdk.default_adapter_argv()


@pytest.mark.parametrize("failure", ["conflict", "malformed", "expired"])
def test_execute_sdk_rechecks_claim_at_sidecar_admission(monkeypatch, tmp_path, failure) -> None:
    payload = make_config().model_dump()
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    project = make_project(steps=[make_step()])
    step = project.steps[0]
    worker = config.workers[0]
    identity = make_execute_identity()
    client = FakeClient(project)
    heartbeats = []
    renew = client.step_heartbeat

    def heartbeat(*args):
        assert args == (project.project.id, step.id, worker.name, identity)
        heartbeats.append(args)
        result = renew(*args)
        if len(heartbeats) == 2:
            if failure == "conflict":
                return ApiResult(409)
            if failure == "malformed":
                del result.headers["X-Rabbit-Project-Epoch"]
            else:
                result.headers["X-Rabbit-Lease-Expires-At"] = "2000-01-01T00:00:00Z"
        return result

    monkeypatch.setattr(client, "step_heartbeat", heartbeat)
    monkeypatch.setattr(pi_sdk, "default_adapter_argv", lambda: ("unused-sidecar",))
    monkeypatch.setattr(pi_sdk.subprocess, "Popen", lambda *a, **k: pytest.fail("revoked lease launched"))
    store = StepRecoveryStore(tmp_path / "sdk-admission")

    outcome = execute.run_execute_task(
        config, client, LocalBackend(config.local), project, "facts: []", step,
        worker, identity, "release-key", "commit-key", TaskCancellation(),
        recovery_store=store,
        tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
    )

    assert outcome == "failed"
    assert len(heartbeats) == 2
    assert client.released == [(project.project.id, step.id, worker.name)]
    saved = store.load(project.project.id, step.id)
    assert saved["status"] == "needs_attention" and saved.get("cleanup_observation") is None


def test_confirmed_finish_survives_inflight_heartbeat_409_and_bridge_failure(
    monkeypatch, tmp_path,
) -> None:
    payload = make_config().model_dump()
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    project = make_project(steps=[make_step()])
    client = FakeClient(project)
    lease = FakeLease()
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_args, **_kwargs: lease)

    def finish_then_fail(**kwargs):
        kwargs["on_domain_finish"]("f002")
        lease.failure = ApiResult(409, text="execution already finished")
        raise PiSdkBridgeError("heartbeat_lease_failed")

    monkeypatch.setattr(execute, "run_pi_sdk_execute", finish_then_fail)
    outcome = execute.run_execute_task(
        config, client, LocalBackend(config.local), project, "facts: []", project.steps[0],
        config.workers[0], make_execute_identity(), "release-key", "unused-conclude-key",
        TaskCancellation(),
        recovery_store=StepRecoveryStore(tmp_path / "heartbeat-recovery"),
        tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
    )

    assert outcome == "success"
    assert client.released == []
    assert client.runtime_events[0][4] == {
        "outcome": "failed", "exit_code": None, "reason": "heartbeat_lease_failed",
    }


@pytest.mark.parametrize("loss", ["runtime_terminal", "cleanup_confirmed"])
def test_real_execute_wrapper_checkpoints_finish_and_runtime_event(
    server: TestClient, monkeypatch, tmp_path, loss,
) -> None:
    if loss == "cleanup_confirmed" and not sys.platform.startswith("linux"):
        pytest.skip("native Linux cleanup evidence required")
    created = server.post(
        "/projects", headers={"Idempotency-Key": "wrapper-project"},
        json={"title": "sdk", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    step_id = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    ).json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "wrapper-claim"}, json={"worker": "pi-sdk"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    request = protocol._request_json
    event_sends = []
    finish_sends = []
    cleanup_requests_before_response = []
    recovery: StepRecoveryStore | None = None
    drop = True

    def commit_event_then_drop(method, path, json, headers, **kwargs):
        if method == "POST" and json.get("type") == "cleanup_confirmed":
            assert recovery is not None
            cleanup_requests_before_response.append((
                copy.deepcopy(json), dict(headers),
                copy.deepcopy(recovery.load(project_id, step_id)),
            ))
        result = request(method, path, json, headers, **kwargs)
        if method == "POST" and path.endswith("/finish"):
            finish_sends.append((copy.deepcopy(json), result.status_code))
        if method == "POST" and "/executions/" in path and path.endswith("/events"):
            assert result.ok, result.text
            event_sends.append((
                copy.deepcopy(json), headers["Idempotency-Key"], dict(result.headers),
            ))
            if drop and json["type"] == loss:
                return ApiResult(0, text="response lost", uncertain=True)
        return result

    monkeypatch.setattr(protocol, "_request_json", commit_event_then_drop)
    project = protocol.get_project(project_id)
    step = next(item for item in project.steps if item.id == step_id)
    payload = make_config().model_dump()
    payload["runtime"].update({"execution": "local", "interval": 30})
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path / "workspaces")}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    adapter_path = tmp_path / "wrapper_sidecar.py"
    adapter = _fake_sidecar(adapter_path)
    adapter_path.write_text(
        adapter_path.read_text(encoding="utf-8")
        + 'send({"v":1,"type":"event","event":"provider_turn","stop_category":"other"})\n',
        encoding="utf-8",
    )
    real_run = execute.run_pi_sdk_execute
    launches = []

    def run_sidecar(**kwargs):
        launches.append(adapter)
        return real_run(**kwargs, adapter_argv=adapter)

    monkeypatch.setattr(execute, "run_pi_sdk_execute", run_sidecar)
    recovery = StepRecoveryStore(tmp_path / "step-recovery")
    backend = LocalBackend(config.local)

    outcome = execute.run_execute_task(
        config, protocol, backend, project, "facts: []", step,
        config.workers[0], identity, "wrapper-release", "unused-commit",
        TaskCancellation(), recovery_store=recovery,
        tool_recovery_store=ToolRecoveryStore(tmp_path / "wrapper-tools.sqlite"),
    )

    recovery = StepRecoveryStore(recovery.root)  # Restart from the actual saved request.
    record = recovery.load(project_id, step_id)
    assert outcome == "success"
    assert record is not None and record["sdk_domain_finished"] is True
    terminal_lost = loss == "runtime_terminal"
    terminal_event = copy.deepcopy(record["runtime_event"])
    terminal_key = record["runtime_terminal_key"]
    assert record["status"] == ("runtime_event_pending" if terminal_lost else "done")
    assert record["runtime_terminal_recorded"] is not terminal_lost
    assert record["cleanup_confirmed"] is False
    assert sum(body["type"] == "cleanup_confirmed" for body, _, _ in event_sends) == 0
    terminal_sends = [
        (body, sent_key, headers)
        for body, sent_key, headers in event_sends
        if body["type"] == "runtime_terminal"
    ]
    assert len(terminal_sends) == (2 if terminal_lost else 1)
    assert all((body, sent_key) == (terminal_event, terminal_key) for body, sent_key, _ in terminal_sends)

    restarted_backend = LocalBackend(config.local)
    if terminal_lost:
        drop = False
        assert run_runtime_event_task(
            protocol, project_id, step_id, recovery,
            linux_store=restarted_backend.linux_supervisor_store,
        ) == "delivered"
        sequence_one = recovery.load(project_id, step_id)
        assert sequence_one is not None and sequence_one["status"] == "done"
        assert sequence_one["runtime_terminal_recorded"] is True
        assert sequence_one["cleanup_confirmed"] is False
        assert sum(body["type"] == "cleanup_confirmed" for body, _, _ in event_sends) == 0
        terminal_sends = [
            (body, sent_key, headers)
            for body, sent_key, headers in event_sends
            if body["type"] == "runtime_terminal"
        ]
        assert len(terminal_sends) == 3
        assert all((body, sent_key) == (terminal_event, terminal_key)
                   for body, sent_key, _ in terminal_sends)
        assert terminal_sends[-1][2]["x-rabbit-receipt-replayed"].lower() == "true"

    linux = sys.platform.startswith("linux")
    if linux:
        # Sweep 1 freezes/imports the helper proof. It must not POST from the
        # same inventory scan that changed the canonical checkpoint.
        assert _run_cleanup_scheduler_sweep(
            tmp_path, config, protocol, restarted_backend, recovery,
        ) is True
        after_first_sweep = recovery.load(project_id, step_id)
        assert after_first_sweep is not None
        assert after_first_sweep["status"] == "cleanup_event_pending"
        assert after_first_sweep["cleanup_confirmed"] is False
        cleanup_event = copy.deepcopy(after_first_sweep["cleanup_event"])
        cleanup_key = after_first_sweep["cleanup_event_key"]
        cleanup_sends = [
            (body, sent_key, headers)
            for body, sent_key, headers in event_sends
            if body["type"] == "cleanup_confirmed"
        ]
        assert cleanup_sends == []
        assert cleanup_requests_before_response == []

        # Sweep 2 uses a later complete scan and sends exactly the frozen seq-2 body.
        assert _run_cleanup_scheduler_sweep(
            tmp_path, config, protocol, restarted_backend, recovery,
        ) is True
        cleanup_sends = [
            (body, sent_key, headers)
            for body, sent_key, headers in event_sends
            if body["type"] == "cleanup_confirmed"
        ]
        assert len(cleanup_sends) == 1
        assert (cleanup_sends[0][0], cleanup_sends[0][1]) == (cleanup_event, cleanup_key)
        sent_body, sent_headers, pending_before_response = cleanup_requests_before_response[0]
        assert sent_body == cleanup_event
        assert sent_headers["Idempotency-Key"] == cleanup_key
        assert sent_headers["X-Rabbit-Execution-Id"] == identity.execution_id
        assert sent_headers["X-Rabbit-Project-Epoch"] == str(identity.project_epoch)
        assert sent_headers["X-Rabbit-Generation"] == str(identity.generation)
        assert pending_before_response["status"] == "cleanup_event_pending"
        assert pending_before_response["cleanup_event"] == cleanup_event
        assert pending_before_response["cleanup_event_key"] == cleanup_key
        assert pending_before_response["cleanup_confirmed"] is False

        if loss == "cleanup_confirmed":
            recovery = StepRecoveryStore(recovery.root)
            response_lost = recovery.load(project_id, step_id)
            assert response_lost is not None
            assert response_lost["status"] == "cleanup_event_pending"
            assert response_lost["cleanup_confirmed"] is False
            retry_deadline = response_lost["retry_after"]
            assert retry_deadline > time.time()
            drop = False
            # A sweep before the persisted deadline cannot resend.
            assert _run_cleanup_scheduler_sweep(
                tmp_path, config, protocol, restarted_backend, recovery,
            ) is True
            assert len(cleanup_requests_before_response) == 1
            # Advance beyond the exact persisted deadline before retrying.
            monkeypatch.setattr(time, "time", lambda: retry_deadline + 0.01)
            assert _run_cleanup_scheduler_sweep(
                tmp_path, config, protocol, restarted_backend, recovery,
            ) is True
            cleanup_sends = [
                (body, sent_key, headers)
                for body, sent_key, headers in event_sends
                if body["type"] == "cleanup_confirmed"
            ]
            assert len(cleanup_sends) == 2
            assert cleanup_sends[-1][2]["x-rabbit-receipt-replayed"].lower() == "true"
            assert len(cleanup_requests_before_response) == 2
            first_body, first_headers, first_pending = cleanup_requests_before_response[0]
            second_body, second_headers, second_pending = cleanup_requests_before_response[1]
            assert second_body == first_body == cleanup_event
            assert second_headers["Idempotency-Key"] == first_headers["Idempotency-Key"] == cleanup_key
            for header, expected in (
                ("X-Rabbit-Execution-Id", identity.execution_id),
                ("X-Rabbit-Project-Epoch", str(identity.project_epoch)),
                ("X-Rabbit-Generation", str(identity.generation)),
            ):
                assert second_headers[header] == first_headers[header] == expected
            for pending in (first_pending, second_pending):
                assert pending["status"] == "cleanup_event_pending"
                assert pending["cleanup_event"] == cleanup_event
                assert pending["cleanup_event_key"] == cleanup_key
                assert pending["execution_id"] == identity.execution_id
                assert pending["project_epoch"] == identity.project_epoch
                assert pending["generation"] == identity.generation
                assert pending["cleanup_confirmed"] is False

        replayed = recovery.load(project_id, step_id)
        assert replayed is not None and replayed["status"] == "done"
        assert replayed["cleanup_confirmed"] is True
        assert all((body, sent_key) == (cleanup_event, cleanup_key)
                   for body, sent_key, _ in cleanup_sends)
        cleanup_request_count = len(cleanup_sends)
        assert _run_cleanup_scheduler_sweep(
            tmp_path, config, protocol, restarted_backend, recovery,
        ) is True
        assert sum(body["type"] == "cleanup_confirmed" for body, _, _ in event_sends) \
            == cleanup_request_count
    else:
        replayed = recovery.load(project_id, step_id)
        assert replayed is not None and replayed["status"] == "done"
        assert replayed["cleanup_confirmed"] is False

    assert replayed["runtime_terminal_recorded"] is True
    assert len(launches) == len(finish_sends) == 1
    with db.get_conn() as conn:
        events = conn.execute(
            "SELECT type,payload_json FROM events WHERE project_id = ? "
            "AND type IN ('runtime_terminal', 'cleanup_confirmed') ORDER BY event_seq",
            (project_id,),
        ).fetchall()
        execution = conn.execute(
            "SELECT status, cleanup_confirmed FROM executions WHERE execution_id = ?",
            (identity.execution_id,),
        ).fetchone()
    assert [row["type"] for row in events] == ["runtime_terminal"] + (["cleanup_confirmed"] if linux else [])
    payload = json.loads(events[0]["payload_json"])["payload"]
    assert payload["outcome"] == "failed"
    assert payload["reason"] == "frame_after_terminal"
    assert payload["exit_code"] is not None
    assert tuple(execution) == ("succeeded", int(linux))
    protocol.close()


@pytest.mark.parametrize("project_status", ["stopped", "completed"])
def test_finish_marker_cut_recovers_only_one_lost_runtime_event(
    server: TestClient, monkeypatch, tmp_path, project_status: str,
) -> None:
    created = server.post(
        "/projects", headers={"Idempotency-Key": f"marker-cut-{project_status}"},
        json={"title": "sdk", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    step_id = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    ).json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": f"marker-cut-claim-{project_status}"},
        json={"worker": "pi-sdk"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    project = protocol.get_project(project_id)
    step = next(item for item in project.steps if item.id == step_id)
    payload = make_config().model_dump()
    payload["runtime"].update({"execution": "local", "interval": 30})
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path / "workspaces")}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    recovery = StepRecoveryStore(tmp_path / "marker-recovery")
    real_run = execute.run_pi_sdk_execute

    class InjectedCut(BaseException):
        pass

    def finish_then_cut(**kwargs):
        real_run(
            **kwargs,
            adapter_argv=_fake_sidecar(tmp_path / f"marker_{project_status}.py"),
        )
        raise InjectedCut("after durable finish marker")

    monkeypatch.setattr(execute, "run_pi_sdk_execute", finish_then_cut)
    with pytest.raises(InjectedCut):
        execute.run_execute_task(
            config, protocol, LocalBackend(config.local), project, "facts: []", step,
            config.workers[0], identity, "marker-release", "unused-commit",
            TaskCancellation(), recovery_store=recovery,
            tool_recovery_store=ToolRecoveryStore(tmp_path / "marker-tools.sqlite"),
        )

    marker = recovery.load(project_id, step_id)
    assert recovery.sdk_finish_marker(marker)
    assert marker is not None
    fact_id = marker["sdk_outcome_fact_id"]
    with db.get_conn() as conn:
        before = {
            "artifacts": conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            "facts": conn.execute(
                "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            "finished": conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.finished'",
                (project_id,),
            ).fetchone()[0],
        }
        conn.execute(
            "UPDATE projects SET status = ? WHERE id = ?", (project_status, project_id),
        )

    request = protocol._request_json
    runtime_event_sends = 0
    event_requests: list[tuple[dict, str]] = []
    post_cut_mutations: list[str] = []

    def commit_event_then_drop(method, path, json, headers, **kwargs):
        nonlocal runtime_event_sends
        result = request(method, path, json, headers, **kwargs)
        if method != "GET":
            post_cut_mutations.append(path)
        if "/executions/" in path and path.endswith("/events"):
            runtime_event_sends += 1
            event_requests.append((json, headers["Idempotency-Key"]))
            if runtime_event_sends <= 2:
                return ApiResult(0, text="response lost", uncertain=True)
        return result

    monkeypatch.setattr(protocol, "_request_json", commit_event_then_drop)

    class CaptureExecutor:
        def __init__(self):
            self.calls: list[tuple[tuple, dict]] = []

        def submit(self, *args, **kwargs):
            self.calls.append((args, kwargs))
            return Future()

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = config
    loop.client = protocol
    loop.step_recovery = recovery
    loop.executor = CaptureExecutor()
    loop.futures = {}
    loop.runtime_project_ids = set()
    loop._log_state = {}
    loop._scheduling_views = {}
    summary = next(item for item in protocol.list_projects() if item.id == project_id)
    admitted_record, admitted_digest = recovery.load_with_digest(project_id, step_id)
    assert admitted_record is not None and admitted_digest is not None

    assert loop._try_dispatch_runtime_event(summary)
    args, kwargs = loop.executor.calls[0]
    assert args[0] is run_runtime_event_task
    assert args[5].project.status == project_status
    assert kwargs == {
        "expected_digest": admitted_digest,
        "admitted_due_at": admitted_record.get("retry_after", 0),
    }
    assert loop._try_dispatch_runtime_event(summary) is False
    assert args[0](*args[1:], **kwargs) == "pending"
    pending = recovery.load(project_id, step_id)
    assert pending is not None and pending["status"] == "runtime_event_pending"
    assert pending["runtime_event"]["payload"] == {
        "outcome": "lost",
        "exit_code": None,
        "reason": "runtime_observation_lost_after_confirmed_sdk_finish",
    }
    stable_key = pending["runtime_terminal_key"]
    pending["retry_after"] = 0
    recovery.save(pending)

    assert run_runtime_event_task(protocol, project_id, step_id, recovery) == "delivered"
    final = recovery.load(project_id, step_id)
    assert final is not None and final["status"] == "done"
    assert final["runtime_terminal_recorded"] is True
    assert final["runtime_terminal_key"] == stable_key
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == before["artifacts"] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == before["facts"] == 2
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.finished'",
            (project_id,),
        ).fetchone()[0] == before["finished"] == 1
        events = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND type = 'runtime_terminal'",
            (project_id,),
        ).fetchall()
        step_row = conn.execute(
            "SELECT to_fact_id FROM steps WHERE id = ?", (step_id,),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, cleanup_confirmed FROM executions WHERE execution_id = ?",
            (identity.execution_id,),
        ).fetchone()
    assert len(events) == 1
    assert json.loads(events[0]["payload_json"])["payload"] == pending["runtime_event"]["payload"]
    assert step_row["to_fact_id"] == fact_id
    assert tuple(execution) == ("succeeded", 0)
    assert runtime_event_sends == 3
    assert event_requests == [event_requests[0]] * 3
    assert event_requests[0][0] == pending["runtime_event"]
    assert event_requests[0][1] == stable_key
    assert post_cut_mutations == [
        f"/projects/{project_id}/executions/{identity.execution_id}/events",
    ] * 3
    protocol.close()


@pytest.mark.parametrize("reply", ["lost", "unknown-step-field"])
def test_unconfirmed_finish_response_preserves_domain_authority(
    server: TestClient, monkeypatch, tmp_path, reply: str,
) -> None:
    created = server.post(
        "/projects", headers={"Idempotency-Key": "finish-drop-project"},
        json={"title": "sdk", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    step_id = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    ).json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "finish-drop-claim"}, json={"worker": "pi-sdk"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    request = protocol._request_json
    finish_sends = []

    def unconfirmed_finish_response(method, path, json, headers, **kwargs):
        result = request(method, path, json, headers, **kwargs)
        if path.endswith("/finish"):
            finish_sends.append((headers["Idempotency-Key"], result.status_code))
            if reply == "lost":
                return ApiResult(0, text="response lost", uncertain=True)
            result.data = {**result.data, "unknown_step_field": "unexpected"}
        return result

    monkeypatch.setattr(protocol, "_request_json", unconfirmed_finish_response)
    project = protocol.get_project(project_id)
    step = next(item for item in project.steps if item.id == step_id)
    payload = make_config().model_dump()
    payload["runtime"].update({"execution": "local", "interval": 30})
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path / "workspaces")}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"].append({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {},
    })
    config = DispatchConfig.model_validate(payload)
    adapter = _fake_sidecar(tmp_path / "finish_drop_sidecar.py")
    real_run = execute.run_pi_sdk_execute
    monkeypatch.setattr(
        execute, "run_pi_sdk_execute",
        lambda **kwargs: real_run(**kwargs, adapter_argv=adapter),
    )

    outcome = execute.run_execute_task(
        config, protocol, LocalBackend(config.local), project, "facts: []", step,
        config.workers[0], identity, "finish-drop-release", "unused-commit",
        TaskCancellation(),
        recovery_store=StepRecoveryStore(tmp_path / "finish-drop-recovery"),
        tool_recovery_store=ToolRecoveryStore(tmp_path / "finish-drop-tools.sqlite"),
    )

    detail = server.get(f"/projects/{project_id}").json()
    finished_step = next(item for item in detail["steps"] if item["id"] == step_id)
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (identity.execution_id,),
        ).fetchone()
        facts = conn.execute(
            "SELECT COUNT(*) FROM facts WHERE producer_execution_id = ?", (identity.execution_id,),
        ).fetchone()[0]
    assert outcome == "failed"
    [first, replay] = finish_sends
    assert replay == first and first[1] == 200
    assert tuple(execution) == ("succeeded",)
    assert finished_step["to"] is not None
    assert facts == 1
    protocol.close()


def test_post_finish_forced_terminal_is_valid_and_keeps_failure_evidence(tmp_path) -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000093",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Dispatcher:
        context = type("Context", (), {"identity": identity})()

        def invoke(self, call):
            return ToolResult(
                call.call_id, call.name, "success", "finished",
                step=StepRef("s001", "f001", "finish-key"), step_key="finish-key",
            )

    body = '''send({"v":1,"type":"event","event":"session_started"})
pi_id = "pi_" + "d" * 64
send({"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":pi_id,"name":"finish_step"})
send({"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":pi_id,"name":"finish_step","arguments":{"outcome_fact_id":"f001"}})
json.loads(sys.stdin.readline())
send({"v":1,"type":"event","event":"tool_execution_end","pi_tool_call_id":pi_id,"name":"finish_step","is_error":False})
send({"v":1,"type":"terminal","outcome":"deadline_exceeded","exit_code":1})
sys.exit(1)'''

    result = run_pi_sdk_execute(
        worker=_worker(), prompt="prompt", cwd=tmp_path,
        dispatcher=Dispatcher(), cancellation=TaskCancellation(),
        deadline_monotonic=time.monotonic() + 5,
        on_domain_finish=lambda _fact: None,
        adapter_argv=_protocol_only_sidecar(tmp_path / "post_finish_deadline.py", body),
    )

    assert result.domain_finished and result.terminal_outcome == "deadline_exceeded"
    assert result.protocol_eof_clean and result.host_error_code is None
    assert result.runtime_terminal_payload == {
        "outcome": "failed", "exit_code": 1, "reason": "deadline_exceeded",
    }


def test_post_finish_tool_frame_is_rejected_by_python_authority(tmp_path) -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000094",
        project_epoch=0, generation=1, lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Dispatcher:
        context = type("Context", (), {"identity": identity})()
        calls = 0

        def invoke(self, call):
            self.calls += 1
            return ToolResult(
                call.call_id, call.name, "success", "finished",
                step=StepRef("s001", "f001", "finish-key"), step_key="finish-key",
            )

    dispatcher = Dispatcher()
    body = '''send({"v":1,"type":"event","event":"session_started"})
send({"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":"pi_" + "8" * 64,"name":"finish_step"})
send({"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":"pi_" + "8" * 64,"name":"finish_step","arguments":{"outcome_fact_id":"f001"}})
send({"v":1,"type":"tool_call","request_id":2,"pi_tool_call_id":"pi_" + "9" * 64,"name":"read_artifact","arguments":{"artifact_id":"art_" + "1" * 32}})
time.sleep(2)'''
    finished = []

    result = run_pi_sdk_execute(
        worker=_worker(), prompt="prompt", cwd=tmp_path,
        dispatcher=dispatcher, cancellation=TaskCancellation(),
        deadline_monotonic=time.monotonic() + 5,
        on_domain_finish=finished.append,
        adapter_argv=_protocol_only_sidecar(tmp_path / "post_finish.py", body),
    )

    assert result.domain_finished and finished == ["f001"]
    assert dispatcher.calls == 1
    assert result.process.returncode != 0
    assert result.host_error_code == "tool_call_after_authority_closed"
    assert result.runtime_terminal_payload == {
        "outcome": "failed",
        "exit_code": result.process.returncode,
        "reason": "tool_call_after_authority_closed",
    }


def test_public_sdk_rejects_invalid_cleanup_token_before_process_construction(
    monkeypatch, tmp_path: Path,
) -> None:
    constructed = False

    def forbidden_process(*_args, **_kwargs):
        nonlocal constructed
        constructed = True
        raise AssertionError("process construction must not occur")

    monkeypatch.setattr(pi_sdk, "InteractiveJsonlProcess", forbidden_process)
    with pytest.raises(PiSdkBridgeError, match="^invalid_cleanup_attempt$"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            on_process_launch=lambda: object(),
            adapter_argv=(sys.executable, "unused-sidecar.py"),
        )
    assert constructed is False


def test_public_sdk_rejects_invalid_supervisor_store_before_process_construction(
    monkeypatch, tmp_path: Path,
) -> None:
    constructed = False

    def forbidden_process(*_args, **_kwargs):
        nonlocal constructed
        constructed = True
        raise AssertionError("process construction must not occur")

    monkeypatch.setattr(pi_sdk.sys, "platform", "linux")
    monkeypatch.setattr(pi_sdk, "InteractiveJsonlProcess", forbidden_process)
    with pytest.raises(PiSdkBridgeError, match="^invalid_linux_supervisor_store$"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            on_process_launch=lambda: CleanupAttempt("1" * 32, "2" * 64, None),
            adapter_argv=(sys.executable, "unused-sidecar.py"),
            linux_supervisor_store=object(),
        )
    assert constructed is False


@pytest.mark.parametrize(
    ("store", "error"),
    [
        (object(), "invalid_linux_supervisor_store"),
        (type("StructuralStore", (), {"spec": lambda *_args: None, "launch": lambda *_args: None})(),
         "incomplete_linux_supervision"),
    ],
)
def test_public_sdk_legacy_accounting_rejects_any_supplied_linux_store(
    monkeypatch, tmp_path: Path, store, error: str,
) -> None:
    constructed = False

    def forbidden_process(*_args, **_kwargs):
        nonlocal constructed
        constructed = True
        raise AssertionError("process construction must not occur")

    monkeypatch.setattr(pi_sdk.sys, "platform", "linux")
    monkeypatch.setattr(pi_sdk, "InteractiveJsonlProcess", forbidden_process)
    with pytest.raises(PiSdkBridgeError, match=f"^{error}$"):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            on_process_launch=lambda: LegacyCleanupAttempt({}, 1),
            adapter_argv=(sys.executable, "unused-sidecar.py"),
            linux_supervisor_store=store,
        )
    assert constructed is False


def test_public_sdk_legacy_accounting_without_store_remains_standalone(
    monkeypatch, tmp_path: Path,
) -> None:
    captured: dict[str, object] = {}

    class ConstructionObserved(Exception):
        pass

    def capture_process(*_args, **kwargs):
        captured.update(kwargs)
        raise ConstructionObserved

    monkeypatch.setattr(pi_sdk.sys, "platform", "linux")
    monkeypatch.setattr(pi_sdk, "InteractiveJsonlProcess", capture_process)
    with pytest.raises(ConstructionObserved):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            on_process_launch=lambda: LegacyCleanupAttempt({}, 1),
            adapter_argv=(sys.executable, "unused-sidecar.py"),
        )
    assert captured["cleanup_attempt"] is None
    assert captured["linux_supervisor_store"] is None


def test_public_sdk_valid_v2_attempt_and_store_reach_process_construction(
    monkeypatch, tmp_path: Path,
) -> None:
    captured: dict[str, object] = {}
    attempt = CleanupAttempt("1" * 32, "2" * 64, None)

    class Store:
        spec = staticmethod(lambda *_args: None)
        launch = staticmethod(lambda *_args, **_kwargs: None)

    class ConstructionObserved(Exception):
        pass

    def capture_process(*_args, **kwargs):
        captured.update(kwargs)
        raise ConstructionObserved

    store = Store()
    monkeypatch.setattr(pi_sdk.sys, "platform", "linux")
    monkeypatch.setattr(pi_sdk, "InteractiveJsonlProcess", capture_process)
    with pytest.raises(ConstructionObserved):
        run_pi_sdk_execute(
            worker=_worker(), prompt="prompt", cwd=tmp_path,
            dispatcher=_no_tool_dispatcher(), cancellation=TaskCancellation(),
            deadline_monotonic=time.monotonic() + 5,
            on_domain_finish=lambda _fact: None,
            on_process_launch=lambda: attempt,
            adapter_argv=(sys.executable, "unused-sidecar.py"),
            linux_supervisor_store=store,
        )
    assert captured["cleanup_attempt"] is attempt
    assert captured["linux_supervisor_store"] is store


def test_final_process_local_cancel_veto_linearizes_before_start_release(
    monkeypatch, tmp_path: Path,
) -> None:
    class Rejected:
        state = "prelaunch_rejected"

    class Handle:
        released = False

        def release_start(self):
            self.released = True

        def reject_before_start(self, _timeout):
            return Rejected()

    handle = Handle()

    class Store:
        @staticmethod
        def spec(*_args):
            return object()

        @staticmethod
        def launch(*_args, **_kwargs):
            return handle

    monkeypatch.setattr(pi_sdk.sys, "platform", "linux")
    process = InteractiveJsonlProcess(
        (sys.executable, "sidecar.py"), tmp_path, {},
        cleanup_attempt=CleanupAttempt("1" * 32, "2" * 64, None),
        linux_supervisor_store=Store(),
    )

    def cancel_after_final_admission() -> bool:
        process.cancel("operator_update")
        return True

    with pytest.raises(PiSdkBridgeError, match="sidecar_spawn_failed"):
        process.start(cancel_after_final_admission)
    assert handle.released is False
