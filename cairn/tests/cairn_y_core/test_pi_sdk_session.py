from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import sys
import threading
import time

from fastapi.testclient import TestClient
import pytest
import requests

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.sessions.pi_sdk import (
    MAX_FRAME_BYTES,
    PiSdkBridgeError,
    build_child_environment,
    decode_tool_call,
    rabbit_call_id,
    PiSdkRunResult,
    run_pi_sdk_execute,
)
from cairn.dispatcher.tasks import execute
from cairn.dispatcher.tools import ExecutionToolContext, ToolDispatcher, ToolRecoveryStore
from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY
from cairn.server import db
from cairn.server.app import app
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


def _fake_sidecar(path: Path, *, digest: str = DEFAULT_TOOL_REGISTRY.sha256, finish: bool = True) -> tuple[str, ...]:
    program = f'''import json, os, sys

def send(value):
    sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\\n")
    sys.stdout.flush()

send({{"v":1,"type":"hello","pi_package":"@earendil-works/pi-coding-agent","pi_version":"1.6.0","registry_sha256":"{digest}"}})
start = json.loads(sys.stdin.readline())
assert start["type"] == "start" and isinstance(start["budget_ms"], int)
assert "sdk-secret-value" not in json.dumps(start)
assert "CAIRN_INTERNAL_TOKEN" not in os.environ and "DATABASE_URL" not in os.environ and "NODE_OPTIONS" not in os.environ
sys.stderr.write("sdk-secret-value must be suppressed\\n"); sys.stderr.flush()
pi_id = "pi_" + "1" * 64
args = {{"description":"bridge evidence","artifact":{{"content":"{base64.b64encode(b'bridge bytes').decode()}","kind":"tool_output","media_type":"text/plain","redaction":"none"}}}}
send({{"v":1,"type":"event","event":"session_started"}})
send({{"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":pi_id,"name":"publish_observation","arguments":args}})
published = json.loads(sys.stdin.readline())
assert published["status"] == "success" and published["terminate"] is False
fact_id = published["fact"]["fact_id"]
# Simulate loss of the first result at the session boundary and replay the stable Pi call.
send({{"v":1,"type":"tool_call","request_id":2,"pi_tool_call_id":pi_id,"name":"publish_observation","arguments":args}})
replayed = json.loads(sys.stdin.readline())
assert replayed["status"] == "success" and replayed["fact"]["fact_id"] == fact_id
'''
    if finish:
        program += '''send({"v":1,"type":"tool_call","request_id":3,"pi_tool_call_id":"pi_" + "2" * 64,"name":"finish_step","arguments":{"outcome_fact_id":fact_id}})
finished = json.loads(sys.stdin.readline())
assert finished["status"] == "success" and finished["terminate"] is True
send({"v":1,"type":"event","event":"agent_settled","aborted":False})
send({"v":1,"type":"terminal","outcome":"domain_finished","exit_code":0})
'''
    else:
        program += '''send({"v":1,"type":"event","event":"agent_settled","aborted":False})
send({"v":1,"type":"terminal","outcome":"session_ended","exit_code":0})
'''
    path.write_text(program, encoding="utf-8")
    return (sys.executable, str(path))


def test_execute_sdk_branch_uses_domain_finish_and_never_compatibility_conclude(
    monkeypatch, tmp_path,
) -> None:
    payload = make_config().model_dump()
    payload["runtime"]["execution"] = "local"
    payload["container"] = None
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["workers"][0] = _worker().model_dump()
    payload["workers"][0]["task_types"] = ["decide", "execute"]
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
        TaskCancellation(), tool_recovery_store=ToolRecoveryStore(tmp_path / "tools.sqlite"),
    )
    assert outcome == "success"
    assert lease.started and lease.stopped
    assert client.concluded == [] and client.released == []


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
            'send({"v":1,"type":"event","event":"agent_settled","aborted":False})\n'
            'send({"v":1,"type":"terminal","outcome":"session_ended","exit_code":0})',
        ),
    )
    assert result.agent_settled and not result.domain_finished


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
