from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import threading
import time
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest
import requests
from requests.structures import CaseInsensitiveDict

from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.protocol.client import CairnClient
from cairn.dispatcher.runtime import execution_trace as execution_trace_module
from cairn.dispatcher.runtime.cli_output import OUTPUT_TRUNCATION_MARKER, CliStreamCapture
from cairn.dispatcher.runtime.execution_trace import (
    MAX_SPOOL_BYTES,
    MAX_TOOL_CALLS,
    MAX_TRACE_BYTES,
    TraceRecorder,
    TraceSpool,
    flush_trace_best_effort,
    pending_trace_spool_metadata,
    prepare_trace_spool_best_effort,
)
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.tasks import decide as decide_tasks
from cairn.dispatcher.tasks import execute as execute_tasks
from cairn.server import db
from cairn.server.app import app
from cairn.server.execution_traces import (
    EXECUTION_TRACE_MEDIA_TYPE,
    execution_trace_artifact_id,
)
from conftest import configure_authenticated_test_client


@pytest.fixture
def client(tmp_path, monkeypatch) -> TestClient:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cairn.db")
    context_root = tmp_path / "context"
    context_root.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context_root))
    headers = configure_authenticated_test_client(monkeypatch)
    with TestClient(app, headers=headers) as test_client:
        yield test_client


def _worker(secret: str = "secret-api-value") -> WorkerConfig:
    return WorkerConfig.model_validate({
        "name": "local-pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_API_KEY": secret},
    })


def _project(client: TestClient, suffix: str) -> str:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": f"trace-project-{suffix}"},
        json={"title": suffix, "origin": "origin", "goal": "finish"},
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"]


def _execute_claim(client: TestClient, project_id: str, suffix: str):
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "run tool", "creator": "planner"},
    )
    assert step.status_code == 201, step.text
    claim = client.post(
        f"/projects/{project_id}/steps/{step.json()['id']}/claim",
        headers={"Idempotency-Key": f"trace-claim-{suffix}"},
        json={"worker": "local-pi"},
    )
    assert claim.status_code == 200, claim.text
    return step.json()["id"], claim


def _trace_bytes(execution_id: str, kind: str, *, result_text: str = "ok") -> bytes:
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "call-1",
            "toolName": "read",
            "args": {"path": "README.md"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "call-1",
            "toolName": "read",
            "result": {"content": [{"type": "text", "text": result_text}]},
            "isError": False,
            "durationMs": 12,
        },
    ]
    recorder = TraceRecorder(_worker())
    recorder.record(
        kind,
        ProcessResult(
            returncode=0,
            stdout="\n".join(json.dumps(event) for event in events),
            stderr="",
            reaped=True,
            pipes_drained=True,
            processes_remaining=0,
        ),
    )
    return recorder.to_bytes(execution_id=execution_id, execution_kind=kind)


def _put(client: TestClient, project_id: str, execution_id: str, content: bytes):
    return client.put(
        f"/projects/{project_id}/executions/{execution_id}/trace",
        content=content,
        headers={"Content-Type": EXECUTION_TRACE_MEDIA_TYPE},
    )


def test_trace_recorder_redacts_credentials_and_bounds_tool_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "very-secret-api-value"
    dispatcher_secret = "dispatcher-known-secret"
    monkeypatch.setenv("CAIRN_DISPATCHER_INTERNAL_TOKEN", dispatcher_secret)
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "call-한글",
            "toolName": "bash",
            "args": {
                "command": f"curl -H 'Authorization: Bearer {secret}' https://user:{secret}@example.test",
                "api_key": secret,
            },
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "call-한글",
            "toolName": "bash",
            "result": {"content": [{
                "type": "text",
                "text": (
                    f"token={secret} AWS_SECRET_ACCESS_KEY=untracked-secret-value "
                    f"ghp_abcdefghijklmnopqrstuvwxyz123456 {dispatcher_secret}"
                ),
            }]},
            "isError": False,
            "durationMs": 7,
        },
    ]
    recorder = TraceRecorder(_worker(secret))
    recorder.record(
        "execute",
        ProcessResult(
            0,
            "\n".join(json.dumps(event, ensure_ascii=False) for event in events),
            "",
            pipes_drained=True,
        ),
    )
    execution_id = "00000000-0000-4000-8000-000000000001"
    content = recorder.to_bytes(execution_id=execution_id, execution_kind="execute")
    value = json.loads(content)

    assert secret.encode() not in content
    assert dispatcher_secret.encode() not in content
    assert b"untracked-secret-value" not in content
    assert b"ghp_abcdefghijklmnopqrstuvwxyz123456" not in content
    assert b"[REDACTED]" in content
    assert value["diagnostic_only"] is True
    assert value["redaction"] == "credentials_removed"
    assert value["summary"] == {
        "parse_errors": 0,
        "phase_count": 1,
        "tool_count": 1,
        "truncated": False,
    }
    tool = value["phases"][0]["tools"][0]
    assert tool["call_id"] == "call-한글"
    assert tool["status"] == "completed"
    assert tool["duration_ms"] == 7
    assert tool["arguments"]["api_key"] == "[REDACTED]"

    many = TraceRecorder(_worker())
    lines = []
    for index in range(MAX_TOOL_CALLS + 1):
        lines.append(json.dumps({
            "type": "tool_execution_start",
            "toolCallId": f"call-{index}",
            "toolName": "read",
            "args": {"path": "x" * 5000},
        }))
    lines.extend(("not-json", "...[output truncated]"))
    many.record("execute", ProcessResult(137, "\n".join(lines), "", timed_out=True))
    bounded = many.to_bytes(execution_id=execution_id, execution_kind="execute")
    bounded_value = json.loads(bounded)
    assert len(bounded) <= 256 * 1024
    assert bounded_value["summary"]["tool_count"] == MAX_TOOL_CALLS
    assert bounded_value["summary"]["truncated"] is True
    assert bounded_value["summary"]["parse_errors"] == 1
    assert bounded_value["complete"] is False

    line_bounded = TraceRecorder(_worker())
    line_bounded.record("execute", ProcessResult(0, "{}\n" * 4097, ""))
    line_bounded_value = json.loads(
        line_bounded.to_bytes(execution_id=execution_id, execution_kind="execute")
    )
    assert line_bounded_value["summary"]["truncated"] is True
    assert line_bounded_value["complete"] is False


@pytest.mark.parametrize("complete", [True, False], ids=["clean-eof", "interrupted"])
def test_trace_marks_short_interrupted_capture_without_a_preview_marker(complete) -> None:
    capture = CliStreamCapture(response=True)
    capture.append('{"type":"session","id":"fixture-session"}\n')
    stdout, overflow = capture.finish(complete=complete)
    assert OUTPUT_TRUNCATION_MARKER not in stdout
    recorder = TraceRecorder(_worker())
    recorder.record("execute", ProcessResult(0, stdout, "", pipes_drained=complete, stdout_overflow=overflow))

    trace = json.loads(recorder.to_bytes(
        execution_id="00000000-0000-4000-8000-000000000001", execution_kind="execute",
    ))
    assert trace["summary"]["truncated"] is (not complete)
    assert trace["complete"] is complete


def test_lone_surrogate_in_one_tool_result_keeps_phase_and_counter_consistent() -> None:
    recorder = TraceRecorder(_worker())
    first_lines = [
        json.dumps({
            "type": "tool_execution_start",
            "toolCallId": "call-invalid-unicode",
            "toolName": "read",
            "args": {"path": "safe"},
        }),
        (
            '{"type":"tool_execution_end","toolCallId":"call-invalid-unicode",'
            '"toolName":"read","result":"\\ud800","isError":false}'
        ),
    ]
    second_lines = [
        json.dumps({
            "type": "tool_execution_start",
            "toolCallId": "call-next",
            "toolName": "read",
            "args": {"path": "next"},
        }),
        json.dumps({
            "type": "tool_execution_end",
            "toolCallId": "call-next",
            "toolName": "read",
            "result": "ok",
            "isError": False,
        }),
    ]
    recorder.record(
        "execute",
        ProcessResult(0, "\n".join(first_lines), "", pipes_drained=True),
    )
    recorder.record(
        "execute_conclude",
        ProcessResult(0, "\n".join(second_lines), "", pipes_drained=True),
    )

    content = recorder.to_bytes(
        execution_id="00000000-0000-4000-8000-000000000077",
        execution_kind="execute",
    )
    value = json.loads(content)
    assert value["summary"]["tool_count"] == 2
    assert sum(len(phase["tools"]) for phase in value["phases"]) == 2
    assert value["phases"][0]["tools"][0]["result"] == "?"


def test_short_byok_and_quoted_secret_text_are_absent_from_persisted_trace(
    client: TestClient,
    tmp_path,
) -> None:
    project_id = _project(client, "short-secret")
    _step_id, claim = _execute_claim(client, project_id, "short-secret")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    recorder = TraceRecorder(_worker("pass"))
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "call-secret",
            "toolName": "read",
            "args": {
                "path": "safe",
                "accessKey": "camel-access-value",
                "privateKey": "camel-private-value",
                "ACCESSKEY": "compact-access-value",
                "PRIVATEKEY": "compact-private-value",
            },
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "call-secret",
            "toolName": "read",
            "result": {
                "content": [{
                    "type": "text",
                    "text": (
                        '{"password":"opaque-value","note":"pass"} '
                        'password="two words" "password" = "quoted equals value" '
                        '"api key" = "space-key-secret"\n'
                        'Authorization: Digest username="u", '
                        'response="opaque-digest-value"\n'
                        'Cookie: theme=light; sessionid=opaque-session-value\n'
                        'Authorization: Digest username="folded",\r\n'
                        ' response="opaque-folded-digest-value"\n'
                        'Cookie: theme=dark;\r\n'
                        '\tsessionid=opaque-folded-cookie-value\n'
                        '> Authorization: Digest username="wrapped",\r\n'
                        ' response="opaque-prefixed-digest-value"\n'
                        '| Authorization: Digest username="wrapped-again",\n'
                        '|  response="opaque-wrapped-fold-value"\n'
                        '> Authorization: Digest username="single-wrapper",\r\n'
                        '> response="opaque-single-wrapper-value"\n'
                        '"Authorization": Digest username="quoted-key",\r\n'
                        '  response="opaque-quoted-header-value"\n'
                        'curl --data "api_key=opaque-wrapped-assignment"\n'
                        'curl --data "api_key=]opaque-delimited-assignment"\n'
                        'curl --data " api_key=]opaque-leading-assignment"\n'
                        'curl --data "\\"api key\\"=]opaque-nested-assignment"\n'
                        'curl --data "api key=prefix opaque-spaced-assignment"\n'
                        'curl --data "api_key=prefix \\"opaque-escaped-value\\" tail"\n'
                        'curl --header "Cookie: theme=light; '
                        'sessionid=opaque-quoted-cookie-value"\n'
                        'Authorization: Basic b3BhcXVlLWJhc2ljLWNyZWRlbnRpYWw='
                    ),
                }],
            },
            "isError": False,
            "durationMs": 1,
        },
    ]
    recorder.record(
        "execute",
        ProcessResult(0, "\n".join(json.dumps(event) for event in events), ""),
    )
    content = recorder.to_bytes(execution_id=execution_id, execution_kind="execute")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )

    forbidden_values = (
        b"opaque-value",
        b"two words",
        b"quoted equals value",
        b"space-key-secret",
        b"camel-access-value",
        b"camel-private-value",
        b"compact-access-value",
        b"compact-private-value",
        b"b3BhcXVlLWJhc2ljLWNyZWRlbnRpYWw=",
        b"opaque-digest-value",
        b"opaque-session-value",
        b"opaque-folded-digest-value",
        b"opaque-folded-cookie-value",
        b"opaque-prefixed-digest-value",
        b"opaque-wrapped-fold-value",
        b"opaque-single-wrapper-value",
        b"opaque-quoted-header-value",
        b"opaque-wrapped-assignment",
        b"opaque-delimited-assignment",
        b"opaque-leading-assignment",
        b"opaque-nested-assignment",
        b"opaque-spaced-assignment",
        b"opaque-escaped-value",
        b"opaque-quoted-cookie-value",
    )
    assert all(value not in content for value in forbidden_values)
    assert b'"pass"' not in content
    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
    )
    spool_bytes = next(spool.root.iterdir()).read_bytes()
    assert all(value not in spool_bytes for value in forbidden_values)

    response = _put(client, project_id, execution_id, content)
    assert response.status_code == 201, response.text
    stored = client.get(f"/projects/{project_id}/executions/{execution_id}/trace")
    assert stored.status_code == 200
    assert all(value not in stored.content for value in forbidden_values)
    assert b'"pass"' not in stored.content


@pytest.mark.parametrize(
    ("command_text", "forbidden"),
    [
        ('--data " api_key=]opaque-open', b"opaque-open"),
        (r'api_key=\"prefix opaque-escaped\"', b"opaque-escaped"),
        ('--data "api_key=]"\'opaque-mixed\'', b"opaque-mixed"),
        ("api_key" + " " * 300 + "=opaque-gap", b"opaque-gap"),
        ('--data "api_key=[REDACTED] opaque-marker-tail"', b"opaque-marker-tail"),
        ('--data "api_key=prefix\nopaque-multiline"' + r'\"', b"opaque-multiline"),
        ('--data "api_key=prefix`" opaque-powershell"', b"opaque-powershell"),
        (r'{"api\u005fkey":"opaque-json"}', b"opaque-json"),
        ('api_key: "[REDACTED]\nopaque-header-tail"', b"opaque-header-tail"),
        (r'{"api\u005fkey[]":"opaque-json-brackets"}', b"opaque-json-brackets"),
        ("api_key[]=opaque-bracket-form", b"opaque-bracket-form"),
        ('Authorization: "Digest first\nopaque-auth-tail"', b"opaque-auth-tail"),
        ('{"api=key":"opaque-json-equals"}', b"opaque-json-equals"),
        ('{"api=key"\n:"opaque-json-tail"}', b"opaque-json-tail"),
        (
            r'\"' + '{"api=key"\n:"opaque-json-prefixed"}',
            b"opaque-json-prefixed",
        ),
        (
            '"' + '{"api=key"\n:"opaque-json-unmatched"}',
            b"opaque-json-unmatched",
        ),
        (
            '"' + '{":api=key"\n:"opaque-json-boundary"}',
            b"opaque-json-boundary",
        ),
        (
            r'Authoriz\u0061tion: "Digest first"' + "\nopaque-escaped-auth-tail",
            b"opaque-escaped-auth-tail",
        ),
        (
            r'Cook\u0069e: "session=first"' + "\nopaque-escaped-cookie-tail",
            b"opaque-escaped-cookie-tail",
        ),
        (
            "-----BEGIN junk\n-----BEGIN PRIVATE KEY-----\n"
            "opaque-malformed-pem\n-----END PRIVATE KEY-----",
            b"opaque-malformed-pem",
        ),
    ],
)
def test_isolated_quoted_assignment_edges_are_absent_at_all_trace_boundaries(
    client: TestClient,
    tmp_path,
    command_text: str,
    forbidden: bytes,
) -> None:
    suffix = hashlib.sha256(forbidden).hexdigest()[:12]
    project_id = _project(client, f"quoted-edge-{suffix}")
    _step_id, claim = _execute_claim(client, project_id, f"quoted-edge-{suffix}")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    recorder = TraceRecorder(_worker())
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "quoted-edge",
            "toolName": "read",
            "args": {"path": "safe"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "quoted-edge",
            "toolName": "read",
            "result": command_text,
            "isError": False,
        },
    ]
    recorder.record(
        "execute",
        ProcessResult(
            0,
            "\n".join(json.dumps(event) for event in events),
            "",
            pipes_drained=True,
        ),
    )
    content = recorder.to_bytes(
        execution_id=execution_id, execution_kind="execute",
    )
    value = json.loads(content)
    assert value["summary"]["truncated"] is False
    assert value["phases"][0]["stream_truncated"] is False
    assert forbidden not in content

    spool = TraceSpool(tmp_path / suffix / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id=project_id,
    )
    assert forbidden not in next(spool.root.glob("*.trace")).read_bytes()

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = "
            "'2026-01-01T00:00:00Z' WHERE execution_id = ?",
            (execution_id,),
        )
    response = _put(client, project_id, execution_id, content)
    assert response.status_code == 201, response.text
    stored = client.get(f"/projects/{project_id}/executions/{execution_id}/trace")
    assert stored.status_code == 200
    assert forbidden not in stored.content


def test_known_secret_containing_literal_marker_is_absent_at_all_boundaries(
    client: TestClient,
    tmp_path,
) -> None:
    secret = "left[REDACTED]right"
    forbidden = secret.encode()
    project_id = _project(client, "literal-marker-secret")
    _step_id, claim = _execute_claim(client, project_id, "literal-marker-secret")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    recorder = TraceRecorder(_worker(secret))
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "literal-marker-secret",
            "toolName": "read",
            "args": {"path": "safe"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "literal-marker-secret",
            "toolName": "read",
            "result": secret,
            "isError": False,
        },
        {
            "type": "tool_execution_start",
            "toolCallId": "generated-marker-secret",
            "toolName": "read",
            "args": {"path": "safe"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "generated-marker-secret",
            "toolName": "read",
            "result": (
                "left-----BEGIN PRIVATE KEY-----\nopaque-generated-collision\n"
                "-----END PRIVATE KEY-----right"
            ),
            "isError": False,
        },
    ]
    recorder.record(
        "execute",
        ProcessResult(
            0,
            "\n".join(json.dumps(event) for event in events),
            "",
            pipes_drained=True,
        ),
    )
    content = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    value = json.loads(content)
    assert value["summary"]["truncated"] is False
    assert value["phases"][0]["stream_truncated"] is False
    assert forbidden not in content
    assert b"opaque-generated-collision" not in content

    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id=project_id,
    )
    spool_bytes = next(spool.root.glob("*.trace")).read_bytes()
    assert forbidden not in spool_bytes
    assert b"opaque-generated-collision" not in spool_bytes
    restored = TraceRecorder(_worker(secret))
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == content

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = "
            "'2026-01-01T00:00:00Z' WHERE execution_id = ?",
            (execution_id,),
        )
    response = _put(client, project_id, execution_id, content)
    assert response.status_code == 201, response.text
    stored = client.get(f"/projects/{project_id}/executions/{execution_id}/trace")
    assert stored.status_code == 200
    assert forbidden not in stored.content
    assert b"opaque-generated-collision" not in stored.content


def test_redaction_scan_is_bounded_for_long_nonmatching_secret_key_tokens() -> None:
    recorder = TraceRecorder(_worker())
    values = [
        "-api-key-token" * 4_000,
        '\\\"' * 12_000,
        "eyJ-bad-" * 6_000,
        '"' + "x " * 25_000 + '"',
        '"' + "api_key=x\n" * 5_000 + 'end"' + r'\"',
        "-----BEGIN junk\n" * 3_000,
    ]
    events = "\n".join(
        json.dumps({
            "type": "tool_execution_start",
            "toolCallId": f"call-{index}",
            "toolName": "read",
            "args": {"value": value},
        })
        for index, value in enumerate(values)
    )

    started = time.perf_counter()
    recorder.record("execute", ProcessResult(0, events, ""))

    assert time.perf_counter() - started < 2
    assert recorder.has_phases


def test_recorder_max_depth_and_node_budgets_are_accepted_by_route(client: TestClient) -> None:
    project_id = _project(client, "recorder-budgets")
    _step_id, claim = _execute_claim(client, project_id, "recorder-budgets")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    nested = "leaf"
    for _ in range(8):
        nested = {"value": nested}
    events = []
    for index in range(MAX_TOOL_CALLS):
        events.extend([
            {
                "type": "tool_execution_start",
                "toolCallId": f"call-{index}",
                "toolName": "read",
                "args": nested if index == 0 else list(range(50)),
            },
            {
                "type": "tool_execution_end",
                "toolCallId": f"call-{index}",
                "toolName": "read",
                "result": list(range(50)),
                "isError": False,
                "durationMs": index,
            },
        ])
    recorder = TraceRecorder(_worker())
    recorder.record(
        "execute",
        ProcessResult(
            0,
            "\n".join(json.dumps(event, ensure_ascii=False) for event in events),
            "",
        ),
    )
    content = recorder.to_bytes(execution_id=execution_id, execution_kind="execute")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )

    response = _put(client, project_id, execution_id, content)

    assert response.status_code == 201, response.text


def test_trace_spool_retains_original_phase_until_same_execution_recovery_is_terminal(
    tmp_path,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000099"
    spool = TraceSpool(tmp_path / "trace-spool")
    first = TraceRecorder(_worker())
    first.record(
        "execute",
        ProcessResult(0, "{}\n", "", pipes_drained=True),
    )

    class Client:
        def __init__(self, ok: bool):
            self.ok = ok
            self.uploads = []

        def put_execution_trace(self, project_id, uploaded_execution_id, content):
            self.uploads.append((project_id, uploaded_execution_id, content))
            return SimpleNamespace(ok=self.ok, status_code=201 if self.ok else 409)

    active_client = Client(False)
    flush_trace_best_effort(
        active_client,
        project_id="project",
        execution_id=execution_id,
        execution_kind="execute",
        recorder=first,
        spool=spool,
        upload=False,
    )
    assert active_client.uploads == []
    assert any(spool.root.iterdir())

    recovered = TraceRecorder(_worker())
    assert spool.restore(
        recovered,
        execution_id=execution_id,
        execution_kind="execute",
    )
    recovered.record(
        "execute_conclude",
        ProcessResult(0, "{}\n", "", pipes_drained=True),
    )
    terminal_client = Client(True)
    flush_trace_best_effort(
        terminal_client,
        project_id="project",
        execution_id=execution_id,
        execution_kind="execute",
        recorder=recovered,
        spool=spool,
    )

    stored = json.loads(terminal_client.uploads[0][2])
    assert [phase["phase"] for phase in stored["phases"]] == [
        "execute",
        "execute_conclude",
    ]
    assert list(spool.root.iterdir()) == []


def test_trace_spool_restore_replays_identical_bytes_after_lost_put_response(
    tmp_path,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000098"
    recorder = TraceRecorder(_worker())
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "call-idempotent",
            "toolName": "read",
            "args": {"note": "password=opaque-value"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "call-idempotent",
            "toolName": "read",
            "result": "password=opaque-result",
            "isError": False,
        },
    ]
    recorder.record(
        "execute",
        ProcessResult(0, "\n".join(json.dumps(event) for event in events), ""),
    )
    expected = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    spool = TraceSpool(tmp_path / "trace-spool")

    class LostResponseClient:
        def __init__(self):
            self.stored = None

        def put_execution_trace(self, _project_id, _execution_id, content):
            self.stored = content
            raise TimeoutError("response lost after durable PUT")

    first_client = LostResponseClient()
    assert not flush_trace_best_effort(
        first_client,
        project_id="project",
        execution_id=execution_id,
        execution_kind="execute",
        recorder=recorder,
        spool=spool,
    )
    assert first_client.stored == expected

    recovered = TraceRecorder(_worker())
    assert spool.restore(
        recovered,
        execution_id=execution_id,
        execution_kind="execute",
    )
    replay = recovered.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert replay == expected
    assert b"opaque-value" not in replay
    assert b"opaque-result" not in replay


def test_trace_spool_restore_is_fixed_point_for_all_capture_truncation_forms(
    tmp_path,
) -> None:
    nested = "leaf"
    for index in range(12):
        nested = {f"level-{index}": nested}
    values = [
        {f"z{index:02d}": 0 for index in range(65)},
        list(range(65)),
        nested,
        "x" * 2_000,
        (
            "Cookie: opaque-preview-cookie\r\n"
            " sessionid=opaque-preview-folded\n"
            + "ordinary preview text " * 100
        ),
    ]

    for index, value in enumerate(values):
        execution_id = f"00000000-0000-4000-8000-{index + 91:012d}"
        recorder = TraceRecorder(_worker())
        recorder.record(
            "execute",
            ProcessResult(0, json.dumps({
                "type": "tool_execution_start",
                "toolCallId": f"call-{index}",
                "toolName": "read",
                "args": value,
            }), ""),
        )
        expected = recorder.to_bytes(
            execution_id=execution_id,
            execution_kind="execute",
        )
        if index == len(values) - 1:
            assert b"opaque-preview-cookie" not in expected
            assert b"opaque-preview-folded" not in expected
        spool = TraceSpool(tmp_path / f"trace-spool-{index}")
        spool.persist(
            recorder,
            execution_id=execution_id,
            execution_kind="execute",
        )
        restored = TraceRecorder(_worker())
        assert spool.restore(
            restored,
            execution_id=execution_id,
            execution_kind="execute",
        )
        assert restored.to_bytes(
            execution_id=execution_id,
            execution_kind="execute",
        ) == expected


def test_exact_secret_replacement_keeps_assignment_redaction_a_fixed_point(
    tmp_path,
) -> None:
    worker = _worker("; plain")
    execution_id = "00000000-0000-4000-8000-000000000140"
    recorder = TraceRecorder(worker)
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "fixed-point",
            "toolName": "read",
            "args": {"path": "safe"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "fixed-point",
            "toolName": "read",
            "result": "api_key; plain=opaque-fixed-point",
            "isError": False,
        },
    ]
    recorder.record(
        "execute",
        ProcessResult(
            0,
            "\n".join(json.dumps(event) for event in events),
            "",
            pipes_drained=True,
        ),
    )
    expected = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert b"opaque-fixed-point" not in expected

    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
    )
    restored = TraceRecorder(worker)
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == expected


def test_exact_secret_replacement_keeps_auth_redaction_a_fixed_point(
    tmp_path,
) -> None:
    worker = _worker("prefix")
    execution_id = "00000000-0000-4000-8000-000000000142"
    recorder = TraceRecorder(worker)
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "auth-fixed-point",
            "toolName": "read",
            "args": {"path": "safe"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "auth-fixed-point",
            "toolName": "read",
            "result": "prefixBearer opaque-auth-fixed-point",
            "isError": False,
        },
    ]
    recorder.record(
        "execute",
        ProcessResult(
            0,
            "\n".join(json.dumps(event) for event in events),
            "",
            pipes_drained=True,
        ),
    )
    expected = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert b"prefix" not in expected
    assert b"opaque-auth-fixed-point" not in expected

    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
    )
    restored = TraceRecorder(worker)
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == expected


def test_existing_marker_does_not_match_internal_secret_text(tmp_path) -> None:
    worker = _worker("rabbit")
    execution_id = "00000000-0000-4000-8000-000000000143"
    recorder = TraceRecorder(worker)
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "existing-marker",
            "toolName": "read",
            "args": {"path": "safe"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "existing-marker",
            "toolName": "read",
            "result": "[REDACTED]",
            "isError": False,
        },
    ]
    recorder.record(
        "execute",
        ProcessResult(
            0,
            "\n".join(json.dumps(event) for event in events),
            "",
            pipes_drained=True,
        ),
    )
    expected = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
    )
    restored = TraceRecorder(worker)
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == expected


def test_structured_and_truncation_fallbacks_use_safe_placeholder(
    tmp_path,
) -> None:
    cases = [
        (
            "[REDACTED]",
            {
                "type": "tool_execution_start",
                "toolCallId": "structured-placeholder",
                "toolName": "read",
                "args": {"password[REDACTED]": "opaque-structured"},
            },
        ),
        (
            "…",
            {
                "type": "tool_execution_start",
                "toolCallId": "x" * 257,
                "toolName": "read",
                "args": {"path": "safe"},
            },
        ),
        (
            "unknown",
            {
                "type": "tool_execution_start",
                "toolCallId": "empty-key",
                "toolName": "read",
                "args": {"": "safe"},
            },
        ),
    ]
    for index, (secret, event) in enumerate(cases):
        worker = _worker(secret)
        execution_id = f"00000000-0000-4000-8000-{index + 144:012d}"
        recorder = TraceRecorder(worker)
        recorder.record(
            "execute",
            ProcessResult(0, json.dumps(event), "", pipes_drained=True),
        )
        expected = recorder.to_bytes(
            execution_id=execution_id,
            execution_kind="execute",
        )
        assert secret.encode() not in expected
        if index == 0:
            assert b"opaque-structured" not in expected

        spool = TraceSpool(tmp_path / str(index) / "trace-spool")
        spool.persist(
            recorder,
            execution_id=execution_id,
            execution_kind="execute",
            project_id="project",
        )
        restored = TraceRecorder(worker)
        assert spool.restore(
            restored,
            execution_id=execution_id,
            execution_kind="execute",
        )
        assert restored.to_bytes(
            execution_id=execution_id,
            execution_kind="execute",
        ) == expected


def test_numeric_configured_secret_is_absent_at_all_trace_boundaries(
    client: TestClient,
    tmp_path,
) -> None:
    secret = "8237461095"
    numeric_secret = int(secret)
    project_id = _project(client, "numeric-secret")
    _step_id, claim = _execute_claim(client, project_id, "numeric-secret")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    worker = _worker(secret)
    recorder = TraceRecorder(worker)
    events = [
        {
            "type": "tool_execution_start",
            "toolCallId": "numeric-secret",
            "toolName": "read",
            "args": {"path": "safe"},
        },
        {
            "type": "tool_execution_end",
            "toolCallId": "numeric-secret",
            "toolName": "read",
            "result": {"value": numeric_secret},
            "isError": False,
        },
    ]
    recorder.record(
        "execute",
        ProcessResult(
            0,
            "\n".join(json.dumps(event) for event in events),
            "",
            pipes_drained=True,
        ),
    )
    content = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert secret.encode() not in content

    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id=project_id,
    )
    assert secret.encode() not in next(spool.root.glob("*.trace")).read_bytes()
    restored = TraceRecorder(worker)
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == content

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = "
            "'2026-01-01T00:00:00Z' WHERE execution_id = ?",
            (execution_id,),
        )
    response = _put(client, project_id, execution_id, content)
    assert response.status_code == 201, response.text
    stored = client.get(f"/projects/{project_id}/executions/{execution_id}/trace")
    assert stored.status_code == 200
    assert secret.encode() not in stored.content


def test_phase_label_is_trusted_when_it_equals_a_configured_secret(
    client: TestClient,
    tmp_path,
) -> None:
    project_id = _project(client, "phase-label-secret")
    _step_id, claim = _execute_claim(client, project_id, "phase-label-secret")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    worker = _worker("execute")
    recorder = TraceRecorder(worker)
    recorder.record_terminal("execute", "done")
    content = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert json.loads(content)["phases"][0]["phase"] == "execute"

    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id=project_id,
    )
    restored = TraceRecorder(worker)
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == content

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = "
            "'2026-01-01T00:00:00Z' WHERE execution_id = ?",
            (execution_id,),
        )
    assert _put(client, project_id, execution_id, content).status_code == 201


def test_invalid_phase_is_rejected_before_recorder_mutation(tmp_path) -> None:
    recorder = TraceRecorder(_worker())
    event = {
        "type": "tool_execution_start",
        "toolCallId": "must-not-be-counted",
        "toolName": "read",
        "args": {"path": "safe"},
    }
    with pytest.raises(ValueError, match="invalid execution trace phase"):
        recorder.record(
            "execute_recovery",
            ProcessResult(0, json.dumps(event), "", pipes_drained=True),
        )
    with pytest.raises(ValueError, match="invalid execution trace phase"):
        recorder.record_terminal("execute_recovery", "ignored")
    assert not recorder.has_phases

    recorder.record_terminal("execute", "done")
    execution_id = "00000000-0000-4000-8000-000000000147"
    content = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    value = json.loads(content)
    assert value["summary"]["tool_count"] == 0
    assert value["phases"][0]["tools"] == []
    with pytest.raises(ValueError, match="invalid execution trace phase"):
        recorder.record(
            "execute_recovery",
            ProcessResult(0, json.dumps(event), "", pipes_drained=True),
        )
    assert recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == content
    with pytest.raises(ValueError, match="invalid execution trace phase"):
        recorder.record_terminal("execute_recovery", "ignored")
    assert recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == content

    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
    )
    restored = TraceRecorder(_worker())
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == content


def test_trace_spool_publisher_temp_is_not_reclaimed_while_locked(
    tmp_path,
    monkeypatch,
) -> None:
    root = tmp_path / "trace-spool"
    spool = TraceSpool(root)
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "done")
    execution_id = "00000000-0000-4000-8000-000000000110"
    entered_replace = threading.Event()
    release_replace = threading.Event()
    real_replace = os.replace

    def paused_replace(source, target):
        entered_replace.set()
        assert release_replace.wait(2)
        real_replace(source, target)

    monkeypatch.setattr(os, "replace", paused_replace)
    failure: list[BaseException] = []

    def publish() -> None:
        try:
            spool.persist(
                recorder,
                execution_id=execution_id,
                execution_kind="execute",
                project_id="project",
            )
        except BaseException as exc:  # pragma: no cover - asserted below
            failure.append(exc)

    thread = threading.Thread(target=publish)
    thread.start()
    assert entered_replace.wait(2)
    assert pending_trace_spool_metadata(root, execution_kind="execute") == []
    assert list(root.glob(".trace-*"))
    release_replace.set()
    thread.join(2)

    assert not thread.is_alive()
    assert failure == []
    assert not list(root.glob(".trace-*"))
    assert len(pending_trace_spool_metadata(root, execution_kind="execute")) == 1


def test_trace_spool_writer_retries_normal_publication_lock_contention(
    tmp_path,
) -> None:
    from cairn.dispatcher.runtime import execution_trace as trace_module

    spool = TraceSpool(tmp_path / "trace-spool")
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "done")
    execution_id = "00000000-0000-4000-8000-000000000117"
    started = threading.Event()
    failure: list[BaseException] = []

    def publish() -> None:
        started.set()
        try:
            spool.persist(
                recorder,
                execution_id=execution_id,
                execution_kind="execute",
            )
        except BaseException as exc:  # pragma: no cover - asserted below
            failure.append(exc)

    with trace_module._spool_publication_lock(spool.root):
        thread = threading.Thread(target=publish)
        thread.start()
        assert started.wait(1)
        time.sleep(0.05)
        assert thread.is_alive()
    thread.join(2)

    assert not thread.is_alive()
    assert failure == []
    assert len(list(spool.root.glob("*.trace"))) == 1


def test_trace_spool_generation_covers_readiness_metadata(tmp_path) -> None:
    spool = TraceSpool(tmp_path / "trace-spool")
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "done")
    execution_id = "00000000-0000-4000-8000-000000000111"

    deferred = spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )
    ready = spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=True,
    )
    records = pending_trace_spool_metadata(
        spool.root, execution_kind="execute",
    )

    assert deferred != ready
    assert len(list(spool.root.glob("*.trace"))) == 1
    assert records[0]["record_generation"] == ready
    assert records[0]["sweep_ready"] is True


def test_trace_spool_sealed_generation_cannot_be_replaced(tmp_path) -> None:
    spool = TraceSpool(tmp_path / "trace-spool")
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "sealed")
    execution_id = "00000000-0000-4000-8000-000000000119"
    generation = spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=True,
    )
    recorder.record(
        "execute_conclude",
        ProcessResult(0, "{}\n", "", pipes_drained=True),
    )

    with pytest.raises(OSError, match="sealed execution trace"):
        spool.persist(
            recorder,
            execution_id=execution_id,
            execution_kind="execute",
            project_id="project",
            sweep_ready=True,
        )

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, *_args):
            cls.uploads.append(_args)
            return SimpleNamespace(ok=True, status_code=201)

    assert not flush_trace_best_effort(
        Client(),
        project_id="project",
        execution_id=execution_id,
        execution_kind="execute",
        recorder=recorder,
        spool=spool,
    )
    assert Client.uploads == []
    records = pending_trace_spool_metadata(
        spool.root, execution_kind="execute",
    )
    assert records[0]["record_generation"] == generation


def test_trace_spool_post_replace_failure_keeps_only_latest_generation(
    tmp_path,
    monkeypatch,
) -> None:
    from cairn.dispatcher.runtime import execution_trace as trace_module

    spool = TraceSpool(tmp_path / "trace-spool")
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "deferred")
    execution_id = "00000000-0000-4000-8000-000000000116"
    first_generation = spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )
    recorder.record(
        "execute_conclude",
        ProcessResult(0, "{}\n", "", pipes_drained=True),
    )
    monkeypatch.setattr(
        trace_module,
        "fsync_directory_if_supported",
        lambda _path: (_ for _ in ()).throw(OSError("post-replace fsync failed")),
    )

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, *_args):
            cls.uploads.append(_args)
            return SimpleNamespace(ok=True, status_code=201)

    assert not flush_trace_best_effort(
        Client(),
        project_id="project",
        execution_id=execution_id,
        execution_kind="execute",
        recorder=recorder,
        spool=spool,
    )
    assert Client.uploads == []

    records = pending_trace_spool_metadata(
        spool.root, execution_kind="execute",
    )
    assert len(records) == 1
    assert records[0]["record_generation"] != first_generation
    assert records[0]["sweep_ready"] is True
    assert len(list(spool.root.glob("*.trace"))) == 1


def test_standalone_redaction_markers_are_not_split_by_scalar_or_preview_limits(
    tmp_path,
) -> None:
    secret = "opaque-marker-secret"
    execution_id = "00000000-0000-4000-8000-000000000115"
    worker = _worker(secret)
    recorder = TraceRecorder(worker)
    recorder.record(
        "execute",
        ProcessResult(0, json.dumps({
            "type": "tool_execution_start",
            "toolCallId": "a" * 250 + secret,
            "toolName": "read",
            "args": {"value": "b" * 241 + secret + "z" * 1_000},
        }), ""),
    )
    expected = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    value = json.loads(expected)
    tool = value["phases"][0]["tools"][0]
    assert secret not in expected.decode("utf-8")
    assert tool["call_id"] == "[REDACTED]"
    assert tool["arguments"]["value"] == "[REDACTED]"

    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
    )
    restored = TraceRecorder(worker)
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == expected


def test_trace_spool_restore_preserves_truncated_redaction_marker(tmp_path) -> None:
    execution_id = "00000000-0000-4000-8000-000000000109"
    sensitive_suffix = " api_key=opaque-boundary-secret"
    recorder = TraceRecorder(_worker())
    recorder.record(
        "execute",
        ProcessResult(0, json.dumps({
            "type": "tool_execution_start",
            "toolCallId": "a" * 243 + sensitive_suffix,
            "toolName": "b" * 243 + sensitive_suffix,
            "args": {},
        }), ""),
    )
    expected = recorder.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert b"opaque-boundary-secret" not in expected
    spool = TraceSpool(tmp_path / "trace-spool")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
    )

    restored = TraceRecorder(_worker())
    assert spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert restored.to_bytes(
        execution_id=execution_id,
        execution_kind="execute",
    ) == expected


def test_trace_spool_rejects_publication_when_capacity_cannot_be_established(
    tmp_path,
) -> None:
    spool = TraceSpool(tmp_path / "trace-spool")
    for index in range(1_025):
        (spool.root / f"unexpected-{index}").touch()
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "done")

    with pytest.raises(OSError, match="capacity cannot be established"):
        spool.persist(
            recorder,
            execution_id="00000000-0000-4000-8000-000000000120",
            execution_kind="execute",
        )
    assert list(spool.root.glob("*.trace")) == []


def test_trace_spool_rejects_oversized_file_before_allocating_it(tmp_path) -> None:
    execution_id = "00000000-0000-4000-8000-000000000097"
    spool = TraceSpool(tmp_path / "trace-spool")
    recorder = TraceRecorder(_worker())
    recorder.record("execute", ProcessResult(0, "{}\n", ""))
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
    )
    path = next(spool.root.iterdir())
    with path.open("wb") as handle:
        handle.seek(MAX_SPOOL_BYTES)
        handle.write(b"x")

    restored = TraceRecorder(_worker())
    assert not spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert not restored.has_phases
    assert not path.exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX symlink boundary")
def test_capacity_and_restore_readers_share_symlink_rejection(tmp_path) -> None:
    execution_id = "00000000-0000-4000-8000-000000000141"
    spool = TraceSpool(tmp_path / "trace-spool")
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "done")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )
    path = next(spool.root.glob("*.trace"))
    target = tmp_path / "outside.trace"
    path.replace(target)
    path.symlink_to(target)

    with pytest.raises((OSError, ValueError)):
        execution_trace_module._spool_record_readiness(path)
    with pytest.raises((OSError, ValueError)):
        execution_trace_module._decode_trace_spool_record(path)


@pytest.mark.skipif(os.name != "posix", reason="POSIX FIFO boundary")
def test_trace_spool_fifo_is_rejected_without_blocking_authoritative_setup(
    tmp_path,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000096"
    spool = TraceSpool(tmp_path / "trace-spool")
    recorder = TraceRecorder(_worker())
    recorder.record("execute", ProcessResult(0, "{}\n", ""))
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
    )
    path = next(spool.root.iterdir())
    path.unlink()
    os.mkfifo(path, 0o600)

    restored = TraceRecorder(_worker())
    started = time.monotonic()
    assert not spool.restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert time.monotonic() - started < 1
    assert not restored.has_phases
    assert not path.exists()


def test_decision_receipt_recovery_flushes_the_production_trace_spool(
    tmp_path,
    monkeypatch,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000088"
    root = tmp_path / "decision-recovery"
    recorder = TraceRecorder(_worker())
    recorder.record(
        "decide",
        ProcessResult(0, "{}\n", "", pipes_drained=True),
    )
    spool = TraceSpool(root / "execution-traces")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="decide",
        project_id="project",
    )

    class Store:
        def __init__(self):
            self.root = root

        @staticmethod
        def identity(_record):
            return SimpleNamespace(execution_id=execution_id)

    class Client:
        def __init__(self):
            self.uploads = []

        def put_execution_trace(self, project_id, uploaded_execution_id, content):
            self.uploads.append((project_id, uploaded_execution_id, content))
            return SimpleNamespace(ok=True, status_code=201)

    monkeypatch.setattr(decide_tasks, "_apply_pending", lambda *_args: "success")
    client = Client()
    outcome = decide_tasks.run_decision_receipt_recovery(
        client,
        Store(),
        {"status": "commit_pending", "project_id": "project"},
        _worker(),
    )

    assert outcome == "success"
    assert len(client.uploads) == 1
    assert json.loads(client.uploads[0][2])["phases"][0]["phase"] == "decide"
    assert list(spool.root.iterdir()) == []


def test_decision_receipt_does_not_promote_an_unsealed_worker_generation(
    tmp_path,
    monkeypatch,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000126"
    root = tmp_path / "decision-recovery"
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("decide", "older worker phase")
    TraceSpool(root / "execution-traces").persist(
        recorder,
        execution_id=execution_id,
        execution_kind="decide",
        project_id="project",
        sweep_ready=False,
    )

    class Store:
        def __init__(self):
            self.root = root

        @staticmethod
        def identity(_record):
            return SimpleNamespace(execution_id=execution_id)

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, *_args):
            cls.uploads.append(_args)
            return SimpleNamespace(ok=True, status_code=201)

    monkeypatch.setattr(decide_tasks, "_apply_pending", lambda *_args: "success")
    outcome = decide_tasks.run_decision_receipt_recovery(
        Client(),
        Store(),
        {"status": "commit_pending", "project_id": "project"},
        _worker(),
    )

    assert outcome == "success"
    assert Client.uploads == []
    records = pending_trace_spool_metadata(
        root / "execution-traces", execution_kind="decide",
    )
    assert len(records) == 1
    assert records[0]["execution_id"] == execution_id
    assert records[0]["sweep_ready"] is False


def test_execute_receipt_does_not_promote_an_unsealed_worker_generation(
    tmp_path,
    monkeypatch,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000127"
    recovery_store = SimpleNamespace(root=tmp_path / "step-recovery")
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "older worker phase")
    TraceSpool(recovery_store.root / "execution-traces").persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )
    project = SimpleNamespace(project=SimpleNamespace(id="project"))
    identity = SimpleNamespace(execution_id=execution_id)

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, *_args):
            cls.uploads.append(_args)
            return SimpleNamespace(ok=True, status_code=201)

    monkeypatch.setattr(
        execute_tasks, "_run_execute_task", lambda *_args, **_kwargs: "success",
    )
    outcome = execute_tasks.run_execute_task(
        None,
        Client(),
        None,
        project,
        "graph",
        None,
        _worker(),
        identity,
        "release",
        "commit",
        None,
        recovery_store=recovery_store,
    )

    assert outcome == "success"
    assert Client.uploads == []
    records = pending_trace_spool_metadata(
        recovery_store.root / "execution-traces", execution_kind="execute",
    )
    assert len(records) == 1
    assert records[0]["execution_id"] == execution_id
    assert records[0]["sweep_ready"] is False


def test_execute_summary_recovery_defers_upload_and_merges_the_next_phase(
    tmp_path,
    monkeypatch,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000089"
    recovery_store = SimpleNamespace(root=tmp_path / "step-recovery")
    project = SimpleNamespace(project=SimpleNamespace(id="project"))
    identity = SimpleNamespace(execution_id=execution_id)
    attempts = 0

    class Client:
        def __init__(self):
            self.uploads = []

        def put_execution_trace(self, project_id, uploaded_execution_id, content):
            self.uploads.append((project_id, uploaded_execution_id, content))
            return SimpleNamespace(ok=True, status_code=201)

    def run_once(*_args, trace_recorder, **_kwargs):
        nonlocal attempts
        attempts += 1
        phase = "execute" if attempts == 1 else "execute_conclude"
        trace_recorder.record(
            phase,
            ProcessResult(0, "{}\n", "", pipes_drained=True),
        )
        return "summary_pending" if attempts == 1 else "success"

    monkeypatch.setattr(execute_tasks, "_run_execute_task", run_once)
    client = Client()
    common_args = (
        None, client, None, project, "graph", None, _worker(), identity,
        "release", "commit", None,
    )
    first = execute_tasks.run_execute_task(
        *common_args,
        recovery_store=recovery_store,
    )
    assert first == "summary_pending"
    assert client.uploads == []

    second = execute_tasks.run_execute_task(
        *common_args,
        recovery_store=recovery_store,
    )
    assert second == "success"
    assert len(client.uploads) == 1
    value = json.loads(client.uploads[0][2])
    assert [phase["phase"] for phase in value["phases"]] == [
        "execute",
        "execute_conclude",
    ]
    assert list((recovery_store.root / "execution-traces").iterdir()) == []


def test_fenced_execute_trace_recovery_uploads_without_mutating_checkpoint(
    tmp_path,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000095"
    recovery_store = SimpleNamespace(root=tmp_path / "step-recovery")
    recorder = TraceRecorder(_worker())
    recorder.record("execute", ProcessResult(1, "{}\n", "process failed"))
    spool = TraceSpool(recovery_store.root / "execution-traces")
    generation = spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
    )
    record = {
        "project_id": "project",
        "step_id": "step",
        "execution_id": execution_id,
        "status": "summary_pending",
        "session": "session",
        "record_generation": generation,
    }
    original = dict(record)

    class Client:
        def __init__(self):
            self.uploads = []

        def put_execution_trace(self, project_id, uploaded_execution_id, content):
            self.uploads.append((project_id, uploaded_execution_id, content))
            return SimpleNamespace(ok=True, status_code=201)

    client = Client()
    outcome = execute_tasks.run_execute_trace_recovery(
        client,
        recovery_store,
        record,
        _worker(),
    )

    assert outcome == "success"
    assert record == original
    assert len(client.uploads) == 1
    assert json.loads(client.uploads[0][2])["execution_id"] == execution_id
    assert list(spool.root.iterdir()) == []


def test_execute_trace_sweep_uses_only_diagnostic_sidecar_metadata(tmp_path) -> None:
    execution_id = "00000000-0000-4000-8000-000000000094"
    root = tmp_path / "step-recovery"
    recovery_store = type(
        "Store",
        (),
        {
            "root": root,
            "for_step": lambda *_args: (_ for _ in ()).throw(
                AssertionError("diagnostic sweep must not read checkpoints")
            ),
        },
    )()
    worker = _worker()
    recorder = TraceRecorder(worker)
    recorder.record("execute", ProcessResult(1, "{}\n", "failed"))
    spool = TraceSpool(root / "execution-traces")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )

    class Client:
        def __init__(self):
            self.uploads = []
            self.terminal = False

        def put_execution_trace(self, project_id, uploaded_execution_id, content):
            self.uploads.append((project_id, uploaded_execution_id, content))
            if not self.terminal:
                return SimpleNamespace(
                    ok=False,
                    status_code=409,
                    data={"detail": "Execution must be terminal before trace upload"},
                )
            return SimpleNamespace(ok=True, status_code=201)

    client = Client()
    outcome, cursor = execute_tasks.run_execute_trace_sweep(
        client,
        recovery_store,
        (worker,),
        frozenset({execution_id}),
    )
    assert outcome == "idle"
    assert client.uploads == []

    client.terminal = True
    outcome, cursor = execute_tasks.run_execute_trace_sweep(
        client,
        recovery_store,
        (worker,),
        frozenset(),
        cursor,
    )
    assert outcome == "idle"
    assert client.uploads == []

    # Authority recovery atomically replaces the deferred bytes with a sealed
    # current generation before diagnostics may attempt immutable publication.
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=True,
    )
    outcome, cursor = execute_tasks.run_execute_trace_sweep(
        client,
        recovery_store,
        (worker,),
        frozenset(),
        cursor,
    )

    assert outcome == "success"
    assert len(client.uploads) == 1
    assert client.uploads[-1][0:2] == ("project", execution_id)
    assert list(spool.root.iterdir()) == []


def test_decide_trace_stays_unsealed_while_durable_journal_is_running(
    tmp_path,
    monkeypatch,
) -> None:
    execution_id = "00000000-0000-4000-8000-000000000124"
    identity = SimpleNamespace(
        execution_id=execution_id,
        project_epoch=7,
        generation=3,
    )
    durable_record = {
        "execution_id": execution_id,
        "project_epoch": 7,
        "generation": 3,
        "status": "running",
    }
    recovery_store = SimpleNamespace(
        root=tmp_path / "decision-recovery",
        load=lambda _project_id: durable_record,
    )

    def leave_running(*_args, trace_recorder, **_kwargs):
        trace_recorder.record_terminal("decide", "worker finished")
        return "heartbeat_pending"

    monkeypatch.setattr(decide_tasks, "_run_decide_task", leave_running)

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, *_args):
            cls.uploads.append(_args)
            return SimpleNamespace(ok=True, status_code=201)

    outcome = decide_tasks.run_decide_task(
        None,
        Client(),
        None,
        "project",
        _worker(),
        identity,
        "release",
        "commit",
        None,
        recovery_store,
    )

    assert outcome == "heartbeat_pending"
    assert Client.uploads == []
    records = pending_trace_spool_metadata(
        recovery_store.root / "execution-traces",
        execution_kind="decide",
    )
    assert len(records) == 1
    assert records[0]["execution_id"] == execution_id
    assert records[0]["sweep_ready"] is False


def test_diagnostic_trace_sweep_retries_sealed_decision_trace(tmp_path) -> None:
    root = tmp_path / "decision-recovery"
    recovery_store = SimpleNamespace(root=root)
    worker = _worker()
    execution_id = "00000000-0000-4000-8000-000000000118"
    recorder = TraceRecorder(worker)
    recorder.record_terminal("decide", "terminal")
    spool = TraceSpool(root / "execution-traces")
    spool.persist(
        recorder,
        execution_id=execution_id,
        execution_kind="decide",
        project_id="project",
        sweep_ready=True,
    )

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, project_id, uploaded_execution_id, content):
            cls.uploads.append((project_id, uploaded_execution_id, content))
            return SimpleNamespace(ok=True, status_code=201)

    execute_store = SimpleNamespace(root=tmp_path / "step-recovery")
    outcome, cursors = execute_tasks.run_diagnostic_trace_sweep(
        Client(), execute_store, recovery_store, (worker,), frozenset(),
    )

    assert outcome == "success"
    assert set(cursors) == {"decide", "execute"}
    assert Client.uploads[0][0:2] == ("project", execution_id)
    assert json.loads(Client.uploads[0][2])["execution_kind"] == "decide"
    assert list(spool.root.glob("*.trace")) == []


def test_trace_spool_transient_read_error_remains_retryable(
    tmp_path,
    monkeypatch,
) -> None:
    from cairn.dispatcher.runtime import execution_trace as trace_module

    spool = TraceSpool(tmp_path / "trace-spool")
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "done")
    spool.persist(
        recorder,
        execution_id="00000000-0000-4000-8000-000000000114",
        execution_kind="execute",
        project_id="project",
    )
    path = next(spool.root.glob("*.trace"))
    monkeypatch.setattr(
        trace_module,
        "_read_bounded_regular_file",
        lambda *_args: (_ for _ in ()).throw(PermissionError("temporarily locked")),
    )

    records = pending_trace_spool_metadata(
        spool.root, execution_kind="execute",
    )
    assert records == [{
        "execution_kind": "execute",
        "read_unavailable": True,
        "spool_cursor": path.name,
    }]
    assert path.exists()


def test_execute_trace_sweep_quarantines_bad_generation_without_starving_next(
    tmp_path,
) -> None:
    root = tmp_path / "step-recovery"
    recovery_store = SimpleNamespace(root=root)
    worker = _worker()
    spool = TraceSpool(root / "execution-traces")
    first_id = "00000000-0000-4000-8000-000000000096"
    first = TraceRecorder(worker)
    first.record_terminal("execute", "first")
    spool.persist(
        first,
        execution_id=first_id,
        execution_kind="execute",
        project_id="project",
    )
    first_path = next(
        path for path in spool.root.iterdir()
        if first_id.encode() in path.read_bytes()
    )
    with first_path.open("ab") as handle:
        handle.write(b"x")

    second_id = "00000000-0000-4000-8000-000000000098"
    second = TraceRecorder(worker)
    second.record_terminal("execute", "second")
    spool.persist(
        second,
        execution_id=second_id,
        execution_kind="execute",
        project_id="project",
    )

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, *_args):
            cls.uploads.append(_args)
            return SimpleNamespace(ok=True, status_code=201)

    outcome, _cursor = execute_tasks.run_execute_trace_sweep(
        Client(), recovery_store, (worker,), frozenset(),
    )
    assert outcome == "success"
    assert len(Client.uploads) == 1
    assert Client.uploads[0][1] == second_id
    assert not first_path.exists()


def test_execute_trace_sweep_retry_cursor_does_not_starve_later_record(
    tmp_path,
) -> None:
    root = tmp_path / "step-recovery"
    recovery_store = SimpleNamespace(root=root)
    worker = _worker()
    spool = TraceSpool(root / "execution-traces")
    execution_ids = [
        "00000000-0000-4000-8000-000000000101",
        "00000000-0000-4000-8000-000000000102",
    ]
    for execution_id in execution_ids:
        recorder = TraceRecorder(worker)
        recorder.record_terminal("execute", execution_id)
        spool.persist(
            recorder,
            execution_id=execution_id,
            execution_kind="execute",
            project_id="project",
        )
    ordered_ids = [
        json.loads(path.read_bytes().split(b"\n", 1)[0])["execution_id"]
        for path in sorted(spool.root.iterdir())
    ]

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, _project_id, execution_id, _content):
            cls.uploads.append(execution_id)
            return SimpleNamespace(
                ok=execution_id != ordered_ids[0],
                status_code=503 if execution_id == ordered_ids[0] else 201,
            )

    outcome, cursor = execute_tasks.run_execute_trace_sweep(
        Client(), recovery_store, (worker,), frozenset(),
    )

    assert outcome == "success"
    assert Client.uploads == ordered_ids
    assert cursor is not None
    assert len(list(spool.root.iterdir())) == 1


def test_execute_trace_sweep_retires_permanent_failures_and_missing_workers(
    tmp_path,
) -> None:
    root = tmp_path / "step-recovery"
    recovery_store = SimpleNamespace(root=root)
    worker = _worker()
    spool = TraceSpool(root / "execution-traces")

    def persist(execution_id: str) -> None:
        recorder = TraceRecorder(worker)
        recorder.record_terminal("execute", "done")
        spool.persist(
            recorder,
            execution_id=execution_id,
            execution_kind="execute",
            project_id="deleted-project",
        )

    missing_project_id = "00000000-0000-4000-8000-000000000112"
    persist(missing_project_id)

    class MissingProjectClient:
        @staticmethod
        def put_execution_trace(*_args):
            return SimpleNamespace(
                ok=False,
                status_code=404,
                data={"detail": "Execution not found"},
            )

    outcome, _cursor = execute_tasks.run_execute_trace_sweep(
        MissingProjectClient(),
        recovery_store,
        (worker,),
        frozenset(),
    )
    assert outcome == "discarded"
    assert list(spool.root.glob("*.trace")) == []

    missing_worker_id = "00000000-0000-4000-8000-000000000113"
    persist(missing_worker_id)
    outcome, _cursor = execute_tasks.run_execute_trace_sweep(
        object(),
        recovery_store,
        (),
        frozenset(),
    )
    assert outcome == "discarded"
    assert list(spool.root.glob("*.trace")) == []


def test_transient_restore_failure_suppresses_uncoordinated_upload(
    tmp_path,
    monkeypatch,
) -> None:
    root = tmp_path / "trace-spool"
    execution_id = "00000000-0000-4000-8000-000000000119"
    original = TraceRecorder(_worker())
    original.record_terminal("execute", "original")
    TraceSpool(root).persist(
        original,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )
    path = next(root.glob("*.trace"))
    original_record = path.read_bytes()
    monkeypatch.setattr(
        execution_trace_module,
        "_decode_trace_spool_record",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            PermissionError("sharing violation")
        ),
    )

    recorder = TraceRecorder(_worker())
    prepared = prepare_trace_spool_best_effort(
        recorder,
        root=root,
        execution_id=execution_id,
        execution_kind="execute",
    )
    recorder.record_terminal("execute", "new phase")

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, *_args):
            cls.uploads.append(_args)
            return SimpleNamespace(ok=True, status_code=201)

    assert not flush_trace_best_effort(
        Client(),
        project_id="project",
        execution_id=execution_id,
        execution_kind="execute",
        recorder=recorder,
        spool=prepared,
    )
    assert Client.uploads == []
    assert path.read_bytes() == original_record


def test_trace_publication_rejects_changed_restored_generation(
    tmp_path,
) -> None:
    root = tmp_path / "trace-spool"
    execution_id = "00000000-0000-4000-8000-000000000120"
    original = TraceRecorder(_worker())
    original.record_terminal("execute", "original")
    TraceSpool(root).persist(
        original,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )

    merged = TraceRecorder(_worker())
    prepared = prepare_trace_spool_best_effort(
        merged,
        root=root,
        execution_id=execution_id,
        execution_kind="execute",
    )
    assert isinstance(prepared, TraceSpool)
    replacement = TraceRecorder(_worker())
    replacement.record_terminal("execute", "replacement")
    TraceSpool(root).persist(
        replacement,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )
    merged.record_terminal("execute", "new phase")

    class Client:
        uploads = []

        @classmethod
        def put_execution_trace(cls, *_args):
            cls.uploads.append(_args)
            return SimpleNamespace(ok=True, status_code=201)

    assert not flush_trace_best_effort(
        Client(),
        project_id="project",
        execution_id=execution_id,
        execution_kind="execute",
        recorder=merged,
        spool=prepared,
    )
    assert Client.uploads == []
    pending = pending_trace_spool_metadata(root, execution_kind="execute")
    assert len(pending) == 1
    restored = TraceRecorder(_worker())
    assert TraceSpool(root).restore(
        restored,
        execution_id=execution_id,
        execution_kind="execute",
        generation=pending[0]["record_generation"],
    )
    assert [phase["cancel_reason"] for phase in json.loads(
        restored.to_bytes(
            execution_id=execution_id,
            execution_kind="execute",
        )
    )["phases"]] == ["replacement"]


def test_deferred_trace_reserve_retires_oldest_unsealed_record(
    tmp_path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        execution_trace_module, "MAX_UNSEALED_SPOOL_RECORDS", 2,
    )
    root = tmp_path / "trace-spool"
    spool = TraceSpool(root)
    execution_ids = [
        "00000000-0000-4000-8000-000000000121",
        "00000000-0000-4000-8000-000000000122",
        "00000000-0000-4000-8000-000000000123",
    ]
    for index, execution_id in enumerate(execution_ids):
        recorder = TraceRecorder(_worker())
        recorder.record_terminal("execute", str(index))
        spool.persist(
            recorder,
            execution_id=execution_id,
            execution_kind="execute",
            project_id="project",
            sweep_ready=False,
        )
        path = next(
            item for item in root.glob("*.trace")
            if execution_id.encode() in item.read_bytes()
        )
        os.utime(path, ns=(index + 1, index + 1))

    records = pending_trace_spool_metadata(root, execution_kind="execute")
    assert len(records) == 2
    assert {record["execution_id"] for record in records} == set(execution_ids[1:])
    assert all(record["sweep_ready"] is False for record in records)


def test_deferred_trace_reserve_fails_closed_when_classification_is_incomplete(
    tmp_path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        execution_trace_module, "MAX_UNSEALED_SPOOL_RECORDS", 2,
    )
    root = tmp_path / "trace-spool"
    spool = TraceSpool(root)
    for suffix in ("128", "129"):
        recorder = TraceRecorder(_worker())
        recorder.record_terminal("execute", suffix)
        spool.persist(
            recorder,
            execution_id=f"00000000-0000-4000-8000-000000000{suffix}",
            execution_kind="execute",
            project_id="project",
            sweep_ready=False,
        )
    blocked = next(root.glob("*.trace"))
    original = execution_trace_module._spool_record_readiness

    def fail_one(path):
        if path == blocked:
            raise PermissionError("sharing violation")
        return original(path)

    monkeypatch.setattr(execution_trace_module, "_spool_record_readiness", fail_one)
    next_recorder = TraceRecorder(_worker())
    next_recorder.record_terminal("execute", "next")
    with pytest.raises(OSError, match="capacity cannot be established"):
        spool.persist(
            next_recorder,
            execution_id="00000000-0000-4000-8000-000000000130",
            execution_kind="execute",
            project_id="project",
            sweep_ready=False,
        )
    assert len(list(root.glob("*.trace"))) == 2


def test_deferred_trace_reserve_rejects_a_header_with_broken_content(
    tmp_path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        execution_trace_module, "MAX_UNSEALED_SPOOL_RECORDS", 2,
    )
    root = tmp_path / "trace-spool"
    spool = TraceSpool(root)
    valid_id = "00000000-0000-4000-8000-000000000135"
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "valid")
    spool.persist(
        recorder,
        execution_id=valid_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )

    corrupt_id = "00000000-0000-4000-8000-000000000136"
    corrupt_path = execution_trace_module._trace_spool_path(
        root, corrupt_id, "execute",
    )
    header = {
        "version": 1,
        "project_id": "project",
        "execution_id": corrupt_id,
        "execution_kind": "execute",
        "worker_name": _worker().name,
        "content_sha256": hashlib.sha256(b"").hexdigest(),
        "sweep_ready": True,
    }
    corrupt_path.write_bytes(
        json.dumps(
            header,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8") + b"\n"
    )

    next_recorder = TraceRecorder(_worker())
    next_recorder.record_terminal("execute", "next")
    with pytest.raises(OSError, match="capacity cannot be established"):
        spool.persist(
            next_recorder,
            execution_id="00000000-0000-4000-8000-000000000137",
            execution_kind="execute",
            project_id="project",
            sweep_ready=False,
        )
    assert corrupt_path.exists()
    assert len(list(root.glob("*.trace"))) == 2


def test_deferred_trace_retirement_tries_past_an_undeletable_oldest_record(
    tmp_path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        execution_trace_module, "MAX_UNSEALED_SPOOL_RECORDS", 2,
    )
    root = tmp_path / "trace-spool"
    spool = TraceSpool(root)
    execution_ids = [
        "00000000-0000-4000-8000-000000000131",
        "00000000-0000-4000-8000-000000000132",
    ]
    paths: list[Path] = []
    for index, execution_id in enumerate(execution_ids):
        recorder = TraceRecorder(_worker())
        recorder.record_terminal("execute", execution_id)
        spool.persist(
            recorder,
            execution_id=execution_id,
            execution_kind="execute",
            project_id="project",
            sweep_ready=False,
        )
        path = next(
            item for item in root.glob("*.trace")
            if execution_id.encode() in item.read_bytes()
        )
        os.utime(path, ns=(index + 1, index + 1))
        paths.append(path)
    original_unlink = Path.unlink

    def fail_oldest(path, *args, **kwargs):
        if path == paths[0]:
            raise PermissionError("undeletable oldest")
        return original_unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", fail_oldest)
    next_id = "00000000-0000-4000-8000-000000000133"
    next_recorder = TraceRecorder(_worker())
    next_recorder.record_terminal("execute", next_id)
    spool.persist(
        next_recorder,
        execution_id=next_id,
        execution_kind="execute",
        project_id="project",
        sweep_ready=False,
    )

    records = pending_trace_spool_metadata(root, execution_kind="execute")
    assert {record["execution_id"] for record in records} == {
        execution_ids[0], next_id,
    }


def test_failed_abandoned_temporary_cleanup_does_not_starve_at_capacity(
    tmp_path,
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        execution_trace_module, "MAX_SPOOL_DIRECTORY_ENTRIES", 2,
    )
    monkeypatch.setattr(
        execution_trace_module, "MAX_SPOOL_AUXILIARY_ENTRIES", 1,
    )
    root = tmp_path / "trace-spool"
    spool = TraceSpool(root)
    execution_ids = [
        "00000000-0000-4000-8000-000000000138",
        "00000000-0000-4000-8000-000000000139",
    ]
    for execution_id in execution_ids:
        recorder = TraceRecorder(_worker())
        recorder.record_terminal("execute", "valid")
        spool.persist(
            recorder,
            execution_id=execution_id,
            execution_kind="execute",
            project_id="project",
        )
    (root / ".trace-stuck").mkdir()

    records = pending_trace_spool_metadata(root, execution_kind="execute")
    assert {record["execution_id"] for record in records} == set(execution_ids)
    assert (root / ".trace-stuck").is_dir()


def test_failed_invalid_record_quarantine_advances_cursor(
    tmp_path,
) -> None:
    root = tmp_path / "trace-spool"
    root.mkdir()
    invalid = root / "execute-!.trace"
    invalid.mkdir()
    execution_id = "00000000-0000-4000-8000-000000000125"
    recorder = TraceRecorder(_worker())
    recorder.record_terminal("execute", "valid")
    TraceSpool(root).persist(
        recorder,
        execution_id=execution_id,
        execution_kind="execute",
        project_id="project",
    )
    records = pending_trace_spool_metadata(
        root, execution_kind="execute", limit=1,
    )
    assert records == [{
        "execution_kind": "execute",
        "quarantine_failed": True,
        "spool_cursor": invalid.name,
    }]
    later = pending_trace_spool_metadata(
        root,
        execution_kind="execute",
        limit=1,
        cursor=records[0]["spool_cursor"],
    )
    assert later[0]["execution_id"] == execution_id


def test_unavailable_trace_spool_does_not_block_authoritative_execute(
    tmp_path,
    monkeypatch,
) -> None:
    root = tmp_path / "step-recovery"
    root.mkdir()
    (root / "execution-traces").write_text("not a directory", encoding="utf-8")
    recovery_store = SimpleNamespace(root=root)
    project = SimpleNamespace(project=SimpleNamespace(id="project"))
    identity = SimpleNamespace(execution_id="00000000-0000-4000-8000-000000000090")

    class Client:
        def __init__(self):
            self.uploads = []

        def put_execution_trace(self, project_id, uploaded_execution_id, content):
            self.uploads.append((project_id, uploaded_execution_id, content))
            return SimpleNamespace(ok=True, status_code=201)

    def authoritative_work(*_args, trace_recorder, **_kwargs):
        trace_recorder.record(
            "execute",
            ProcessResult(0, "{}\n", "", pipes_drained=True),
        )
        return "success"

    monkeypatch.setattr(execute_tasks, "_run_execute_task", authoritative_work)
    client = Client()
    outcome = execute_tasks.run_execute_task(
        None,
        client,
        None,
        project,
        "graph",
        None,
        _worker(),
        identity,
        "release",
        "commit",
        None,
        recovery_store=recovery_store,
    )

    assert outcome == "success"
    assert client.uploads == []


def test_terminal_trace_is_idempotent_immutable_and_revision_neutral(client: TestClient) -> None:
    project_id = _project(client, "terminal")
    _step_id, claim = _execute_claim(client, project_id, "terminal")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    content = _trace_bytes(execution_id, "execute")

    with db.get_conn() as conn:
        before = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
        ).fetchone()[0]
        conn.execute(
            "UPDATE executions SET status = 'cancelled', finished_at = '2026-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )
        conn.execute("UPDATE projects SET status = 'stopped' WHERE id = ?", (project_id,))

    first = _put(client, project_id, execution_id, content)
    assert first.status_code == 201, first.text
    assert first.headers["X-Rabbit-Trace-Replayed"] == "false"
    artifact = first.json()
    assert artifact["kind"] == "diagnostic"
    assert artifact["execution_id"] == execution_id
    assert artifact["redaction"] == "credentials_removed"
    assert artifact["media_type"] == EXECUTION_TRACE_MEDIA_TYPE

    replay = _put(client, project_id, execution_id, content)
    assert replay.status_code == 200
    assert replay.json() == artifact
    assert replay.headers["X-Rabbit-Trace-Replayed"] == "true"

    conflict = _put(
        client,
        project_id,
        execution_id,
        _trace_bytes(execution_id, "execute", result_text="different"),
    )
    assert conflict.status_code == 409
    listing = client.get(f"/projects/{project_id}/execution-traces")
    assert listing.status_code == 200
    assert listing.json() == [{
        "execution_id": execution_id,
        "execution_kind": "execute",
        "step_id": _step_id,
        "worker": "local-pi",
        "status": "cancelled",
        "started_at": None,
        "finished_at": "2026-01-01T00:00:00Z",
        "reason": None,
        "artifact_id": artifact["artifact_id"],
        "trace_created_at": artifact["created_at"],
        "byte_length": artifact["byte_length"],
        "sha256": artifact["sha256"],
    }]
    stored = client.get(f"/projects/{project_id}/executions/{execution_id}/trace")
    assert stored.status_code == 200
    assert stored.content == content
    assert stored.headers["content-type"] == EXECUTION_TRACE_MEDIA_TYPE
    assert stored.headers["cache-control"] == "private, no-store"

    with db.get_conn() as conn:
        after = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        after_event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
        ).fetchone()[0]
        fact_links = conn.execute(
            "SELECT COUNT(*) FROM fact_artifacts WHERE artifact_id = ?",
            (artifact["artifact_id"],),
        ).fetchone()[0]
    assert tuple(after) == tuple(before)
    assert after_event_count == event_count
    assert fact_links == 0

    corrupted = b"{}"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE artifacts SET content = ?, byte_length = ?, sha256 = ? WHERE artifact_id = ?",
            (
                corrupted,
                len(corrupted),
                hashlib.sha256(corrupted).hexdigest(),
                artifact["artifact_id"],
            ),
        )
    assert client.get(
        f"/projects/{project_id}/executions/{execution_id}/trace"
    ).status_code == 409


def test_decide_trace_is_supported_after_decision_is_terminal(client: TestClient) -> None:
    project_id = _project(client, "decide")
    claim = client.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "trace-decision-claim"},
        json={"worker": "local-pi", "trigger": "graph_changed"},
    )
    assert claim.status_code == 200, claim.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )

    response = _put(client, project_id, execution_id, _trace_bytes(execution_id, "decide"))

    assert response.status_code == 201, response.text
    assert response.json()["execution_id"] == execution_id


def test_trace_cannot_be_used_as_fact_authority(client: TestClient) -> None:
    project_id = _project(client, "no-authority")
    step_id, claim = _execute_claim(client, project_id, "no-authority")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    headers = {
        "Idempotency-Key": "reserved-trace-media",
        "X-Rabbit-Execution-Id": execution_id,
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    reserved = client.post(
        f"/projects/{project_id}/artifacts",
        headers=headers,
        json={
            "kind": "diagnostic",
            "media_type": EXECUTION_TRACE_MEDIA_TYPE,
            "content_base64": base64.b64encode(b"not-a-trace").decode(),
            "redaction": "credentials_removed",
            "provenance": None,
        },
    )
    assert reserved.status_code == 422

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )
    uploaded = _put(client, project_id, execution_id, _trace_bytes(execution_id, "execute"))
    assert uploaded.status_code == 201, uploaded.text
    # Recreate a current identity around the immutable stored diagnostic to exercise
    # the Fact media boundary rather than failing earlier on execution status.
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'running', finished_at = NULL WHERE execution_id = ?",
            (execution_id,),
        )
    headers = {
        "Idempotency-Key": "trace-fact",
        "X-Rabbit-Execution-Id": execution_id,
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }

    fact = client.post(
        f"/projects/{project_id}/steps/{step_id}/facts",
        headers=headers,
        json={
            "description": "must not be authorized by diagnostics",
            "kind": "observation",
            "source_fact_ids": [],
            "artifact_ids": [uploaded.json()["artifact_id"]],
        },
    )

    assert fact.status_code == 409
    assert "cannot authorize Facts" in fact.text


def test_trace_rejects_noncanonical_wrong_kind_and_oversize(client: TestClient) -> None:
    project_id = _project(client, "validation")
    _step_id, claim = _execute_claim(client, project_id, "validation")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    content = _trace_bytes(execution_id, "execute")

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET owner_actor = 'service:other' WHERE execution_id = ?",
            (execution_id,),
        )
    assert _put(client, project_id, execution_id, content).status_code == 403
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET owner_actor = 'service:dispatcher' WHERE execution_id = ?",
            (execution_id,),
        )

    active = _put(client, project_id, execution_id, content)
    assert active.status_code == 409
    assert "terminal" in active.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )

    pretty = json.dumps(json.loads(content), indent=2).encode()
    assert _put(client, project_id, execution_id, pretty).status_code == 422
    assert _put(client, project_id, execution_id, b'{"version":1,"version":1}').status_code == 422
    assert _put(client, project_id, execution_id, b'{"value":1e999}').status_code == 422

    def canonical(value) -> bytes:
        return json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")

    wrong_phase = json.loads(content)
    wrong_phase["phases"][0]["phase"] = "arbitrary"
    assert _put(client, project_id, execution_id, canonical(wrong_phase)).status_code == 422

    invalid_status = json.loads(content)
    invalid_status["phases"][0]["tools"][0]["status"] = []
    assert _put(client, project_id, execution_id, canonical(invalid_status)).status_code == 422

    too_many_lines = json.loads(content)
    too_many_lines["phases"][0]["event_lines"] = 4097
    assert _put(client, project_id, execution_id, canonical(too_many_lines)).status_code == 422

    oversized_field = json.loads(content)
    oversized_field["phases"][0]["tools"][0]["arguments"] = "x" * 1025
    assert _put(client, project_id, execution_id, canonical(oversized_field)).status_code == 422

    assert _put(client, project_id, execution_id, _trace_bytes(execution_id, "decide")).status_code == 422
    assert _put(client, project_id, execution_id, b"x" * (256 * 1024 + 1)).status_code == 413
    assert _put(client, project_id, execution_id, b'{"value":"\\ud800"}').status_code == 422
    wrong_type = client.put(
        f"/projects/{project_id}/executions/{execution_id}/trace",
        content=content,
        headers={"Content-Type": "application/json"},
    )
    assert wrong_type.status_code == 415


def test_dispatcher_retries_the_exact_trace_bytes_after_transport_failure(monkeypatch) -> None:
    project_id = "proj_001"
    execution_id = "00000000-0000-4000-8000-000000000001"
    content = b'{"canonical":"trace"}'
    metadata = {
        "artifact_id": execution_trace_artifact_id(execution_id),
        "project_id": project_id,
        "execution_id": execution_id,
        "kind": "diagnostic",
        "media_type": EXECUTION_TRACE_MEDIA_TYPE,
        "byte_length": len(content),
        "sha256": "0" * 64,
        "redaction": "credentials_removed",
        "provenance": None,
        "created_at": "2026-01-01T00:00:00Z",
    }

    class _Session:
        def __init__(self):
            self.calls = []

        def put(self, url, **kwargs):
            self.calls.append((url, kwargs))
            if len(self.calls) == 1:
                raise requests.ConnectionError("injected disconnect")
            payload = json.dumps(metadata).encode()
            return SimpleNamespace(
                status_code=201,
                headers=CaseInsensitiveDict({"Content-Type": "application/json"}),
                content=payload,
                text=payload.decode(),
            )

    session = _Session()
    client = CairnClient("http://server.invalid")
    monkeypatch.setattr(client, "_session", lambda: session)

    result = client.put_execution_trace(project_id, execution_id, content)

    assert result.status_code == 201
    assert result.uncertain is False
    assert len(session.calls) == 2
    assert session.calls[0][1]["data"] is content
    assert session.calls[1][1]["data"] is content
    assert all(call[1]["allow_redirects"] is False for call in session.calls)
