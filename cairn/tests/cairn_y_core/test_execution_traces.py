"""Shared trace fixtures for project-review contract tests.

Trace recovery tests were removed with the Execute journal state machine; these
helpers remain because project-review HTTP contracts use a terminal trace as
input evidence.
"""
from __future__ import annotations

import json

from fastapi.testclient import TestClient

from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.runtime.execution_trace import TraceRecorder
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.server.execution_traces import EXECUTION_TRACE_MEDIA_TYPE


def _worker() -> WorkerConfig:
    return WorkerConfig.model_validate({
        "name": "local-pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_API_KEY": "secret-api-value"},
    })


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
