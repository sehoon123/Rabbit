from __future__ import annotations

import hashlib
import os
from pathlib import Path
import sqlite3
import time

import pytest

from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.sessions.pi_sdk import decode_tool_call
from cairn.dispatcher.tools import (
    CaptureLocalObservationDraft,
    ExecutionToolContext,
    HostObservationLoadError,
    HostObservationResource,
    PublishArtifactObservationDraft,
    ToolCall,
    ToolDispatcher,
    ToolRecoveryStore,
    snapshot_task_input_resource,
)
from cairn.server.models import ArtifactMetadata, Fact
from conftest import make_execute_identity


NOW = "2026-01-01T00:00:00Z"
RAW = b'{"host":"bytes"}'
ARTIFACT_ID = "art_" + "a" * 32


class Client:
    def __init__(self, execution_id: str) -> None:
        self.execution_id = execution_id
        self.calls: list[str] = []
        self.metadata = ArtifactMetadata(
            artifact_id=ARTIFACT_ID,
            project_id="p001",
            execution_id=execution_id,
            kind="tool_output",
            media_type="application/json",
            byte_length=len(RAW),
            sha256=hashlib.sha256(RAW).hexdigest(),
            redaction="none",
            provenance=None,
            created_at=NOW,
        )

    @staticmethod
    def _guard(kwargs: dict) -> None:
        guard = kwargs.get("send_guard")
        if guard is not None:
            guard()

    def register_artifact(self, *_args, **kwargs):
        self._guard(kwargs)
        self.calls.append("artifact")
        return ApiResult(201, self.metadata)

    def get_artifact_metadata(self, *_args, **kwargs):
        self._guard(kwargs)
        self.calls.append("metadata")
        return self.metadata

    def publish_fact(self, _project, _step, description, kind, sources, artifacts, *_args, **kwargs):
        self._guard(kwargs)
        self.calls.append("fact")
        return ApiResult(200, Fact(
            id="f001",
            description=description,
            producer_step_id="s001",
            producer_execution_id=self.execution_id,
            kind=kind,
            source_fact_ids=sorted(sources),
            artifact_ids=artifacts,
            created_at=NOW,
        ))


def tool_context(*, resources=(), max_artifact_bytes=1024, max_result_bytes=1024):
    return ExecutionToolContext(
        project_id="p001",
        step_id="s001",
        identity=make_execute_identity(),
        deadline_monotonic=time.monotonic() + 60,
        max_calls=4,
        max_artifact_bytes=max_artifact_bytes,
        max_result_bytes=max_result_bytes,
        observation_resources=resources,
    )


def resource(content: bytes = RAW) -> HostObservationResource:
    return HostObservationResource(
        "task-input", content, "tool_output", "application/json", "none", 64 * 1024,
    )


def test_capture_then_publish_existing_keeps_raw_bytes_out_of_model_fact(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    client = Client(context.identity.execution_id)
    recovery = ToolRecoveryStore(tmp_path / "tools.sqlite")
    dispatcher = ToolDispatcher(client, context, recovery)

    captured = dispatcher.invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert captured.status == "success"
    assert captured.content == RAW
    assert captured.artifact is not None and captured.artifact.key == captured.artifact_key

    description = "model interpretation, deliberately not the host bytes"
    published = dispatcher.invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, description),
    ))
    assert published.status == "success" and published.fact is not None
    assert published.artifact is None and published.content is None and published.step is None
    assert client.calls == ["artifact", "metadata", "fact"]
    audit = recovery.audit_execution(context)
    capture_audit = next(call for call in audit.calls if call.tool_name == "capture_local_observation")
    assert capture_audit.artifact_bytes == len(RAW)
    assert capture_audit.result_bytes == len(RAW)
    assert capture_audit.stages == (("artifact", "confirmed"),)


def test_capture_missing_and_result_overbudget_refuse_before_remote_effect(tmp_path) -> None:
    missing_context = tool_context()
    missing_client = Client(missing_context.identity.execution_id)
    missing = ToolDispatcher(
        missing_client, missing_context, ToolRecoveryStore(tmp_path / "missing.sqlite"),
    ).invoke(ToolCall(
        "missing", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert missing.status == "refusal" and missing_client.calls == []

    bounded_context = tool_context(resources=(resource(),), max_result_bytes=len(RAW) - 1)
    bounded_client = Client(bounded_context.identity.execution_id)
    bounded = ToolDispatcher(
        bounded_client, bounded_context, ToolRecoveryStore(tmp_path / "bounded.sqlite"),
    ).invoke(ToolCall(
        "bounded", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert bounded.status == "refusal" and bounded_client.calls == []


def test_publish_existing_rejects_artifact_owned_by_another_execution(tmp_path) -> None:
    context = tool_context()
    client = Client("00000000-0000-4000-8000-000000000102")
    result = ToolDispatcher(
        client, context, ToolRecoveryStore(tmp_path / "owner.sqlite"),
    ).invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, "interpretation"),
    ))
    assert result.status == "refusal"
    assert client.calls == ["metadata"]


def test_new_calls_replay_same_keys_and_stop_before_effect(tmp_path) -> None:
    stopped_context = tool_context(resources=(resource(),))
    stopped_context = ExecutionToolContext(
        **{
            field: getattr(stopped_context, field)
            for field in (
                "project_id", "step_id", "identity", "deadline_monotonic", "max_calls",
                "max_artifact_bytes", "max_result_bytes", "observation_resources",
            )
        },
        cancellation=lambda: True,
    )
    stopped_client = Client(stopped_context.identity.execution_id)
    stopped = ToolDispatcher(
        stopped_client, stopped_context, ToolRecoveryStore(tmp_path / "stopped.sqlite"),
    ).invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert stopped.status == "refusal" and stopped_client.calls == []

    context = tool_context(resources=(resource(),))
    client = Client(context.identity.execution_id)
    recovery = ToolRecoveryStore(tmp_path / "replay.sqlite")
    dispatcher = ToolDispatcher(client, context, recovery)
    call = ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )
    first = dispatcher.invoke(call)
    replay = dispatcher.invoke(call)
    assert replay.status == "success" and replay.artifact == first.artifact
    assert recovery.audit_execution(context).charged_calls == 1
    assert client.calls == ["artifact", "artifact"]


def test_capture_and_publish_existing_recover_lost_responses_with_same_keys(tmp_path) -> None:
    context = tool_context(resources=(resource(),))

    class LostCapture(Client):
        sends = 0

        def register_artifact(self, *_args, **kwargs):
            self._guard(kwargs)
            self.calls.append(_args[-1])
            self.sends += 1
            return ApiResult(0) if self.sends == 1 else ApiResult(201, self.metadata)

    capture_client = LostCapture(context.identity.execution_id)
    capture = ToolDispatcher(
        capture_client, context, ToolRecoveryStore(tmp_path / "capture-loss.sqlite"),
    ).invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert capture.status == "success"
    assert len(capture_client.calls) == 2
    assert capture_client.calls[0] == capture_client.calls[1] == capture.artifact_key

    class LostFact(Client):
        sends = 0

        def publish_fact(self, project, step, description, kind, sources, artifacts, *args, **kwargs):
            self._guard(kwargs)
            self.calls.append(args[-1])
            self.sends += 1
            if self.sends == 1:
                return ApiResult(0)
            return ApiResult(200, Fact(
                id="f001", description=description, producer_step_id=step,
                producer_execution_id=self.execution_id, kind=kind,
                source_fact_ids=sorted(sources), artifact_ids=artifacts, created_at=NOW,
            ))

    fact_client = LostFact(context.identity.execution_id)
    published = ToolDispatcher(
        fact_client, context, ToolRecoveryStore(tmp_path / "fact-loss.sqlite"),
    ).invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, "interpreted"),
    ))
    assert published.status == "success"
    fact_keys = [item for item in fact_client.calls if item.startswith("td1-")]
    assert len(fact_keys) == 2 and fact_keys[0] == fact_keys[1] == published.fact_key


def test_corrupt_capture_recovery_refuses_effect(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    path = tmp_path / "corrupt.sqlite"
    client = Client(context.identity.execution_id)
    recovery = ToolRecoveryStore(path)
    dispatcher = ToolDispatcher(client, context, recovery)
    call = ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )
    assert dispatcher.invoke(call).status == "success"
    client.calls.clear()
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE tool_executions SET charged_result_bytes = charged_result_bytes + 1")
    result = dispatcher.invoke(call)
    assert result.status == "uncertain" and client.calls == []


def test_pi_bridge_additive_decode_and_strict_result_shapes() -> None:
    pi_id = "pi_" + "a" * 64
    captured = decode_tool_call(
        "execution", "capture_local_observation", pi_id, {"resource_id": "task-input"},
    )
    assert captured.arguments == CaptureLocalObservationDraft("task-input")
    published = decode_tool_call(
        "execution", "publish_artifact_observation", pi_id,
        {"artifact_id": ARTIFACT_ID, "description": "interpreted"},
    )
    assert published.arguments == PublishArtifactObservationDraft(ARTIFACT_ID, "interpreted")


def _task_input(root: Path, content: bytes = RAW) -> Path:
    path = root / ".rabbit" / "observations" / "task-input.json"
    path.parent.mkdir(parents=True)
    path.write_bytes(content)
    path.chmod(0o600)
    return path


def test_task_input_snapshot_is_absent_or_exact_private_regular_file(tmp_path) -> None:
    assert snapshot_task_input_resource(tmp_path) == ()
    path = _task_input(tmp_path)
    loaded = snapshot_task_input_resource(tmp_path)
    assert loaded == (resource(),)
    path.write_bytes(b"changed after snapshot")
    assert loaded[0].content == RAW


@pytest.mark.parametrize("case", ["symlink", "hardlink", "fifo", "permissions", "oversize"])
def test_task_input_snapshot_rejects_unsafe_sources(tmp_path, case) -> None:
    path = tmp_path / ".rabbit" / "observations" / "task-input.json"
    path.parent.mkdir(parents=True)
    if case == "symlink":
        target = tmp_path / "target"
        target.write_bytes(RAW)
        target.chmod(0o600)
        path.symlink_to(target)
    elif case == "hardlink":
        target = tmp_path / "target"
        target.write_bytes(RAW)
        target.chmod(0o600)
        os.link(target, path)
    elif case == "fifo":
        if not hasattr(os, "mkfifo"):
            pytest.skip("FIFO is unavailable")
        os.mkfifo(path, 0o600)
    elif case == "permissions":
        path.write_bytes(RAW)
        path.chmod(0o640)
    else:
        path.write_bytes(b"x" * (64 * 1024 + 1))
        path.chmod(0o600)
    with pytest.raises(HostObservationLoadError):
        snapshot_task_input_resource(tmp_path)


def test_task_input_snapshot_detects_change_during_single_read(tmp_path, monkeypatch) -> None:
    path = _task_input(tmp_path)
    original_read = os.read

    def changed_read(fd, size):
        content = original_read(fd, size)
        path.write_bytes(b"X" * len(RAW))
        path.chmod(0o600)
        return content

    monkeypatch.setattr(os, "read", changed_read)
    with pytest.raises(HostObservationLoadError, match="changed"):
        snapshot_task_input_resource(tmp_path)
