from __future__ import annotations

from dataclasses import replace
import hashlib
import threading

import pytest

from cairn.dispatcher.protocol.client import ApiResult, ExecuteIdentity, ProtocolError
from cairn.dispatcher.tools import (
    ArtifactDraft,
    DEFAULT_TOOL_REGISTRY,
    ExecutionToolContext,
    FinishStepDraft,
    ObservationDraft,
    ReadArtifactDraft,
    ToolCall,
    ToolDispatcher,
    ToolRegistry,
    render_tool_prompt_summary,
    render_tool_schemas,
)
from cairn.server.models import ArtifactMetadata, Fact, Step


IDENTITY = ExecuteIdentity(
    execution_id="00000000-0000-4000-8000-000000000001",
    project_epoch=0,
    generation=1,
    lease_expires_at="2099-01-01T00:00:00Z",
)
NOW = "2026-01-01T00:00:00Z"


def context(**changes) -> ExecutionToolContext:
    values = {
        "project_id": "p001",
        "step_id": "s001",
        "identity": IDENTITY,
        "deadline_monotonic": 100.0,
        "max_calls": 8,
        "max_artifact_bytes": 1024,
        "max_result_bytes": 1024,
    }
    values.update(changes)
    return ExecutionToolContext(**values)


def artifact(content: bytes = b"evidence") -> ArtifactMetadata:
    return ArtifactMetadata(
        artifact_id="art_" + "1" * 32,
        project_id="p001",
        execution_id=IDENTITY.execution_id,
        kind="tool_output",
        media_type="text/plain",
        byte_length=len(content),
        sha256=hashlib.sha256(content).hexdigest(),
        redaction="none",
        provenance=None,
        created_at=NOW,
    )


def fact(artifact_id: str = "art_" + "1" * 32) -> Fact:
    return Fact(
        id="f001",
        description="observed",
        producer_step_id="s001",
        producer_execution_id=IDENTITY.execution_id,
        kind="observation",
        created_at=NOW,
        artifact_ids=[artifact_id],
    )


def step() -> Step:
    return Step(
        id="s001",
        from_=["origin"],
        to="f001",
        description="inspect",
        creator="decider",
        worker="worker",
        last_heartbeat_at=NOW,
        created_at=NOW,
        concluded_at=NOW,
    )


def publish_call(call_id: str = "call-1", content: bytes = b"evidence", description="observed") -> ToolCall:
    return ToolCall(
        call_id,
        "publish_observation",
        ObservationDraft(
            description=description,
            kind="observation",
            artifact=ArtifactDraft(content, "tool_output", "text/plain", "none"),
        ),
    )


class FakeClient:
    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.artifact_results: list[object] = [ApiResult(201, artifact())]
        self.fact_results: list[object] = [ApiResult(200, fact())]
        self.finish_results: list[object] = [ApiResult(200, step())]
        self.metadata: object = artifact()
        self.content: object = b"evidence"

    @staticmethod
    def _next(values):
        value = values.pop(0) if len(values) > 1 else values[0]
        if isinstance(value, BaseException):
            raise value
        return value

    def register_artifact(self, *args):
        self.calls.append(("artifact",) + args)
        return self._next(self.artifact_results)

    def publish_fact(self, *args):
        self.calls.append(("fact",) + args)
        return self._next(self.fact_results)

    def finish_step(self, *args):
        self.calls.append(("finish",) + args)
        return self._next(self.finish_results)

    def get_artifact_metadata(self, *args):
        self.calls.append(("metadata",) + args)
        if isinstance(self.metadata, BaseException):
            raise self.metadata
        return self.metadata

    def get_artifact_content(self, *args):
        self.calls.append(("content",) + args)
        if isinstance(self.content, BaseException):
            raise self.content
        return self.content


def dispatcher(client: FakeClient, ctx: ExecutionToolContext | None = None) -> ToolDispatcher:
    return ToolDispatcher(client, ctx or context(), monotonic=lambda: 1.0)  # type: ignore[arg-type]


def test_registry_is_deterministic_transport_neutral_and_changes_with_spec() -> None:
    assert [spec.name for spec in DEFAULT_TOOL_REGISTRY.specs] == [
        "finish_step", "publish_observation", "read_artifact",
    ]
    assert DEFAULT_TOOL_REGISTRY.sha256 == DEFAULT_TOOL_REGISTRY.sha256
    schemas = render_tool_schemas()
    schemas[0]["description"] = "mutated"
    assert render_tool_schemas()[0]["description"] != "mutated"
    assert all(spec.name in render_tool_prompt_summary() for spec in DEFAULT_TOOL_REGISTRY.specs)
    changed = replace(DEFAULT_TOOL_REGISTRY.specs[0], version="2")
    registry = ToolRegistry((changed,) + DEFAULT_TOOL_REGISTRY.specs[1:])
    assert registry.sha256 != DEFAULT_TOOL_REGISTRY.sha256


def test_successful_composite_order_keys_and_provenance_boundary() -> None:
    client = FakeClient()
    client.artifact_results = [ApiResult(201, artifact(b"raw secret bytes"))]
    result = dispatcher(client).invoke(publish_call(content=b"raw secret bytes"))

    assert result.status == "success" and result.fact.fact_id == "f001"
    assert [call[0] for call in client.calls] == ["artifact", "fact"]
    artifact_call, fact_call = client.calls
    assert artifact_call[6] is None
    assert artifact_call[-1] == result.artifact_key == result.artifact.key
    assert fact_call[-1] == result.fact_key == result.fact.key
    assert result.artifact_key != result.fact_key
    assert len(result.artifact_key) <= 128 and len(result.fact_key) <= 128
    assert "raw" not in result.artifact_key and "secret" not in result.diagnostic


def test_exact_keys_survive_restart_and_changed_input_is_locally_refused() -> None:
    first_client = FakeClient()
    second_client = FakeClient()
    call = publish_call()
    first = dispatcher(first_client).invoke(call)
    restarted = dispatcher(second_client)
    second = restarted.invoke(call)
    changed = restarted.invoke(publish_call(description="changed"))

    assert first.artifact_key == second.artifact_key
    assert first.fact_key == second.fact_key
    assert changed.status == "refusal"
    assert [item[0] for item in second_client.calls] == ["artifact", "fact"]


def test_artifact_success_fact_uncertain_retry_recovers_same_keys() -> None:
    client = FakeClient()
    client.fact_results = [ApiResult(0), ApiResult(200, fact())]
    tool = dispatcher(client)
    call = publish_call()

    uncertain = tool.invoke(call)
    recovered = tool.invoke(call)

    assert uncertain.status == "uncertain" and uncertain.artifact is not None
    assert uncertain.fact_key == recovered.fact_key
    assert recovered.status == "success"
    assert [item[0] for item in client.calls] == ["artifact", "fact", "artifact", "fact"]
    assert client.calls[0][-1] == client.calls[2][-1]
    assert client.calls[1][-1] == client.calls[3][-1]


def test_artifact_uncertain_stops_fact_and_definitive_rejection_refuses() -> None:
    uncertain_client = FakeClient()
    uncertain_client.artifact_results = [ApiResult(503)]
    uncertain = dispatcher(uncertain_client).invoke(publish_call())
    assert uncertain.status == "uncertain"
    assert [item[0] for item in uncertain_client.calls] == ["artifact"]

    rejected_client = FakeClient()
    rejected_client.artifact_results = [ApiResult(409)]
    rejected = dispatcher(rejected_client).invoke(publish_call())
    assert rejected.status == "refusal"


def test_call_budget_artifact_budget_deadline_and_cancel() -> None:
    client = FakeClient()
    tool = dispatcher(client, context(max_calls=1, max_artifact_bytes=7))
    assert tool.invoke(publish_call(content=b"12345678")).status == "refusal"
    assert tool.invoke(ToolCall("call-2", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))).status == "refusal"
    assert client.calls == []

    expired = ToolDispatcher(client, context(deadline_monotonic=1.0), monotonic=lambda: 1.0)  # type: ignore[arg-type]
    assert expired.invoke(publish_call()).status == "refusal"
    cancelled = threading.Event()
    cancelled.set()
    assert dispatcher(client, context(cancellation=cancelled)).invoke(publish_call()).status == "refusal"


def test_invalid_call_id_kind_policy_and_malformed_success() -> None:
    client = FakeClient()
    assert dispatcher(client).invoke(ToolCall("bad id", "read_artifact", ReadArtifactDraft("x"))).status == "refusal"
    inference = ToolCall(
        "inference",
        "publish_observation",
        ObservationDraft("derived", ArtifactDraft(b"x"), kind="inference"),
    )
    assert dispatcher(client).invoke(inference).status == "refusal"
    client.artifact_results = [ApiResult(201, {"artifact_id": "fake"})]
    assert dispatcher(client).invoke(publish_call()).status == "uncertain"


def test_finish_success_stable_key_and_rejection() -> None:
    call = ToolCall("finish-1", "finish_step", FinishStepDraft("f001"))
    first_client = FakeClient()
    second_client = FakeClient()
    first = dispatcher(first_client).invoke(call)
    second = dispatcher(second_client).invoke(call)
    assert first.status == "success" and first.step.outcome_fact_id == "f001"
    assert first.step_key == second.step_key and len(first.step_key) <= 128

    second_client.finish_results = [ApiResult(404)]
    assert dispatcher(second_client).invoke(call).status == "refusal"


def test_read_exact_bytes_and_refuses_oversize_without_truncation() -> None:
    call = ToolCall("read-1", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))
    client = FakeClient()
    result = dispatcher(client).invoke(call)
    assert result.status == "success" and result.content == b"evidence"
    assert [item[0] for item in client.calls] == ["metadata", "content"]

    oversized = FakeClient()
    oversized.metadata = artifact(b"123456789")
    refused = dispatcher(oversized, context(max_result_bytes=8)).invoke(call)
    assert refused.status == "refusal" and refused.content is None
    assert refused.artifact.byte_length == 9
    assert [item[0] for item in oversized.calls] == ["metadata"]


def test_read_error_mapping_integrity_and_total_result_budget() -> None:
    call1 = ToolCall("read-1", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))
    call2 = ToolCall("read-2", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))
    client = FakeClient()
    client.metadata = ProtocolError("missing", 404, "secret")
    assert dispatcher(client).invoke(call1).status == "refusal"
    client.metadata = ProtocolError("transport", 0, "credential")
    result = dispatcher(client).invoke(call1)
    assert result.status == "uncertain" and "credential" not in result.diagnostic

    budget_client = FakeClient()
    tool = dispatcher(budget_client, context(max_result_bytes=8))
    assert tool.invoke(call1).status == "success"
    assert tool.invoke(call2).status == "refusal"

    corrupt = FakeClient()
    corrupt.content = b"changed!"
    assert dispatcher(corrupt).invoke(call1).status == "uncertain"


def test_unexpected_exceptions_are_bounded_and_redacted() -> None:
    client = FakeClient()
    client.artifact_results = [RuntimeError("TOP-SECRET credential and body")]
    result = dispatcher(client).invoke(publish_call())
    assert result.status == "uncertain"
    assert "SECRET" not in result.diagnostic and len(result.diagnostic.encode()) <= 512
