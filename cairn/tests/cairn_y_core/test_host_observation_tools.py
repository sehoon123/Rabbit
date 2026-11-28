from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
from pathlib import Path
import sqlite3
import time

import pytest

from cairn.dispatcher.protocol.client import ApiResult, ProtocolError
from cairn.dispatcher.sessions.pi_sdk import (
    PiSdkBridgeError,
    decode_tool_call,
    encode_tool_result,
)
from cairn.dispatcher.tools import (
    ArtifactDraft,
    ArtifactRef,
    CaptureLocalObservationDraft,
    ExecutionToolContext,
    FinishStepDraft,
    HostObservationLoadError,
    HostObservationResource,
    ObservationDraft,
    PublishArtifactObservationDraft,
    ToolCall,
    ToolResult,
    ToolDispatcher,
    ToolRecoveryConflict,
    ToolRecoveryStore,
    ToolRecoveryUnavailable,
    snapshot_task_input_resource,
)
from cairn.server.models import ArtifactMetadata, Fact, Step
from cairn.dispatcher.tools import resources as resource_loader
from conftest import make_execute_identity


NOW = "2026-01-01T00:00:00Z"
RAW = b'{"host":"bytes"}'
ARTIFACT_ID = "art_" + "a" * 32
CAPTURE_FINGERPRINT = hashlib.sha256(
    b'{"name":"capture_local_observation","resource_id":"task-input"}'
).hexdigest()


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

    def finish_step(self, _project, step_id, outcome_fact_id, *_args, **kwargs):
        self._guard(kwargs)
        self.calls.append("finish")
        return ApiResult(200, Step(
            id=step_id,
            from_=["origin"],
            to=outcome_fact_id,
            description="inspect",
            creator="decider",
            worker="worker",
            last_heartbeat_at=NOW,
            created_at=NOW,
            concluded_at=NOW,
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
    with sqlite3.connect(recovery.path) as conn:
        assert conn.execute(
            "SELECT calls.tool_name, stages.output_id FROM tool_stages AS stages "
            "JOIN tool_calls AS calls USING (execution_hash, call_hash) "
            "WHERE stages.state = 'confirmed' ORDER BY calls.tool_name"
        ).fetchall() == [
            ("capture_local_observation", ARTIFACT_ID),
            ("publish_artifact_observation", "f001"),
        ]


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
    audit = ToolRecoveryStore(tmp_path / "bounded.sqlite").audit_execution(bounded_context)
    assert audit.charged_calls == 0
    assert audit.charged_artifact_bytes == audit.charged_result_bytes == 0
    assert audit.calls == ()


def test_publish_existing_without_capture_refuses_before_metadata(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    client = Client(context.identity.execution_id)
    result = ToolDispatcher(
        client, context, ToolRecoveryStore(tmp_path / "uncaptured.sqlite"),
    ).invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, "interpretation"),
    ))
    assert result.status == "refusal"
    assert client.calls == []


def test_identical_model_artifact_is_not_a_capture_output(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    client = Client(context.identity.execution_id)
    dispatcher = ToolDispatcher(
        client, context, ToolRecoveryStore(tmp_path / "substitution.sqlite"),
    )
    model_artifact = dispatcher.invoke(ToolCall(
        "model-artifact",
        "publish_observation",
        ObservationDraft(
            "model-supplied copy",
            ArtifactDraft(RAW, "tool_output", "application/json", "none"),
        ),
    ))
    assert model_artifact.status == "success"
    client.calls.clear()
    substituted = dispatcher.invoke(ToolCall(
        "substitute",
        "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, "interpretation"),
    ))
    assert substituted.status == "refusal"
    assert client.calls == []


def test_capture_binding_survives_dispatcher_and_store_reopen(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    client = Client(context.identity.execution_id)
    path = tmp_path / "reopen.sqlite"
    captured = ToolDispatcher(client, context, ToolRecoveryStore(path)).invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert captured.status == "success"
    client.calls.clear()
    published = ToolDispatcher(client, context, ToolRecoveryStore(path)).invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(captured.artifact.artifact_id, "interpreted"),
    ))
    assert published.status == "success"
    assert client.calls == ["metadata", "fact"]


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


def test_distinct_capture_ids_are_fenced_after_send_authority(tmp_path) -> None:
    context = tool_context(
        resources=(resource(),), max_artifact_bytes=2 * len(RAW),
        max_result_bytes=2 * len(RAW),
    )
    client = Client(context.identity.execution_id)
    recovery = ToolRecoveryStore(tmp_path / "capture-fence.sqlite")
    dispatcher = ToolDispatcher(client, context, recovery)

    first = dispatcher.invoke(ToolCall(
        "capture-a", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    second = dispatcher.invoke(ToolCall(
        "capture-b", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))

    assert first.status == "success" and second.status == "refusal"
    assert client.calls == ["artifact"]
    audit = recovery.audit_execution(context)
    assert audit.charged_calls == 1
    assert [call.tool_name for call in audit.calls] == ["capture_local_observation"]


def test_distinct_capture_id_is_fenced_after_possibly_sent(tmp_path) -> None:
    context = tool_context(
        resources=(resource(),), max_artifact_bytes=2 * len(RAW),
        max_result_bytes=2 * len(RAW),
    )

    class UncertainCapture(Client):
        def register_artifact(self, *args, **kwargs):
            self._guard(kwargs)
            self.calls.append("artifact")
            return ApiResult(503)

    client = UncertainCapture(context.identity.execution_id)
    dispatcher = ToolDispatcher(
        client, context, ToolRecoveryStore(tmp_path / "capture-possible-fence.sqlite"),
    )
    first = dispatcher.invoke(ToolCall(
        "capture-a", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    second = dispatcher.invoke(ToolCall(
        "capture-b", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert first.status == "uncertain" and second.status == "refusal"
    assert client.calls == ["artifact", "artifact"]


def test_capture_send_authority_fences_admitted_exact_replay_serially(tmp_path) -> None:
    context = tool_context(
        resources=(resource(),), max_artifact_bytes=2 * len(RAW),
        max_result_bytes=2 * len(RAW),
    )
    recovery = ToolRecoveryStore(tmp_path / "capture-stage-fence.sqlite")
    recovery.open_execution(context)
    first = recovery.admit_call(
        context, "capture-a", "capture_local_observation", CAPTURE_FINGERPRINT,
        len(RAW), len(RAW),
    )
    second = recovery.admit_call(
        context, "capture-b", "capture_local_observation", CAPTURE_FINGERPRINT,
        len(RAW), len(RAW),
    )

    recovery.mark_stage_possible(context, second.call_hash, "artifact")
    with pytest.raises(ToolRecoveryConflict, match="capture authority"):
        recovery.mark_stage_possible(context, first.call_hash, "artifact")
    assert recovery.stage_state(context, first.call_hash, "artifact") is None


def test_capture_send_authority_is_granted_once_under_concurrency(tmp_path) -> None:
    context = tool_context(
        resources=(resource(),), max_artifact_bytes=2 * len(RAW),
        max_result_bytes=2 * len(RAW),
    )
    path = tmp_path / "capture-stage-race.sqlite"
    recovery = ToolRecoveryStore(path)
    recovery.open_execution(context)
    reservations = [
        recovery.admit_call(
            context, f"capture-{index}", "capture_local_observation", CAPTURE_FINGERPRINT,
            len(RAW), len(RAW),
        )
        for index in range(2)
    ]

    def claim(call_hash: str) -> str:
        try:
            ToolRecoveryStore(path).mark_stage_possible(context, call_hash, "artifact")
            return "granted"
        except ToolRecoveryConflict:
            return "fenced"

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(claim, [item.call_hash for item in reservations]))
    assert sorted(outcomes) == ["fenced", "granted"]
    audit = recovery.audit_execution(context)
    assert sum(
        call.stages == (("artifact", "possibly_sent"),) for call in audit.calls
    ) == 1


def test_loaded_recovery_rejects_multiple_capture_authorities(tmp_path) -> None:
    context = tool_context(
        resources=(resource(),), max_artifact_bytes=2 * len(RAW),
        max_result_bytes=2 * len(RAW),
    )
    path = tmp_path / "multiple-capture-authorities.sqlite"
    recovery = ToolRecoveryStore(path)
    recovery.open_execution(context)
    reservations = [
        recovery.admit_call(
            context, f"capture-{index}", "capture_local_observation", CAPTURE_FINGERPRINT,
            len(RAW), len(RAW),
        )
        for index in range(2)
    ]
    with sqlite3.connect(path) as conn:
        execution_hash = recovery._execution_hash(context)
        conn.executemany(
            "INSERT INTO tool_stages VALUES (?, ?, 'artifact', 'confirmed', ?)",
            [
                (execution_hash, reservations[0].call_hash, "art_" + "a" * 32),
                (execution_hash, reservations[1].call_hash, "art_" + "b" * 32),
            ],
        )
    with pytest.raises(ToolRecoveryUnavailable, match="multiple capture"):
        recovery.audit_execution(context)


def test_definitively_rejected_capture_allows_a_new_call_id(tmp_path) -> None:
    context = tool_context(
        resources=(resource(),), max_artifact_bytes=2 * len(RAW),
        max_result_bytes=2 * len(RAW),
    )

    class RejectOnce(Client):
        attempts = 0

        def register_artifact(self, *args, **kwargs):
            self._guard(kwargs)
            self.calls.append("artifact")
            self.attempts += 1
            return ApiResult(409) if self.attempts == 1 else ApiResult(201, self.metadata)

    client = RejectOnce(context.identity.execution_id)
    dispatcher = ToolDispatcher(
        client, context, ToolRecoveryStore(tmp_path / "capture-rejected.sqlite"),
    )
    rejected = dispatcher.invoke(ToolCall(
        "capture-a", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    captured = dispatcher.invoke(ToolCall(
        "capture-b", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))

    assert rejected.status == "refusal" and captured.status == "success"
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

    fact_path = tmp_path / "fact-loss.sqlite"
    seed_client = Client(context.identity.execution_id)
    assert ToolDispatcher(
        seed_client, context, ToolRecoveryStore(fact_path),
    ).invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )).status == "success"
    fact_client = LostFact(context.identity.execution_id)
    published = ToolDispatcher(
        fact_client, context, ToolRecoveryStore(fact_path),
    ).invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, "interpreted"),
    ))
    assert published.status == "success"
    fact_keys = [item for item in fact_client.calls if item.startswith("td1-")]
    assert len(fact_keys) == 2 and fact_keys[0] == fact_keys[1] == published.fact_key


def test_wrong_capture_artifact_id_never_creates_binding(tmp_path) -> None:
    context = tool_context(resources=(resource(),))

    class WrongId(Client):
        def __init__(self, execution_id: str) -> None:
            super().__init__(execution_id)
            self.metadata = self.metadata.model_copy(update={"artifact_id": "artifact-not-canonical"})

    client = WrongId(context.identity.execution_id)
    path = tmp_path / "wrong-id.sqlite"
    captured = ToolDispatcher(client, context, ToolRecoveryStore(path)).invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert captured.status == "uncertain"
    client.calls.clear()
    published = ToolDispatcher(client, context, ToolRecoveryStore(path)).invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, "interpreted"),
    ))
    assert published.status == "refusal" and client.calls == []


def test_context_rejects_nonliteral_resource_id(tmp_path) -> None:
    context = tool_context(resources=(HostObservationResource(
        "task‐input", RAW, "tool_output", "application/json", "none", 64 * 1024,
    ),))
    with pytest.raises(ValueError, match="context"):
        ToolDispatcher(
            Client(context.identity.execution_id),
            context,
            ToolRecoveryStore(tmp_path / "unicode-resource.sqlite"),
        )


def test_resource_finish_requires_confirmed_publication_fact(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    client = Client(context.identity.execution_id)
    dispatcher = ToolDispatcher(
        client, context, ToolRecoveryStore(tmp_path / "finish-binding.sqlite"),
    )
    legacy = dispatcher.invoke(ToolCall(
        "legacy",
        "publish_observation",
        ObservationDraft(
            "legacy fact",
            ArtifactDraft(RAW, "tool_output", "application/json", "none"),
        ),
    ))
    assert legacy.status == "success" and legacy.fact is not None
    client.calls.clear()
    refused = dispatcher.invoke(ToolCall(
        "finish", "finish_step", FinishStepDraft(legacy.fact.fact_id),
    ))
    assert refused.status == "refusal" and client.calls == []


def test_resource_finish_rejects_unrelated_fact_after_valid_publication(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    client = Client(context.identity.execution_id)
    dispatcher = ToolDispatcher(
        client, context, ToolRecoveryStore(tmp_path / "unrelated-finish.sqlite"),
    )
    captured = dispatcher.invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    published = dispatcher.invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(captured.artifact.artifact_id, "interpreted"),
    ))
    assert published.status == "success" and published.fact.fact_id == "f001"
    client.calls.clear()
    unrelated = dispatcher.invoke(ToolCall(
        "finish", "finish_step", FinishStepDraft("f002"),
    ))
    invalid = dispatcher.invoke(ToolCall(
        "finish-origin", "finish_step", FinishStepDraft("origin"),
    ))
    assert unrelated.status == invalid.status == "refusal" and client.calls == []


def test_no_resource_finish_keeps_legacy_behavior(tmp_path) -> None:
    context = tool_context()
    client = Client(context.identity.execution_id)
    finished = ToolDispatcher(
        client, context, ToolRecoveryStore(tmp_path / "legacy-finish.sqlite"),
    ).invoke(ToolCall("finish", "finish_step", FinishStepDraft("f001")))
    assert finished.status == "success" and client.calls == ["finish"]


def test_lost_fact_response_then_metadata_404_stays_uncertain(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    path = tmp_path / "metadata-loss.sqlite"
    seed = Client(context.identity.execution_id)
    dispatcher = ToolDispatcher(seed, context, ToolRecoveryStore(path))
    assert dispatcher.invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )).status == "success"

    class LostFact(Client):
        def publish_fact(self, *_args, **kwargs):
            self._guard(kwargs)
            self.calls.append("fact")
            return ApiResult(0)

    call = ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, "interpreted"),
    )
    lost = ToolDispatcher(
        LostFact(context.identity.execution_id), context, ToolRecoveryStore(path),
    ).invoke(call)
    assert lost.status == "uncertain"

    class MissingMetadata(Client):
        def get_artifact_metadata(self, *_args, **kwargs):
            self._guard(kwargs)
            self.calls.append("metadata")
            raise ProtocolError("missing", 404, "missing")

    missing = MissingMetadata(context.identity.execution_id)
    replay = ToolDispatcher(missing, context, ToolRecoveryStore(path)).invoke(call)
    assert replay.status == "uncertain" and missing.calls == ["metadata"]


def test_capture_confirmation_withholds_content_after_stop(tmp_path) -> None:
    stopped = False
    base = tool_context(resources=(resource(),))
    context = ExecutionToolContext(
        project_id=base.project_id,
        step_id=base.step_id,
        identity=base.identity,
        deadline_monotonic=base.deadline_monotonic,
        max_calls=base.max_calls,
        max_artifact_bytes=base.max_artifact_bytes,
        max_result_bytes=base.max_result_bytes,
        cancellation=lambda: stopped,
        observation_resources=base.observation_resources,
    )

    class StopAfterRegistration(Client):
        def register_artifact(self, *args, **kwargs):
            nonlocal stopped
            response = super().register_artifact(*args, **kwargs)
            stopped = True
            return response

    path = tmp_path / "post-confirm-stop.sqlite"
    result = ToolDispatcher(
        StopAfterRegistration(context.identity.execution_id),
        context,
        ToolRecoveryStore(path),
    ).invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    assert result.status == "uncertain"
    assert result.content is None and result.artifact is None
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT state, output_id FROM tool_stages WHERE stage = 'artifact'"
        ).fetchone() == ("confirmed", ARTIFACT_ID)


def test_stopped_lock_missing_and_overbudget_capture_always_return_envelope(tmp_path) -> None:
    for name, context in (
        ("missing", tool_context()),
        ("overbudget", tool_context(resources=(resource(),), max_artifact_bytes=1)),
    ):
        client = Client(context.identity.execution_id)
        dispatcher = ToolDispatcher(
            client, context, ToolRecoveryStore(tmp_path / f"{name}.sqlite"),
        )
        assert dispatcher._lock.acquire(blocking=False)
        try:
            result = dispatcher._lock_stopped_result(ToolCall(
                name,
                "capture_local_observation",
                CaptureLocalObservationDraft("task-input"),
            ))
        finally:
            dispatcher._lock.release()
        assert type(result) is ToolResult and result.status == "refusal"


@pytest.mark.parametrize(
    ("column", "value"),
    [("stage", "fact"), ("output_id", "f001")],
)
def test_schema_valid_wrong_capture_stage_or_output_fails_closed(
    tmp_path, column: str, value: str,
) -> None:
    context = tool_context(resources=(resource(),))
    path = tmp_path / f"wrong-{column}.sqlite"
    client = Client(context.identity.execution_id)
    call = ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )
    dispatcher = ToolDispatcher(client, context, ToolRecoveryStore(path))
    assert dispatcher.invoke(call).status == "success"
    client.calls.clear()
    with sqlite3.connect(path) as conn:
        conn.execute(f"UPDATE tool_stages SET {column} = ?", (value,))
    result = dispatcher.invoke(call)
    assert result.status == "uncertain" and client.calls == []
    with pytest.raises(ToolRecoveryUnavailable):
        ToolDispatcher(client, context, ToolRecoveryStore(path))


def test_wrong_capture_fingerprint_blocks_fresh_publication_before_read_or_write(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    path = tmp_path / "wrong-capture-fingerprint.sqlite"
    client = Client(context.identity.execution_id)
    dispatcher = ToolDispatcher(client, context, ToolRecoveryStore(path))
    assert dispatcher.invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )).status == "success"
    client.calls.clear()
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE tool_calls SET input_fingerprint = ? "
            "WHERE tool_name = 'capture_local_observation'",
            ("b" * 64,),
        )

    result = dispatcher.invoke(ToolCall(
        "fresh-publication", "publish_artifact_observation",
        PublishArtifactObservationDraft(ARTIFACT_ID, "interpreted"),
    ))
    assert result.status == "uncertain" and client.calls == []


def test_deleted_capture_stage_invalidates_publication_and_blocks_fresh_finish(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    path = tmp_path / "deleted-capture-stage.sqlite"
    client = Client(context.identity.execution_id)
    dispatcher = ToolDispatcher(client, context, ToolRecoveryStore(path))
    captured = dispatcher.invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    published = dispatcher.invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(captured.artifact.artifact_id, "interpreted"),
    ))
    assert published.status == "success"
    client.calls.clear()
    with sqlite3.connect(path) as conn:
        conn.execute(
            "DELETE FROM tool_stages WHERE stage = 'artifact' AND call_hash = ?",
            (ToolRecoveryStore.call_hash("capture"),),
        )

    finish = dispatcher.invoke(ToolCall(
        "fresh-finish", "finish_step", FinishStepDraft(published.fact.fact_id),
    ))
    assert finish.status == "uncertain" and client.calls == []
    with pytest.raises(ToolRecoveryUnavailable):
        ToolRecoveryStore(path).audit_execution(context)


@pytest.mark.parametrize("invalid_fact_id", ["f²²²", "f" + "9" * 5000])
def test_corrupt_persisted_fact_ids_keep_exact_replay_uncertain(
    tmp_path, invalid_fact_id: str,
) -> None:
    context = tool_context(resources=(resource(),))
    path = tmp_path / "corrupt-fact-id.sqlite"
    client = Client(context.identity.execution_id)
    dispatcher = ToolDispatcher(client, context, ToolRecoveryStore(path))
    captured = dispatcher.invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    call = ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(captured.artifact.artifact_id, "interpreted"),
    )
    assert dispatcher.invoke(call).status == "success"
    client.calls.clear()
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE tool_stages SET output_id = ? WHERE stage = 'fact'",
            (invalid_fact_id,),
        )

    replay = dispatcher.invoke(call)
    assert replay.status == "uncertain" and client.calls == []


def test_wrong_confirmed_publication_fact_output_fails_closed(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    path = tmp_path / "wrong-fact-output.sqlite"
    client = Client(context.identity.execution_id)
    dispatcher = ToolDispatcher(client, context, ToolRecoveryStore(path))
    captured = dispatcher.invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    ))
    call = ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(captured.artifact.artifact_id, "interpreted"),
    )
    assert dispatcher.invoke(call).status == "success"
    client.calls.clear()
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE tool_stages SET output_id = ? WHERE stage = 'fact'",
            (ARTIFACT_ID,),
        )
    result = dispatcher.invoke(call)
    assert result.status == "uncertain" and client.calls == []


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


def test_capture_reservation_and_duplicate_outputs_fail_closed(tmp_path) -> None:
    context = tool_context(resources=(resource(),))
    path = tmp_path / "capture-integrity.sqlite"
    client = Client(context.identity.execution_id)
    recovery = ToolRecoveryStore(path)
    dispatcher = ToolDispatcher(client, context, recovery)
    assert dispatcher.invoke(ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )).status == "success"
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE tool_calls SET artifact_bytes = artifact_bytes + 1, "
            "result_bytes = result_bytes + 1 WHERE tool_name = 'capture_local_observation'"
        )
        conn.execute(
            "UPDATE tool_executions SET charged_artifact_bytes = charged_artifact_bytes + 1, "
            "charged_result_bytes = charged_result_bytes + 1"
        )
    with pytest.raises(ToolRecoveryUnavailable):
        recovery.audit_execution(context)

    duplicate_path = tmp_path / "duplicate-output.sqlite"
    duplicate = ToolRecoveryStore(duplicate_path)
    duplicate_dispatcher = ToolDispatcher(
        Client(context.identity.execution_id), context, duplicate,
    )
    assert duplicate_dispatcher.invoke(ToolCall(
        "one", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )).status == "success"
    with sqlite3.connect(duplicate_path) as conn:
        execution_hash = duplicate._execution_hash(context)
        second_hash = duplicate.call_hash("two")
        conn.execute(
            "INSERT INTO tool_calls VALUES (?, ?, 'capture_local_observation', ?, ?, ?)",
            (execution_hash, second_hash, CAPTURE_FINGERPRINT, len(RAW), len(RAW)),
        )
        conn.execute(
            "INSERT INTO tool_stages VALUES (?, ?, 'artifact', 'confirmed', ?)",
            (execution_hash, second_hash, ARTIFACT_ID),
        )
        conn.execute(
            "UPDATE tool_executions SET charged_calls = charged_calls + 1, "
            "charged_artifact_bytes = charged_artifact_bytes + ?, "
            "charged_result_bytes = charged_result_bytes + ?",
            (len(RAW), len(RAW)),
        )
    with pytest.raises(ToolRecoveryUnavailable):
        duplicate.audit_execution(context)


@pytest.mark.parametrize(
    ("tool_name", "stage", "output_id"),
    [
        ("capture_local_observation", "artifact", ARTIFACT_ID),
        ("publish_artifact_observation", "fact", "f001"),
    ],
)
def test_output_bindings_require_possibly_sent_transition(
    tmp_path, tool_name: str, stage: str, output_id: str,
) -> None:
    context = tool_context(resources=(resource(),))
    recovery = ToolRecoveryStore(tmp_path / f"{tool_name}.sqlite")
    recovery.open_execution(context)
    reservation = recovery.admit_call(
        context,
        "call",
        tool_name,
        CAPTURE_FINGERPRINT if tool_name == "capture_local_observation" else "a" * 64,
        len(RAW) if tool_name == "capture_local_observation" else None,
        len(RAW) if tool_name == "capture_local_observation" else None,
    )
    with pytest.raises(ToolRecoveryConflict):
        recovery.confirm_stage(context, reservation.call_hash, stage, output_id)
    assert recovery.resolve_stage_rejection(
        context, reservation.call_hash, stage, had_prior_uncertainty=False,
    )
    with pytest.raises(ToolRecoveryConflict):
        recovery.confirm_stage(context, reservation.call_hash, stage, output_id)


def test_capture_stop_immediately_after_admission_is_stage_aware(tmp_path, monkeypatch) -> None:
    cancelled = False
    base = tool_context(resources=(resource(),))
    context = ExecutionToolContext(
        project_id=base.project_id,
        step_id=base.step_id,
        identity=base.identity,
        deadline_monotonic=base.deadline_monotonic,
        max_calls=base.max_calls,
        max_artifact_bytes=base.max_artifact_bytes,
        max_result_bytes=base.max_result_bytes,
        cancellation=lambda: cancelled,
        observation_resources=base.observation_resources,
    )
    path = tmp_path / "capture-admission-stop.sqlite"
    client = Client(context.identity.execution_id)
    recovery = ToolRecoveryStore(path)
    dispatcher = ToolDispatcher(client, context, recovery)
    call = ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )
    assert dispatcher.invoke(call).status == "success"
    client.calls.clear()
    original_admit = recovery.admit_call

    def stop_after_admit(*args, **kwargs):
        nonlocal cancelled
        reservation = original_admit(*args, **kwargs)
        cancelled = True
        return reservation

    monkeypatch.setattr(recovery, "admit_call", stop_after_admit)
    replay = dispatcher.invoke(call)
    assert replay.status == "uncertain" and client.calls == []


def test_capture_deadline_immediately_after_admission_is_stage_aware(
    tmp_path, monkeypatch,
) -> None:
    expired = False
    base = tool_context(resources=(resource(),))
    context = ExecutionToolContext(
        project_id=base.project_id,
        step_id=base.step_id,
        identity=base.identity,
        deadline_monotonic=100.0,
        max_calls=base.max_calls,
        max_artifact_bytes=base.max_artifact_bytes,
        max_result_bytes=base.max_result_bytes,
        observation_resources=base.observation_resources,
    )
    client = Client(context.identity.execution_id)
    recovery = ToolRecoveryStore(tmp_path / "capture-admission-deadline.sqlite")
    dispatcher = ToolDispatcher(
        client, context, recovery, monotonic=lambda: 101.0 if expired else 1.0,
    )
    call = ToolCall(
        "capture", "capture_local_observation", CaptureLocalObservationDraft("task-input"),
    )
    assert dispatcher.invoke(call).status == "success"
    client.calls.clear()
    original_admit = recovery.admit_call

    def expire_after_admit(*args, **kwargs):
        nonlocal expired
        reservation = original_admit(*args, **kwargs)
        expired = True
        return reservation

    monkeypatch.setattr(recovery, "admit_call", expire_after_admit)
    replay = dispatcher.invoke(call)
    assert replay.status == "uncertain" and client.calls == []


def test_pi_bridge_additive_decode_and_strict_result_shapes() -> None:
    pi_id = "pi_" + "a" * 64
    captured = decode_tool_call(
        "execution", "capture_local_observation", pi_id, {"resource_id": "task-input"},
    )
    assert captured.arguments == CaptureLocalObservationDraft("task-input")
    for resource_id in ("task‐input", "task_input", "TASK-INPUT"):
        with pytest.raises(PiSdkBridgeError, match="invalid_tool_arguments"):
            decode_tool_call(
                "execution", "capture_local_observation", pi_id,
                {"resource_id": resource_id},
            )
    published = decode_tool_call(
        "execution", "publish_artifact_observation", pi_id,
        {"artifact_id": ARTIFACT_ID, "description": "interpreted"},
    )
    assert published.arguments == PublishArtifactObservationDraft(ARTIFACT_ID, "interpreted")

    valid = ToolResult(
        "capture",
        "capture_local_observation",
        "success",
        "captured",
        artifact=ArtifactRef(
            ARTIFACT_ID,
            "tool_output",
            "application/json",
            len(RAW),
            hashlib.sha256(RAW).hexdigest(),
            "key",
        ),
        content=RAW,
        artifact_key="key",
    )
    assert encode_tool_result(valid, 1)["content_base64"] is not None
    with pytest.raises(PiSdkBridgeError, match="invalid_tool_result"):
        encode_tool_result(
            ToolResult(
                **{
                    field: getattr(valid, field)
                    for field in valid.__dataclass_fields__
                    if field != "artifact"
                },
                artifact=ArtifactRef(
                    "art_" + "A" * 32,
                    "tool_output",
                    "application/json",
                    len(RAW),
                    hashlib.sha256(RAW).hexdigest(),
                    "key",
                ),
            ),
            1,
        )
    for invalid_key in ("", "x" * 257, "\ud800", 123):
        with pytest.raises(PiSdkBridgeError, match="invalid_tool_result"):
            encode_tool_result(
                ToolResult(
                    "capture", "capture_local_observation", "success", "captured",
                    artifact=ArtifactRef(
                        ARTIFACT_ID, "tool_output", "application/json", len(RAW),
                        hashlib.sha256(RAW).hexdigest(), invalid_key,  # type: ignore[arg-type]
                    ),
                    content=RAW,
                    artifact_key=invalid_key,  # type: ignore[arg-type]
                ),
                1,
            )
    oversized = b"x" * (64 * 1024 + 1)
    with pytest.raises(PiSdkBridgeError, match="invalid_tool_result"):
        encode_tool_result(
            ToolResult(
                "capture",
                "capture_local_observation",
                "success",
                "captured",
                artifact=ArtifactRef(
                    ARTIFACT_ID,
                    "tool_output",
                    "application/octet-stream",
                    len(oversized),
                    hashlib.sha256(oversized).hexdigest(),
                    "key",
                ),
                content=oversized,
                artifact_key="key",
            ),
            1,
        )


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


def test_task_input_root_replacement_by_symlink_during_open_fails_closed(
    tmp_path, monkeypatch,
) -> None:
    root = tmp_path / "project"
    _task_input(root)
    attacker = tmp_path / "attacker"
    _task_input(attacker, b'{"attacker":true}')
    moved = tmp_path / "project-original"
    original_open = os.open
    replaced = False

    def replacing_open(target, flags, *args, **kwargs):
        nonlocal replaced
        if not replaced and Path(target) == root and kwargs.get("dir_fd") is None:
            replaced = True
            root.rename(moved)
            root.symlink_to(attacker, target_is_directory=True)
        return original_open(target, flags, *args, **kwargs)

    monkeypatch.setattr(resource_loader, "_supports_posix_snapshot", lambda: True)
    monkeypatch.setattr(os, "open", replacing_open)
    with pytest.raises(HostObservationLoadError):
        snapshot_task_input_resource(root)


def test_task_input_file_disappearance_after_stat_fails_closed(tmp_path, monkeypatch) -> None:
    path = _task_input(tmp_path)
    original_open = os.open

    def disappearing_open(target, flags, *args, **kwargs):
        if target == "task-input.json" and kwargs.get("dir_fd") is not None:
            path.unlink()
        return original_open(target, flags, *args, **kwargs)

    monkeypatch.setattr(resource_loader, "_supports_posix_snapshot", lambda: True)
    monkeypatch.setattr(os, "open", disappearing_open)
    with pytest.raises(HostObservationLoadError, match="disappeared"):
        snapshot_task_input_resource(tmp_path)


def test_task_input_intermediate_disappearance_after_stat_fails_closed(
    tmp_path, monkeypatch,
) -> None:
    _task_input(tmp_path)
    observations = tmp_path / ".rabbit" / "observations"
    moved = tmp_path / ".rabbit" / "moved"
    original_open = os.open

    def disappearing_open(target, flags, *args, **kwargs):
        if target == "observations" and kwargs.get("dir_fd") is not None:
            observations.rename(moved)
        return original_open(target, flags, *args, **kwargs)

    monkeypatch.setattr(resource_loader, "_supports_posix_snapshot", lambda: True)
    monkeypatch.setattr(os, "open", disappearing_open)
    with pytest.raises(HostObservationLoadError, match="disappeared"):
        snapshot_task_input_resource(tmp_path)


def test_unsupported_loader_rejects_dangling_intermediate_and_vanished_root(
    tmp_path, monkeypatch,
) -> None:
    monkeypatch.setattr(resource_loader, "_supports_posix_snapshot", lambda: False)
    dangling = tmp_path / "dangling"
    dangling.mkdir()
    (dangling / ".rabbit").symlink_to(dangling / "missing", target_is_directory=True)
    with pytest.raises(HostObservationLoadError, match="unsafe"):
        snapshot_task_input_resource(dangling)

    vanished = tmp_path / "vanished"
    with pytest.raises(HostObservationLoadError, match="absence"):
        snapshot_task_input_resource(vanished)


def test_unsupported_absence_rejects_move_aside_and_restore_during_leaf_lookup(
    tmp_path, monkeypatch,
) -> None:
    root = tmp_path / "project"
    observations = root / ".rabbit" / "observations"
    observations.mkdir(parents=True)
    leaf = observations / "task-input.json"
    moved = root / ".rabbit" / "observations-moved"
    original_lstat = os.lstat
    interrupted = False

    def moving_lstat(target, *args, **kwargs):
        nonlocal interrupted
        if not interrupted and Path(target) == leaf:
            interrupted = True
            observations.rename(moved)
            try:
                return original_lstat(target, *args, **kwargs)
            finally:
                moved.rename(observations)
        return original_lstat(target, *args, **kwargs)

    monkeypatch.setattr(resource_loader, "_supports_posix_snapshot", lambda: False)
    monkeypatch.setattr(os, "lstat", moving_lstat)
    with pytest.raises(HostObservationLoadError, match="changed"):
        snapshot_task_input_resource(root)


def test_unavailable_safety_flags_select_absence_only_behavior(tmp_path, monkeypatch) -> None:
    path = _task_input(tmp_path)
    monkeypatch.setattr(os, "O_NOFOLLOW", 0)
    assert not resource_loader._supports_posix_snapshot()
    with pytest.raises(HostObservationLoadError, match="present"):
        snapshot_task_input_resource(tmp_path)
    path.unlink()
    assert snapshot_task_input_resource(tmp_path) == ()


def test_unsupported_loader_is_absence_only_without_posix_calls(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(resource_loader, "_supports_posix_snapshot", lambda: False)
    monkeypatch.setattr(os, "open", lambda *_args, **_kwargs: pytest.fail("POSIX open used"))
    monkeypatch.setattr(os, "getuid", lambda: pytest.fail("POSIX getuid used"))
    assert snapshot_task_input_resource(tmp_path) == ()

    path = _task_input(tmp_path)
    with pytest.raises(HostObservationLoadError, match="present"):
        snapshot_task_input_resource(tmp_path)
    path.unlink()
    monkeypatch.setattr(os, "lstat", lambda *_args, **_kwargs: (_ for _ in ()).throw(
        PermissionError("indeterminate")
    ))
    with pytest.raises(HostObservationLoadError, match="absence"):
        snapshot_task_input_resource(tmp_path)
