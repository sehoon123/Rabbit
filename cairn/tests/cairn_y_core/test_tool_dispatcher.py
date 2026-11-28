from __future__ import annotations

from dataclasses import replace
import hashlib
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time

import pytest
import requests
from requests.adapters import HTTPAdapter

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity, ProtocolError
from cairn.dispatcher.tools import (
    ArtifactDraft,
    CaptureLocalObservationDraft,
    DEFAULT_TOOL_REGISTRY,
    ExecutionToolContext,
    FinishStepDraft,
    HostObservationResource,
    ObservationDraft,
    PublishArtifactObservationDraft,
    ReadArtifactDraft,
    ToolCall,
    ToolDispatcher,
    ToolRecoveryConflict,
    ToolRecoveryStore,
    ToolRecoveryUnavailable,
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
        self.kwargs: list[dict] = []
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

    @staticmethod
    def _before_send(kwargs):
        guard = kwargs.get("send_guard")
        if guard is not None:
            guard()

    def register_artifact(self, *args, **kwargs):
        self._before_send(kwargs)
        self.calls.append(("artifact",) + args)
        self.kwargs.append(kwargs)
        return self._next(self.artifact_results)

    def publish_fact(self, *args, **kwargs):
        self._before_send(kwargs)
        self.calls.append(("fact",) + args)
        self.kwargs.append(kwargs)
        return self._next(self.fact_results)

    def finish_step(self, *args, **kwargs):
        self._before_send(kwargs)
        self.calls.append(("finish",) + args)
        self.kwargs.append(kwargs)
        return self._next(self.finish_results)

    def get_artifact_metadata(self, *args, **kwargs):
        self._before_send(kwargs)
        self.calls.append(("metadata",) + args)
        self.kwargs.append(kwargs)
        if isinstance(self.metadata, BaseException):
            raise self.metadata
        return self.metadata

    def get_artifact_content(self, *args, **kwargs):
        self._before_send(kwargs)
        self.calls.append(("content",) + args)
        self.kwargs.append(kwargs)
        if isinstance(self.content, BaseException):
            raise self.content
        return self.content


def test_recovery_adds_output_binding_column_to_old_database(tmp_path) -> None:
    path = tmp_path / "old-recovery.db"
    with sqlite3.connect(path) as conn:
        conn.execute(
            "CREATE TABLE tool_stages ("
            "execution_hash TEXT NOT NULL, call_hash TEXT NOT NULL, stage TEXT NOT NULL, "
            "state TEXT NOT NULL, PRIMARY KEY (execution_hash, call_hash, stage))"
        )
    store = ToolRecoveryStore(path)
    with sqlite3.connect(path) as conn:
        assert "output_id" in {
            row[1] for row in conn.execute("PRAGMA table_info(tool_stages)")
        }
    result = dispatcher(FakeClient(), store=store).invoke(publish_call())
    assert result.status == "success"


def test_concurrent_old_schema_openers_preserve_charged_rows(tmp_path) -> None:
    path = tmp_path / "concurrent-old-recovery.db"
    ctx = context(max_calls=4, max_artifact_bytes=8, max_result_bytes=0)
    execution_hash = ToolRecoveryStore._execution_hash(ctx)
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(
            """
            CREATE TABLE tool_executions (
                execution_hash TEXT PRIMARY KEY, scope_hash TEXT NOT NULL,
                max_calls INTEGER NOT NULL, max_artifact_bytes INTEGER NOT NULL,
                max_result_bytes INTEGER NOT NULL, charged_calls INTEGER NOT NULL DEFAULT 0,
                charged_artifact_bytes INTEGER NOT NULL DEFAULT 0,
                charged_result_bytes INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE tool_calls (
                execution_hash TEXT NOT NULL, call_hash TEXT NOT NULL,
                tool_name TEXT NOT NULL, input_fingerprint TEXT NOT NULL,
                artifact_bytes INTEGER, result_bytes INTEGER,
                PRIMARY KEY (execution_hash, call_hash)
            );
            CREATE TABLE tool_stages (
                execution_hash TEXT NOT NULL, call_hash TEXT NOT NULL,
                stage TEXT NOT NULL, state TEXT NOT NULL,
                PRIMARY KEY (execution_hash, call_hash, stage)
            );
            """
        )
        conn.execute(
            "INSERT INTO tool_executions VALUES (?, ?, 4, 8, 0, 1, 1, 0)",
            (execution_hash, ToolRecoveryStore._scope_hash(ctx)),
        )
        call_hash = ToolRecoveryStore.call_hash("charged")
        conn.execute(
            "INSERT INTO tool_calls VALUES (?, ?, 'publish_observation', ?, 1, NULL)",
            (execution_hash, call_hash, "a" * 64),
        )
        conn.executemany(
            "INSERT INTO tool_stages VALUES (?, ?, ?, 'confirmed')",
            [(execution_hash, call_hash, "artifact"), (execution_hash, call_hash, "fact")],
        )

    barrier = threading.Barrier(2)
    stores: list[ToolRecoveryStore] = []
    errors: list[BaseException] = []

    def open_store() -> None:
        try:
            barrier.wait()
            store = ToolRecoveryStore(path, timeout_seconds=2)
            store.open_execution(ctx)
            stores.append(store)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=open_store) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(5)

    assert errors == [], [repr(error.__cause__) for error in errors]
    assert len(stores) == 2
    audit = stores[0].audit_execution(ctx)
    assert (audit.charged_calls, audit.charged_artifact_bytes) == (1, 1)
    assert audit.calls[0].tool_name == "publish_observation"


def test_tool_recovery_initialization_is_bounded_by_execution_deadline(tmp_path) -> None:
    path = tmp_path / "deadline-lock.db"
    ToolRecoveryStore(path)
    lock = sqlite3.connect(path, isolation_level=None)
    lock.execute("BEGIN IMMEDIATE")
    bounded = ToolRecoveryStore(
        path,
        timeout_seconds=5,
        deadline_monotonic=time.monotonic() + 0.1,
    )
    started = time.monotonic()
    try:
        with pytest.raises(ToolRecoveryUnavailable):
            bounded.open_execution(context(deadline_monotonic=started + 0.1))
    finally:
        lock.rollback()
        lock.close()
    assert time.monotonic() - started < 1


def recovery() -> ToolRecoveryStore:
    return ToolRecoveryStore(Path(tempfile.mkdtemp()) / "tool-recovery.db")


def dispatcher(
    client: FakeClient,
    ctx: ExecutionToolContext | None = None,
    store: ToolRecoveryStore | None = None,
    monotonic=lambda: 1.0,
) -> ToolDispatcher:
    return ToolDispatcher(  # type: ignore[arg-type]
        client, ctx or context(), store or recovery(), monotonic=monotonic,
    )


def test_recovery_audit_is_exact_read_only_single_execution_snapshot(tmp_path) -> None:
    path = tmp_path / "audit.db"
    store = ToolRecoveryStore(path)
    ctx = context(max_calls=2, max_artifact_bytes=8, max_result_bytes=0)
    client = FakeClient()
    client.artifact_results = [ApiResult(201, artifact(b"R"))]
    tool = dispatcher(client, ctx, store)
    published = tool.invoke(publish_call("publish", b"R"))
    assert published.status == "success" and published.fact is not None
    finished = tool.invoke(ToolCall("finish", "finish_step", FinishStepDraft("f001")))
    assert finished.status == "success"
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        schema_before = tuple(conn.execute(
            "SELECT type, name, sql FROM sqlite_schema ORDER BY type, name"
        ))
    bytes_before = path.read_bytes()

    audit = store.audit_execution(ctx)

    assert audit.max_calls == 2
    assert audit.max_artifact_bytes == 8 and audit.max_result_bytes == 0
    assert (audit.charged_calls, audit.charged_artifact_bytes, audit.charged_result_bytes) == (2, 1, 0)
    by_name = {call.tool_name: call for call in audit.calls}
    assert by_name["publish_observation"].call_hash == store.call_hash("publish")
    assert by_name["publish_observation"].artifact_bytes == 1
    assert by_name["publish_observation"].result_bytes is None
    assert by_name["publish_observation"].stages == (
        ("artifact", "confirmed"), ("fact", "confirmed"),
    )
    assert by_name["finish_step"].call_hash == store.call_hash("finish")
    assert by_name["finish_step"].artifact_bytes is None
    assert by_name["finish_step"].result_bytes is None
    assert by_name["finish_step"].stages == (("finish", "confirmed"),)
    assert path.read_bytes() == bytes_before
    with sqlite3.connect(path) as conn:
        assert tuple(conn.execute(
            "SELECT type, name, sql FROM sqlite_schema ORDER BY type, name"
        )) == schema_before
    with pytest.raises((AttributeError, TypeError)):
        audit.charged_calls = 3  # type: ignore[misc]


def test_recovery_audit_unknown_mismatch_and_corruption_fail_closed(tmp_path) -> None:
    path = tmp_path / "audit-fail.db"
    store = ToolRecoveryStore(path)
    ctx = context()
    with pytest.raises(ToolRecoveryUnavailable):
        store.audit_execution(ctx)
    store.open_execution(ctx)
    with pytest.raises(ToolRecoveryConflict):
        store.audit_execution(context(max_calls=9))
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE tool_executions SET charged_calls = 1")
    before = path.read_bytes()
    with pytest.raises(ToolRecoveryUnavailable):
        store.audit_execution(ctx)
    assert path.read_bytes() == before


@pytest.mark.parametrize("column", [
    "max_calls", "max_artifact_bytes", "max_result_bytes", "charged_calls",
    "charged_artifact_bytes", "charged_result_bytes",
])
def test_recovery_audit_rejects_real_execution_numeric_storage(
    tmp_path, column: str,
) -> None:
    path = tmp_path / f"real-{column}.db"
    store = ToolRecoveryStore(path)
    ctx = context()
    store.open_execution(ctx)
    with sqlite3.connect(path) as conn:
        conn.execute(f"UPDATE tool_executions SET {column} = 1.5")
    with pytest.raises(ToolRecoveryUnavailable):
        store.audit_execution(ctx)


def test_recovery_audit_rejects_real_call_charges_and_orphan_stage(tmp_path) -> None:
    path = tmp_path / "real-call.db"
    store = ToolRecoveryStore(path)
    ctx = context(max_calls=2)
    client = FakeClient()
    client.artifact_results = [ApiResult(201, artifact(b"R"))]
    tool = dispatcher(client, ctx, store)
    assert tool.invoke(publish_call("publish", b"R")).status == "success"
    assert tool.invoke(
        ToolCall("finish", "finish_step", FinishStepDraft("f001"))
    ).status == "success"
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE tool_calls SET artifact_bytes = 0.5")
    with pytest.raises(ToolRecoveryUnavailable):
        store.audit_execution(ctx)

    orphan_path = tmp_path / "orphan.db"
    orphan_store = ToolRecoveryStore(orphan_path)
    orphan_store.open_execution(ctx)
    with sqlite3.connect(orphan_path) as conn:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute(
            "INSERT INTO tool_stages "
            "(execution_hash, call_hash, stage, state, output_id) "
            "VALUES (?, ?, 'finish', 'confirmed', NULL)",
            (orphan_store._execution_hash(ctx), "f" * 64),
        )
    with pytest.raises(ToolRecoveryUnavailable):
        orphan_store.audit_execution(ctx)


def test_registry_is_deterministic_transport_neutral_and_changes_with_spec() -> None:
    assert [spec.name for spec in DEFAULT_TOOL_REGISTRY.specs] == [
        "capture_local_observation", "finish_step", "publish_artifact_observation",
        "publish_observation", "read_artifact",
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
    store = recovery()
    first = dispatcher(first_client, store=store).invoke(call)
    restarted = dispatcher(second_client, store=store)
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

    recovered = tool.invoke(call)

    assert recovered.status == "success"
    assert [item[0] for item in client.calls] == ["artifact", "fact", "fact"]
    assert client.calls[1][-1] == client.calls[2][-1]


def test_artifact_uncertain_stops_fact_and_definitive_rejection_refuses() -> None:
    uncertain_client = FakeClient()
    uncertain_client.artifact_results = [ApiResult(503)]
    uncertain = dispatcher(uncertain_client).invoke(publish_call())
    assert uncertain.status == "uncertain"
    assert [item[0] for item in uncertain_client.calls] == ["artifact", "artifact"]

    rejected_client = FakeClient()
    rejected_client.artifact_results = [ApiResult(409)]
    rejected = dispatcher(rejected_client).invoke(publish_call())
    assert rejected.status == "refusal"


def test_call_budget_artifact_budget_deadline_and_cancel() -> None:
    client = FakeClient()
    tool = dispatcher(client, context(max_calls=1, max_artifact_bytes=7))
    assert tool.invoke(publish_call(content=b"12345678")).status == "refusal"
    assert tool.invoke(ToolCall("call-2", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))).status == "success"
    assert [item[0] for item in client.calls] == ["metadata", "content"]

    expired = ToolDispatcher(  # type: ignore[arg-type]
        client, context(deadline_monotonic=1.0), recovery(), monotonic=lambda: 1.0,
    )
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
    store = recovery()
    first = dispatcher(first_client, store=store).invoke(call)
    second = dispatcher(second_client, store=store).invoke(call)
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


def test_restart_refuses_changed_fact_after_artifact_and_cross_tool_reuse() -> None:
    stopped = threading.Event()

    class StopAfterArtifact(FakeClient):
        def register_artifact(self, *args, **kwargs):
            result = super().register_artifact(*args, **kwargs)
            stopped.set()
            return result

    path = Path(tempfile.mkdtemp()) / "tool-recovery.db"
    first = dispatcher(
        StopAfterArtifact(), context(cancellation=stopped), ToolRecoveryStore(path),
    ).invoke(publish_call())
    assert first.status == "refusal" and first.artifact is not None

    changed_client = FakeClient()
    changed = dispatcher(changed_client, store=ToolRecoveryStore(path)).invoke(
        publish_call(description="changed after Artifact commit")
    )
    assert changed.status == "refusal" and changed_client.calls == []
    assert changed.artifact_key == first.artifact_key
    assert changed.fact_key == first.fact_key

    cross_tool = dispatcher(FakeClient(), store=ToolRecoveryStore(path)).invoke(
        ToolCall("call-1", "finish_step", FinishStepDraft("f001"))
    )
    assert cross_tool.status == "refusal"


def test_restart_persists_call_artifact_and_result_budgets_without_recharging() -> None:
    call_path = Path(tempfile.mkdtemp()) / "calls.db"
    limited = context(max_calls=1)
    first_client = FakeClient()
    assert dispatcher(first_client, limited, ToolRecoveryStore(call_path)).invoke(publish_call()).status == "success"
    replay_client = FakeClient()
    replayed = dispatcher(replay_client, limited, ToolRecoveryStore(call_path)).invoke(publish_call())
    assert replayed.status == "success"
    refused_client = FakeClient()
    refused = dispatcher(refused_client, limited, ToolRecoveryStore(call_path)).invoke(
        ToolCall("new-call", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))
    )
    assert refused.status == "refusal" and refused_client.calls == []

    artifact_path = Path(tempfile.mkdtemp()) / "artifacts.db"
    artifact_context = context(max_calls=2, max_artifact_bytes=8)
    assert dispatcher(
        FakeClient(), artifact_context, ToolRecoveryStore(artifact_path),
    ).invoke(publish_call(content=b"12345678")).status == "uncertain"
    assert dispatcher(
        FakeClient(), artifact_context, ToolRecoveryStore(artifact_path),
    ).invoke(publish_call(content=b"12345678")).status == "uncertain"
    artifact_client = FakeClient()
    artifact_refused = dispatcher(
        artifact_client, artifact_context, ToolRecoveryStore(artifact_path),
    ).invoke(publish_call("call-2", b"x"))
    assert artifact_refused.status == "refusal" and artifact_client.calls == []

    result_path = Path(tempfile.mkdtemp()) / "results.db"
    result_context = context(max_calls=2, max_result_bytes=8)
    read = ToolCall("read-1", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))
    assert dispatcher(FakeClient(), result_context, ToolRecoveryStore(result_path)).invoke(read).status == "success"
    assert dispatcher(FakeClient(), result_context, ToolRecoveryStore(result_path)).invoke(read).status == "success"
    second_read_client = FakeClient()
    second = dispatcher(
        second_read_client, result_context, ToolRecoveryStore(result_path),
    ).invoke(ToolCall("read-2", "read_artifact", ReadArtifactDraft("art_" + "1" * 32)))
    assert second.status == "refusal"
    assert [item[0] for item in second_read_client.calls] == ["metadata"]


def test_concurrent_store_instances_serialize_one_remaining_call() -> None:
    path = Path(tempfile.mkdtemp()) / "tool-recovery.db"
    ctx = context(max_calls=1)
    clients = [FakeClient(), FakeClient()]
    tools = [
        dispatcher(client, ctx, ToolRecoveryStore(path))
        for client in clients
    ]
    barrier = threading.Barrier(2)
    results = []

    def invoke(index: int) -> None:
        barrier.wait()
        results.append(tools[index].invoke(publish_call(f"call-{index}")))

    threads = [threading.Thread(target=invoke, args=(index,)) for index in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(result.status for result in results) == ["refusal", "success"]
    assert sum(len(client.calls) for client in clients) == 2


def test_uncertain_reservation_stays_charged_and_later_4xx_does_not_hide_it() -> None:
    path = Path(tempfile.mkdtemp()) / "tool-recovery.db"
    ctx = context(max_calls=2, max_artifact_bytes=8)
    client = FakeClient()
    client.artifact_results = [ApiResult(503), ApiResult(409)]
    result = dispatcher(client, ctx, ToolRecoveryStore(path)).invoke(publish_call())
    assert result.status == "uncertain"
    assert [item[0] for item in client.calls] == ["artifact", "artifact"]

    other = FakeClient()
    refused = dispatcher(other, ctx, ToolRecoveryStore(path)).invoke(
        publish_call("call-2", b"x")
    )
    assert refused.status == "refusal" and other.calls == []


def test_cancellation_and_deadline_between_attempts_stop_new_write() -> None:
    cancelled = threading.Event()

    class CancelAfterAttempt(FakeClient):
        def register_artifact(self, *args, **kwargs):
            result = super().register_artifact(*args, **kwargs)
            cancelled.set()
            return result

    cancel_client = CancelAfterAttempt()
    cancel_client.artifact_results = [ApiResult(503)]
    cancelled_result = dispatcher(
        cancel_client, context(cancellation=cancelled), recovery(),
    ).invoke(publish_call())
    assert cancelled_result.status == "uncertain"
    assert [item[0] for item in cancel_client.calls] == ["artifact"]

    expired = False

    class ExpireAfterAttempt(FakeClient):
        def register_artifact(self, *args, **kwargs):
            nonlocal expired
            result = super().register_artifact(*args, **kwargs)
            expired = True
            return result

    deadline_client = ExpireAfterAttempt()
    deadline_client.artifact_results = [ApiResult(503)]
    deadline_result = dispatcher(
        deadline_client,
        context(deadline_monotonic=10.0),
        recovery(),
        monotonic=lambda: 10.0 if expired else 1.0,
    ).invoke(publish_call())
    assert deadline_result.status == "uncertain"
    assert [item[0] for item in deadline_client.calls] == ["artifact"]


def test_attempt_timeout_is_capped_and_read_withholds_stopped_content() -> None:
    client = FakeClient()
    result = dispatcher(
        client, context(deadline_monotonic=6.0), recovery(), monotonic=lambda: 1.0,
    ).invoke(publish_call())
    assert result.status == "success"
    assert all(
        item["transport_attempts"] == 1
        and item["timeout"] == 5.0
        and item["allow_redirects"] is False
        and callable(item["send_guard"])
        for item in client.kwargs
    )

    stopped = threading.Event()

    class StopDuringContent(FakeClient):
        def get_artifact_content(self, *args, **kwargs):
            self.calls.append(("content",) + args)
            stopped.set()
            assert kwargs["active"]() is False
            return b"evidence"

    read_result = dispatcher(
        StopDuringContent(), context(cancellation=stopped), recovery(),
    ).invoke(ToolCall("read-1", "read_artifact", ReadArtifactDraft("art_" + "1" * 32)))
    assert read_result.status == "refusal" and read_result.content is None


def test_context_registry_recovery_scope_and_result_envelope_are_closed(tmp_path) -> None:
    store = ToolRecoveryStore(tmp_path / "recovery.db")
    tool = dispatcher(FakeClient(), store=store)
    with pytest.raises(AttributeError):
        tool.context = context(project_id="other")
    with pytest.raises(AttributeError):
        tool.registry = ToolRegistry(DEFAULT_TOOL_REGISTRY.specs)
    with pytest.raises(ToolRecoveryConflict):
        dispatcher(FakeClient(), context(max_calls=9), ToolRecoveryStore(tmp_path / "recovery.db"))
    with pytest.raises(ToolRecoveryConflict):
        dispatcher(
            FakeClient(),
            context(deadline_monotonic=101.0),
            ToolRecoveryStore(tmp_path / "recovery.db"),
        )

    huge = tool.invoke(ToolCall("x" * 1024 * 1024, "read_artifact", ReadArtifactDraft("bad")))
    assert huge == type(huge)("invalid", "read_artifact", "refusal", "call_id is invalid")
    unknown = tool.invoke(ToolCall("valid", "unknown", ReadArtifactDraft("bad")))
    assert unknown == type(unknown)("valid", "invalid", "refusal", "tool is not registered")
    malformed = tool.invoke(ToolCall(123, object(), ReadArtifactDraft("bad")))  # type: ignore[arg-type]
    assert malformed.call_id == malformed.name == "invalid"
    assert len(malformed.diagnostic.encode()) <= 512


def test_corrupt_recovery_fails_closed_without_effect(tmp_path) -> None:
    path = tmp_path / "recovery.db"
    store = ToolRecoveryStore(path)
    client = FakeClient()
    tool = dispatcher(client, store=store)
    for suffix in ("", "-wal", "-shm"):
        candidate = Path(str(path) + suffix)
        if candidate.exists():
            candidate.unlink()
    path.write_bytes(b"not sqlite")
    result = tool.invoke(publish_call())
    assert result.status == "uncertain" and client.calls == []


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("scope_hash", "0" * 64),
        ("max_calls", 9),
        ("max_artifact_bytes", 2048),
        ("max_result_bytes", 2048),
    ],
)
def test_valid_sqlite_scope_and_limit_tampering_fails_closed(
    tmp_path, column: str, value: object,
) -> None:
    path = tmp_path / f"{column}.db"
    client = FakeClient()
    tool = dispatcher(client, store=ToolRecoveryStore(path))
    with sqlite3.connect(path) as conn:
        conn.execute(f"UPDATE tool_executions SET {column} = ?", (value,))
    result = tool.invoke(publish_call())
    assert result.status in {"refusal", "uncertain"}
    assert client.calls == []


def test_remaining_budget_preflight_skips_fresh_hash_but_replay_hashes(monkeypatch) -> None:
    path = Path(tempfile.mkdtemp()) / "preflight.db"
    cancelled = threading.Event()
    ctx = context(max_calls=2, max_artifact_bytes=8, cancellation=cancelled)
    first_call = publish_call(content=b"1234567")
    first_client = FakeClient()
    first_client.artifact_results = [ApiResult(201, artifact(b"1234567"))]
    assert dispatcher(first_client, ctx, ToolRecoveryStore(path)).invoke(first_call).status == "success"

    original = ToolDispatcher._canonical_input
    monkeypatch.setattr(
        ToolDispatcher,
        "_canonical_input",
        staticmethod(lambda *_args: pytest.fail("fresh over-budget call was hashed")),
    )
    fresh_client = FakeClient()
    fresh = dispatcher(fresh_client, ctx, ToolRecoveryStore(path)).invoke(
        publish_call("fresh", b"xx")
    )
    assert fresh.status == "refusal" and fresh_client.calls == []
    cancelled.set()
    stopped_fresh = dispatcher(
        fresh_client, ctx, ToolRecoveryStore(path),
    ).invoke(publish_call("stopped-fresh", b"xx"))
    assert stopped_fresh.status == "refusal" and fresh_client.calls == []
    cancelled.clear()

    hashed = 0

    def canonical(name, arguments):
        nonlocal hashed
        hashed += 1
        return original(name, arguments)

    monkeypatch.setattr(ToolDispatcher, "_canonical_input", staticmethod(canonical))
    replay_client = FakeClient()
    replay_client.artifact_results = [ApiResult(201, artifact(b"1234567"))]
    replay = dispatcher(replay_client, ctx, ToolRecoveryStore(path)).invoke(first_call)
    assert replay.status == "success" and hashed == 1


def test_process_lock_serializes_whole_invocation_across_instances() -> None:
    path = Path(tempfile.mkdtemp()) / "serialized.db"
    ctx = context(max_calls=2)
    artifact_committed = threading.Event()
    release_first = threading.Event()

    class PausedAfterArtifact(FakeClient):
        def register_artifact(self, *args, **kwargs):
            result = super().register_artifact(*args, **kwargs)
            artifact_committed.set()
            assert release_first.wait(2)
            return result

    first_client = PausedAfterArtifact()
    second_client = FakeClient()
    first = dispatcher(first_client, ctx, ToolRecoveryStore(path))
    second = dispatcher(second_client, ctx, ToolRecoveryStore(path))
    results = []
    thread_a = threading.Thread(target=lambda: results.append(first.invoke(publish_call("a"))))
    thread_b = threading.Thread(
        target=lambda: results.append(
            second.invoke(ToolCall("b", "finish_step", FinishStepDraft("f001")))
        )
    )
    thread_a.start()
    assert artifact_committed.wait(1)
    thread_b.start()
    time.sleep(0.05)
    assert second_client.calls == []
    release_first.set()
    thread_a.join(2)
    thread_b.join(2)

    assert not thread_a.is_alive() and not thread_b.is_alive()
    assert [item[0] for item in first_client.calls] == ["artifact", "fact"]
    assert [item[0] for item in second_client.calls] == ["finish"]
    assert [result.status for result in results] == ["success", "success"]


@pytest.mark.parametrize("stop_kind", ["cancellation", "deadline"])
def test_process_lock_wait_stops_without_client_call(stop_kind: str) -> None:
    path = Path(tempfile.mkdtemp()) / f"wait-{stop_kind}.db"
    entered = threading.Event()
    release = threading.Event()

    class HoldingClient(FakeClient):
        def register_artifact(self, *args, **kwargs):
            result = super().register_artifact(*args, **kwargs)
            entered.set()
            assert release.wait(2)
            return result

    cancelled = threading.Event()
    expired = threading.Event()
    monotonic = lambda: 101.0 if expired.is_set() else 1.0
    ctx = context(
        max_calls=2,
        deadline_monotonic=100.0,
        cancellation=cancelled if stop_kind == "cancellation" else None,
    )
    holder = dispatcher(HoldingClient(), ctx, ToolRecoveryStore(path), monotonic=monotonic)
    waiting_client = FakeClient()
    waiter = dispatcher(waiting_client, ctx, ToolRecoveryStore(path), monotonic=monotonic)
    holder_thread = threading.Thread(target=lambda: holder.invoke(publish_call("holder")))
    result = []
    waiter_thread = threading.Thread(
        target=lambda: result.append(
            waiter.invoke(ToolCall("waiter", "finish_step", FinishStepDraft("f001")))
        )
    )
    holder_thread.start()
    assert entered.wait(1)
    waiter_thread.start()
    time.sleep(0.03)
    (cancelled if stop_kind == "cancellation" else expired).set()
    waiter_thread.join(1)
    assert not waiter_thread.is_alive()
    assert result[0].status == "uncertain" and waiting_client.calls == []
    read_client = FakeClient()
    read_waiter = dispatcher(
        read_client, ctx, ToolRecoveryStore(path), monotonic=monotonic,
    )
    read_result = read_waiter.invoke(
        ToolCall("read-waiter", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))
    )
    assert read_result.status == "refusal" and read_client.calls == []
    invalid_client = FakeClient()
    invalid_waiter = dispatcher(
        invalid_client, ctx, ToolRecoveryStore(path), monotonic=monotonic,
    )
    invalid_finish = invalid_waiter.invoke(
        ToolCall("invalid-finish", "finish_step", FinishStepDraft(""))
    )
    invalid_observation = invalid_waiter.invoke(
        ToolCall(
            "invalid-observation",
            "publish_observation",
            ObservationDraft(
                "invalid provenance",
                ArtifactDraft(b"x", provenance=object()),  # type: ignore[arg-type]
            ),
        )
    )
    assert invalid_finish.status == invalid_observation.status == "refusal"
    assert invalid_client.calls == []
    release.set()
    holder_thread.join(2)


def test_malformed_large_fact_id_is_uncertain_and_not_returned() -> None:
    client = FakeClient()
    client.fact_results = [
        ApiResult(200, fact().model_copy(update={"id": "f" + "1" * (1024 * 1024)})),
    ]
    result = dispatcher(client).invoke(publish_call())
    assert result.status == "uncertain"
    assert result.fact is None


def test_cancellation_after_request_preparation_prevents_first_post(monkeypatch) -> None:
    cancelled = threading.Event()
    sends = []
    prepared = []

    class NoSend(HTTPAdapter):
        def send(self, request, **kwargs):
            sends.append(request)
            raise AssertionError("request must not start after cancellation")

    session = requests.Session()
    session.mount("https://", NoSend())
    prepare_request = session.prepare_request

    def cancel_after_prepare(request):
        result = prepare_request(request)
        prepared.append(result)
        cancelled.set()
        return result

    monkeypatch.setattr(session, "prepare_request", cancel_after_prepare)
    client = CairnClient("https://managed.invalid", internal_token="secret")
    monkeypatch.setattr(client, "_session", lambda: session)
    result = dispatcher(client, context(cancellation=cancelled)).invoke(publish_call())
    assert result.status == "refusal"
    assert len(prepared) == 1 and sends == []


def test_cancellation_during_environment_merge_prevents_first_post(monkeypatch) -> None:
    cancelled = threading.Event()
    sends = []

    class NoSend(HTTPAdapter):
        def send(self, request, **kwargs):
            sends.append(request)
            raise AssertionError("request must not start after cancellation")

    session = requests.Session()
    session.mount("https://", NoSend())
    merge_settings = session.merge_environment_settings

    def cancel_during_merge(*args, **kwargs):
        settings = merge_settings(*args, **kwargs)
        cancelled.set()
        return settings

    monkeypatch.setattr(session, "merge_environment_settings", cancel_during_merge)
    client = CairnClient("https://managed.invalid", internal_token="secret")
    monkeypatch.setattr(client, "_session", lambda: session)
    result = dispatcher(client, context(cancellation=cancelled)).invoke(publish_call())
    assert result.status == "refusal"
    assert sends == []


def test_final_send_guard_recomputed_timeout_reaches_adapter(monkeypatch) -> None:
    now = 1.0
    sent_timeouts = []

    class RejectingAdapter(HTTPAdapter):
        def send(self, request, **kwargs):
            sent_timeouts.append(kwargs["timeout"])
            response = requests.Response()
            response.status_code = 409
            response.headers["Content-Type"] = "application/json"
            response._content = b'{"detail":"rejected"}'
            response.request = request
            response.url = request.url
            return response

    session = requests.Session()
    session.mount("https://", RejectingAdapter())
    merge_settings = session.merge_environment_settings

    def advance_during_merge(*args, **kwargs):
        nonlocal now
        settings = merge_settings(*args, **kwargs)
        now = 3.0
        return settings

    monkeypatch.setattr(session, "merge_environment_settings", advance_during_merge)
    client = CairnClient("https://managed.invalid", internal_token="secret")
    monkeypatch.setattr(client, "_session", lambda: session)
    result = dispatcher(
        client,
        context(deadline_monotonic=6.0),
        monotonic=lambda: now,
    ).invoke(publish_call())
    assert result.status == "refusal"
    assert sent_timeouts == [3.0]


@pytest.mark.parametrize("target", ["metadata", "content"])
@pytest.mark.parametrize("stop_during", ["prepare", "merge"])
def test_managed_get_final_guard_prevents_send_after_stop(
    monkeypatch, target: str, stop_during: str,
) -> None:
    cancelled = threading.Event()
    seen = []
    metadata = artifact()

    class MetadataOnlyAdapter(HTTPAdapter):
        def send(self, request, **kwargs):
            seen.append(request.url)
            response = requests.Response()
            response.status_code = 200
            response.headers["Content-Type"] = "application/json"
            response._content = metadata.model_dump_json().encode("utf-8")
            response.request = request
            response.url = request.url
            return response

    def matches(url: str) -> bool:
        is_content = url.endswith("/content")
        return is_content if target == "content" else not is_content

    session = requests.Session()
    session.mount("https://", MetadataOnlyAdapter())
    prepare_request = session.prepare_request
    merge_settings = session.merge_environment_settings

    def stop_after_prepare(request):
        prepared = prepare_request(request)
        if matches(prepared.url):
            cancelled.set()
        return prepared

    def stop_during_merge(url, *args, **kwargs):
        settings = merge_settings(url, *args, **kwargs)
        if matches(url):
            cancelled.set()
        return settings

    if stop_during == "prepare":
        monkeypatch.setattr(session, "prepare_request", stop_after_prepare)
    else:
        monkeypatch.setattr(session, "merge_environment_settings", stop_during_merge)
    client = CairnClient("https://managed.invalid", internal_token="secret")
    monkeypatch.setattr(client, "_session", lambda: session)
    result = dispatcher(client, context(cancellation=cancelled)).invoke(
        ToolCall("read-guard", "read_artifact", ReadArtifactDraft(metadata.artifact_id))
    )

    target_suffix = "/content" if target == "content" else f"/{metadata.artifact_id}"
    assert result.status == "refusal" and result.content is None
    assert not any(url.endswith(target_suffix) for url in seen)


def test_content_stop_latch_prevents_send_after_cancellation_is_cleared(
    monkeypatch,
) -> None:
    cancelled = threading.Event()
    merge_entered = threading.Event()
    resume_merge = threading.Event()
    seen = []
    metadata = artifact()

    class ContentAdapter(HTTPAdapter):
        def send(self, request, **kwargs):
            seen.append(request.url)
            response = requests.Response()
            response.status_code = 200
            if request.url.endswith("/content"):
                response.headers.update(
                    {
                        "Content-Type": metadata.media_type,
                        "Content-Length": str(metadata.byte_length),
                        "X-Content-SHA256": metadata.sha256,
                        "ETag": f'"{metadata.sha256}"',
                        "X-Content-Type-Options": "nosniff",
                        "Content-Disposition": (
                            f'attachment; filename="{metadata.artifact_id}"'
                        ),
                    }
                )
                response._content = b"evidence"
            else:
                response.headers["Content-Type"] = "application/json"
                response._content = metadata.model_dump_json().encode("utf-8")
            response.request = request
            response.url = request.url
            return response

    session = requests.Session()
    session.mount("https://", ContentAdapter())
    merge_settings = session.merge_environment_settings

    def pause_content_merge(url, *args, **kwargs):
        settings = merge_settings(url, *args, **kwargs)
        if url.endswith("/content"):
            merge_entered.set()
            assert resume_merge.wait(2)
        return settings

    monkeypatch.setattr(session, "merge_environment_settings", pause_content_merge)
    client = CairnClient("https://managed.invalid", internal_token="secret")
    monkeypatch.setattr(client, "_session", lambda: session)
    canceller = threading.Thread(
        target=lambda: (merge_entered.wait(1), cancelled.set()), daemon=True,
    )
    canceller.start()
    result = dispatcher(client, context(cancellation=cancelled)).invoke(
        ToolCall("latched-content", "read_artifact", ReadArtifactDraft(metadata.artifact_id))
    )
    assert result.status == "refusal" and result.content is None
    assert merge_entered.is_set()
    cancelled.clear()
    resume_merge.set()
    canceller.join(1)
    time.sleep(0.05)
    assert not any(url.endswith("/content") for url in seen)


def test_content_stop_latch_is_rechecked_after_delegated_guard(monkeypatch) -> None:
    cancelled = threading.Event()
    guard_entered = threading.Event()
    resume_guard = threading.Event()
    sends = []
    metadata = artifact()

    class NoSend(HTTPAdapter):
        def send(self, request, **kwargs):
            sends.append(request.url)
            raise AssertionError("latched content request must not start")

    session = requests.Session()
    session.mount("https://", NoSend())
    client = CairnClient("https://managed.invalid", internal_token="secret")
    monkeypatch.setattr(client, "_session", lambda: session)

    def paused_guard() -> float:
        guard_entered.set()
        assert resume_guard.wait(2)
        return 1.0

    canceller = threading.Thread(
        target=lambda: (guard_entered.wait(1), cancelled.set()), daemon=True,
    )
    canceller.start()
    with pytest.raises(ProtocolError, match="stopped"):
        client.get_artifact_content(
            metadata.project_id,
            metadata.artifact_id,
            expected_metadata=metadata,
            active=lambda: not cancelled.is_set(),
            send_guard=paused_guard,
        )
    assert guard_entered.is_set()
    cancelled.clear()
    resume_guard.set()
    canceller.join(1)
    time.sleep(0.05)
    assert sends == []


@pytest.mark.parametrize("stop_kind", ["cancellation", "deadline"])
def test_content_header_wait_stops_promptly_without_holding_invocation_lock(
    stop_kind: str, monkeypatch,
) -> None:
    stopped = threading.Event()
    entered = threading.Event()
    release = threading.Event()
    metadata = artifact()

    class BlockingHeaderAdapter(HTTPAdapter):
        def send(self, request, **kwargs):
            if request.url.endswith("/content"):
                entered.set()
                release.wait(2)
                response = requests.Response()
                response.status_code = 200
                response.headers.update(
                    {
                        "Content-Type": metadata.media_type,
                        "Content-Length": str(metadata.byte_length),
                        "X-Content-SHA256": metadata.sha256,
                        "ETag": f'"{metadata.sha256}"',
                        "X-Content-Type-Options": "nosniff",
                        "Content-Disposition": (
                            f'attachment; filename="{metadata.artifact_id}"'
                        ),
                    }
                )
                response._content = b"evidence"
            else:
                response = requests.Response()
                response.status_code = 200
                response.headers["Content-Type"] = "application/json"
                response._content = metadata.model_dump_json().encode("utf-8")
            response.request = request
            response.url = request.url
            return response

        def close(self):
            release.set()
            super().close()

    session = requests.Session()
    session.mount("https://", BlockingHeaderAdapter())
    client = CairnClient("https://managed.invalid", internal_token="secret")
    monkeypatch.setattr(client, "_session", lambda: session)
    monotonic = lambda: 101.0 if stop_kind == "deadline" and stopped.is_set() else 1.0
    tool = ToolDispatcher(
        client,
        context(
            cancellation=stopped if stop_kind == "cancellation" else None,
            deadline_monotonic=100.0,
        ),
        recovery(),
        monotonic=monotonic,
    )
    timer = threading.Timer(0.03, stopped.set)
    timer.start()
    started = time.monotonic()
    result = tool.invoke(
        ToolCall("blocked-content", "read_artifact", ReadArtifactDraft(metadata.artifact_id))
    )
    elapsed = time.monotonic() - started
    timer.join()
    release.set()

    assert entered.is_set()
    assert elapsed < 0.3
    assert result.status == "refusal" and result.content is None
    assert tool._lock.acquire(blocking=False)
    tool._lock.release()


def test_stopped_exact_replay_preserves_possible_and_confirmed_write_uncertainty() -> None:
    cancelled = threading.Event()
    ctx = context(cancellation=cancelled)

    possible_path = Path(tempfile.mkdtemp()) / "possible.db"
    possible_client = FakeClient()
    possible_client.artifact_results = [ApiResult(503)]
    first = dispatcher(possible_client, ctx, ToolRecoveryStore(possible_path)).invoke(
        publish_call()
    )
    assert first.status == "uncertain"
    cancelled.set()
    replay_client = FakeClient()
    replay = dispatcher(replay_client, ctx, ToolRecoveryStore(possible_path)).invoke(
        publish_call()
    )
    assert replay.status == "uncertain" and replay_client.calls == []
    assert (replay.artifact_key, replay.fact_key) == (first.artifact_key, first.fact_key)
    changed = dispatcher(
        replay_client, ctx, ToolRecoveryStore(possible_path),
    ).invoke(publish_call(description="changed while stopped"))
    assert changed.status == "refusal" and replay_client.calls == []

    confirmed_cancelled = threading.Event()
    confirmed_ctx = context(cancellation=confirmed_cancelled)
    confirmed_path = Path(tempfile.mkdtemp()) / "confirmed.db"
    finish_call = ToolCall("finish-confirmed", "finish_step", FinishStepDraft("f001"))
    confirmed = dispatcher(
        FakeClient(), confirmed_ctx, ToolRecoveryStore(confirmed_path),
    ).invoke(finish_call)
    assert confirmed.status == "success"
    confirmed_cancelled.set()
    confirmed_client = FakeClient()
    stopped_replay = dispatcher(
        confirmed_client, confirmed_ctx, ToolRecoveryStore(confirmed_path),
    ).invoke(finish_call)
    assert stopped_replay.status == "uncertain" and confirmed_client.calls == []
    assert stopped_replay.step_key == confirmed.step_key


@pytest.mark.skipif(os.name == "nt", reason="POSIX descriptor regression")
def test_lock_wait_callback_exception_closes_descriptor(monkeypatch) -> None:
    path = Path(tempfile.mkdtemp()) / "callback.db"
    ctx = context(cancellation=lambda: (_ for _ in ()).throw(RuntimeError("cancel failed")))
    holder = dispatcher(FakeClient(), ctx, ToolRecoveryStore(path))
    waiter = dispatcher(FakeClient(), ctx, ToolRecoveryStore(path))
    holder_fd = holder._acquire_execution_lock()
    assert holder_fd is not None
    opened = []
    original_open = os.open

    def tracked_open(*args, **kwargs):
        fd = original_open(*args, **kwargs)
        opened.append(fd)
        return fd

    monkeypatch.setattr(os, "open", tracked_open)
    try:
        result = waiter.invoke(publish_call())
        assert result.status == "uncertain" and len(opened) == 1
        with pytest.raises(OSError):
            os.fstat(opened[0])
    finally:
        holder._release_execution_lock(holder_fd)


@pytest.mark.skipif(os.name == "nt", reason="POSIX descriptor regression")
def test_stopped_lock_close_error_preserves_read_refusal(monkeypatch) -> None:
    path = Path(tempfile.mkdtemp()) / "close-error.db"
    cancelled = threading.Event()
    ctx = context(cancellation=cancelled)
    holder = dispatcher(FakeClient(), ctx, ToolRecoveryStore(path))
    waiter = dispatcher(FakeClient(), ctx, ToolRecoveryStore(path))
    holder_fd = holder._acquire_execution_lock()
    assert holder_fd is not None
    cancelled.set()
    close = os.close

    def close_then_raise(fd: int) -> None:
        close(fd)
        raise OSError("synthetic close failure")

    monkeypatch.setattr(os, "close", close_then_raise)
    try:
        result = waiter.invoke(
            ToolCall("read-close", "read_artifact", ReadArtifactDraft("art_" + "1" * 32))
        )
        assert result.status == "refusal"
    finally:
        monkeypatch.setattr(os, "close", close)
        holder._release_execution_lock(holder_fd)


def test_unlock_error_does_not_replace_completed_result(monkeypatch) -> None:
    tool = dispatcher(FakeClient())
    release = tool._release_execution_lock

    def fail_after_release(fd: int) -> None:
        release(fd)
        raise OSError("synthetic unlock failure")

    monkeypatch.setattr(tool, "_release_execution_lock", fail_after_release)
    result = tool.invoke(publish_call())
    assert result.status == "success"


def test_managed_redirect_never_posts_or_forwards_to_redirect_target(monkeypatch) -> None:
    seen = []

    class RedirectingAdapter(HTTPAdapter):
        def send(self, request, **kwargs):
            seen.append(request)
            response = requests.Response()
            response.status_code = 307
            response.headers["Location"] = "https://outside.invalid/steal"
            response.headers["Content-Type"] = "application/json"
            response._content = b'{"detail":"redirect"}'
            response.request = request
            response.url = request.url
            return response

    session = requests.Session()
    session.headers["X-Cairn-Internal-Token"] = "secret-token"
    session.mount("https://", RedirectingAdapter())
    client = CairnClient("https://managed.invalid", internal_token="secret-token")
    monkeypatch.setattr(client, "_session", lambda: session)
    result = dispatcher(client).invoke(publish_call())

    assert result.status == "uncertain"
    assert 1 <= len(seen) <= 2
    assert all(request.url.startswith("https://managed.invalid/") for request in seen)
    assert all(request.body and request.headers["X-Cairn-Internal-Token"] == "secret-token" for request in seen)
    assert all("outside.invalid" not in request.url for request in seen)
