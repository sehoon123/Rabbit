from __future__ import annotations

import json
import time

import pytest

from cairn.dispatcher.protocol.client import ApiResult, ExecuteIdentity
from cairn.dispatcher.runtime import fs as runtime_fs
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.tasks.execute import run_execute_task
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task

from cairn.server.models import Fact
from conftest import make_config, make_project, make_step


def _identity(execution_id: str, generation: int) -> ExecuteIdentity:
    return ExecuteIdentity(
        execution_id=execution_id,
        project_epoch=0,
        generation=generation,
        lease_expires_at="2099-01-01T00:00:00Z",
    )


def test_claim_pending_round_trips_without_execution_identity(tmp_path) -> None:
    root = tmp_path / "recovery"
    first = StepRecoveryStore(root)
    first.save(
        {
            "project_id": "proj_001",
            "step_id": "s001",
            "status": "claim_pending",
            "instance": ["2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z"],
            "worker": "worker-a",
            "worker_identity": "identity-hash",
            "submission_key": "stable-claim-key",
            "release_key": "stable-release-key",
            "commit_key": "stable-commit-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "stable-runtime-terminal-key",
            "claim_attempts": 1,
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": time.time(),
            "last_claim_attempt": time.time(),
            "retry_after": 0,
        }
    )

    loaded = StepRecoveryStore(root).load("proj_001", "s001")

    assert loaded is not None
    assert loaded["status"] == "claim_pending"
    assert loaded["submission_key"] == "stable-claim-key"
    assert loaded["commit_key"] == "stable-commit-key"
    assert "execution_id" not in loaded
    assert StepRecoveryStore.eligible(loaded)


def test_step_recovery_rejects_duplicate_json_members_without_rewriting(tmp_path) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    store.save({
        "project_id": "proj_001",
        "step_id": "s001",
        "status": "claim_pending",
        "instance": ["project-created", "step-created"],
        "worker": "worker-a",
        "worker_identity": "identity-hash",
        "submission_key": "submission-key",
        "release_key": "release-key",
        "commit_key": "commit-key",
        "created_at": time.time(),
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "terminal-key",
    })
    path = store._path("proj_001", "s001")
    assert store.load("proj_001", "s001")["status"] == "claim_pending"
    ambiguous = path.read_text(encoding="utf-8").replace(
        '"project_id"', '"project_id":"other","project_id"', 1,
    )
    path.write_text(ambiguous, encoding="utf-8")
    before = path.read_bytes()

    loaded = store.load("proj_001", "s001")

    assert loaded["reason"] == "checkpoint_unreadable"
    assert path.read_bytes() == before


def test_step_recovery_utf8_write_and_cp1252_legacy_read_preserve_bytes(tmp_path) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = {
        "project_id": "proj_001", "step_id": "s001", "status": "claim_pending",
        "instance": ["project-created", "step-created"], "worker": "café",
        "worker_identity": "identity-hash", "submission_key": "submission-key",
        "release_key": "release-key", "commit_key": "commit-key",
        "created_at": time.time(), "runtime_seq": 0,
        "runtime_terminal_recorded": False, "runtime_terminal_key": "terminal-key",
    }
    store.save(record)
    path = store._path("proj_001", "s001")
    assert b"caf\xc3\xa9" in path.read_bytes()
    path.write_bytes(path.read_text(encoding="utf-8").encode("cp1252"))
    before = path.read_bytes()

    loaded = store.load("proj_001", "s001")

    assert loaded["worker"] == "café"
    assert path.read_bytes() == before


class _TrackedRecoveryBytes(bytes):
    attempts: list[str]

    def __new__(cls, value: bytes):
        instance = super().__new__(cls, value)
        instance.attempts = []
        return instance

    def decode(self, encoding="utf-8", errors="strict"):
        self.attempts.append(encoding)
        return super().decode(encoding, errors)


def test_legacy_codec_aliases_are_deduplicated_by_codec_identity(monkeypatch) -> None:
    class AlwaysUndecodable(_TrackedRecoveryBytes):
        def decode(self, encoding="utf-8", errors="strict"):
            self.attempts.append(encoding)
            raise UnicodeDecodeError(encoding, self, 0, 1, "test failure")

    encoded = AlwaysUndecodable(b"x")
    monkeypatch.setattr(
        runtime_fs.locale, "getpreferredencoding", lambda _setlocale: "windows-1252",
    )

    with pytest.raises(UnicodeDecodeError):
        runtime_fs.decode_recovery_json(
            encoded,
            allow_legacy_execute_codec=True,
            reject_nonfinite=False,
        )
    assert encoded.attempts == ["utf-8", "cp1252"]


@pytest.mark.parametrize("preferred", ["ascii", "cp932"])
def test_legacy_codec_fallback_uses_cp1252_only_after_decode_failure(
    monkeypatch, preferred,
) -> None:
    encoded = _TrackedRecoveryBytes(b'{"worker":"\x82"}')
    monkeypatch.setattr(
        runtime_fs.locale, "getpreferredencoding", lambda _setlocale: preferred,
    )

    assert runtime_fs.decode_recovery_json(
        encoded,
        allow_legacy_execute_codec=True,
        reject_nonfinite=False,
    ) == {"worker": "‚"}
    assert encoded.attempts == ["utf-8", preferred, "cp1252"]


def test_successfully_decoded_invalid_json_has_no_codec_or_parse_fallback(
    monkeypatch,
) -> None:
    encoded = _TrackedRecoveryBytes(b'{"duplicate":1,"duplicate":2}')
    monkeypatch.setattr(
        runtime_fs.locale, "getpreferredencoding", lambda _setlocale: "cp932",
    )
    parses = 0
    real_load = runtime_fs.load_unique_json

    def observe_parse(source, *, reject_nonfinite):
        nonlocal parses
        parses += 1
        return real_load(source, reject_nonfinite=reject_nonfinite)

    monkeypatch.setattr(runtime_fs, "load_unique_json", observe_parse)

    with pytest.raises(ValueError, match="duplicate JSON object member"):
        runtime_fs.decode_recovery_json(
            encoded,
            allow_legacy_execute_codec=True,
            reject_nonfinite=False,
        )
    assert encoded.attempts == ["utf-8"]
    assert parses == 1


def test_ready_recovery_record_refuses_different_current_execution_identity(tmp_path) -> None:
    original = _identity("00000000-0000-4000-8000-000000000001", 1)
    successor = _identity("00000000-0000-4000-8000-000000000002", 2)
    store = StepRecoveryStore(tmp_path / "recovery")
    store.save(
        {
            "project_id": "proj_001",
            "step_id": "s001",
            "status": "commit_pending",
            "execution_id": original.execution_id,
            "project_epoch": original.project_epoch,
            "generation": original.generation,
            "commit_key": "stable-commit-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "stable-runtime-terminal-key",
            "payload": {"description": "result"},
            "summary_attempts": 0,
            "commit_attempts": 1,
            "retry_after": time.time() - 1,
        }
    )

    record = store.load("proj_001", "s001")

    assert store.ready(record, original)
    assert not store.ready(record, successor)


def _sdk_marker(store: StepRecoveryStore) -> dict:
    config = make_config()
    step = make_step().model_copy(update={"to": "f-sdk"})
    project = make_project(steps=[step])
    identity = _identity("00000000-0000-4000-8000-000000000001", 1)
    record = {
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "running",
        "instance": [project.project.created_at, step.created_at],
        "execution_id": identity.execution_id,
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
        "worker": config.workers[0].name,
        "worker_identity": worker_identity(config.workers[0]),
        "release_key": "release-key",
        "commit_key": "commit-key",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "runtime-terminal-key",
        "session": None,
        "graph_yaml": "graph",
        "summary_attempts": 0,
        "commit_attempts": 0,
        "created_at": time.time(),
        "retry_after": 0,
        "sdk_domain_finished": True,
        "sdk_outcome_fact_id": "f-sdk",
    }
    store.save(record)
    return record


def test_step_instance_rollover_does_not_archive_replacement_isolation_sentinel(
    tmp_path, monkeypatch,
) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    project = make_project(steps=[make_step()])
    step = project.steps[0]
    old = {
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "claim_pending",
        "instance": ["old-project", "old-step"],
        "worker": "worker-a",
        "worker_identity": "identity-a",
        "submission_key": "submission-a",
        "release_key": "release-a",
        "commit_key": "commit-a",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "terminal-a",
        "created_at": 0,
        "retry_after": 0,
    }
    store.save(old)
    sentinel = {
        **old,
        "instance": ["isolated-project", "isolated-step"],
        "status": "needs_attention",
        "reason": "checkpoint_identity_isolated",
        "execution_id": None,
    }
    original_archive = store.archive_if_digest

    def replace_before_archive(project_id, step_id, expected_digest):
        StepRecoveryStore(store.root).save(sentinel)
        return original_archive(project_id, step_id, expected_digest)

    monkeypatch.setattr(store, "archive_if_digest", replace_before_archive)

    loaded = store.for_step(project, step)
    sentinel_bytes = store.encoded_checkpoint(sentinel)

    assert loaded is not None
    assert loaded["reason"] == "checkpoint_identity_isolated"
    assert store._path(project.project.id, step.id).read_bytes() == sentinel_bytes
    assert not list(store.root.glob("archived-*.json"))


def _set_sdk_marker_phase(store: StepRecoveryStore, record: dict, phase: str) -> dict:
    record = {
        key: value for key, value in record.items()
        if key not in {"runtime_event", "post_event_status", "runtime_event_outcome"}
    }
    record.update(
        status="needs_attention" if phase.startswith("needs_attention") else phase,
        runtime_seq=0,
        runtime_terminal_recorded=False,
    )
    if phase == "needs_attention":
        record["reason"] = "sdk_finish_marker_fact_missing"
    elif phase == "needs_attention_rejected":
        record["reason"] = "runtime_event_rejected"
    if phase in {"runtime_event_pending", "done", "needs_attention_rejected"}:
        record.update(
            runtime_event={
                "runtime_seq": 1,
                "type": "runtime_terminal",
                "payload": {
                    "outcome": "lost",
                    "exit_code": None,
                    "reason": "runtime_observation_lost_after_confirmed_sdk_finish",
                },
            },
            post_event_status="done",
            runtime_event_outcome="success",
        )
    if phase == "done":
        record.update(runtime_seq=1, runtime_terminal_recorded=True)
    store.save(record)
    return record


@pytest.mark.parametrize("candidate_kind", ["sdk", "pending"])
@pytest.mark.parametrize("replacement_time", ["before_entry", "during_post"])
def test_runtime_event_worker_never_sends_or_overwrites_replacement_checkpoint(
    tmp_path, candidate_kind: str, replacement_time: str,
) -> None:
    store = StepRecoveryStore(tmp_path / f"{candidate_kind}-{replacement_time}")
    record = _sdk_marker(store)
    if candidate_kind == "pending":
        record = _set_sdk_marker_phase(store, record, "runtime_event_pending")
    admitted_record, admitted_digest = store.load_with_digest(
        record["project_id"], record["step_id"],
    )
    assert admitted_record is not None and admitted_digest is not None
    admitted_due_at = admitted_record.get("retry_after", 0)
    replacement = {**admitted_record, "retry_after": time.time() + 3600}
    posts = 0
    replacement_bytes = b""

    if replacement_time == "before_entry":
        store.save(replacement)
        replacement_bytes = store._path(record["project_id"], record["step_id"]).read_bytes()

    class Client:
        @staticmethod
        def record_runtime_event(*_args, **_kwargs):
            nonlocal posts, replacement_bytes
            posts += 1
            current = store.load(record["project_id"], record["step_id"])
            assert current is not None
            replacement_during_post = {
                **current,
                "retry_after": time.time() + 3600,
            }
            store.save(replacement_during_post)
            replacement_bytes = store._path(
                record["project_id"], record["step_id"],
            ).read_bytes()
            return ApiResult(200, {})

    step = make_step().model_copy(update={"to": "f-sdk"})
    project = make_project(steps=[step])
    project.facts.append(Fact(
        id="f-sdk",
        description="finished",
        producer_execution_id=record["execution_id"],
        producer_step_id=step.id,
    ))
    outcome = run_runtime_event_task(
        Client(), record["project_id"], record["step_id"], store,
        project if candidate_kind == "sdk" else None,
        expected_digest=admitted_digest,
        admitted_due_at=admitted_due_at,
    )

    assert outcome == "pending"
    assert posts == (0 if replacement_time == "before_entry" else 1)
    assert store._path(record["project_id"], record["step_id"]).read_bytes() == replacement_bytes


@pytest.mark.parametrize(
    "phase",
    [
        "running",
        "runtime_event_pending",
        "done",
        "needs_attention",
        "needs_attention_rejected",
    ],
)
def test_sdk_finish_record_is_never_execute_ready(tmp_path, phase: str) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _set_sdk_marker_phase(store, _sdk_marker(store), phase)
    loaded = store.load(record["project_id"], record["step_id"])

    assert store.sdk_finish_record(loaded)
    assert store.sdk_finish_marker(loaded) is (phase == "running")
    assert store.sdk_finish_marker_due(loaded) is (phase == "running")
    assert not store.ready(loaded, _identity(record["execution_id"], 1))
    assert not store.ready(loaded, _identity(record["execution_id"], 2))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("sdk_domain_finished", 1),
        ("sdk_domain_finished", False),
        ("sdk_outcome_fact_id", ""),
        ("sdk_outcome_fact_id", "f" * 257),
        ("runtime_terminal_recorded", True),
        ("runtime_seq", 2**53 - 1),
        ("post_event_status", "done"),
        ("project_epoch", False),
        ("generation", True),
        ("execution_id", "not-a-uuid"),
        ("lease_expires_at", "not-a-timestamp"),
        ("status", "summary_pending"),
    ],
)
def test_corrupt_or_impossible_sdk_finish_marker_fails_closed(
    tmp_path, field: str, value: object,
) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _sdk_marker(store)
    record[field] = value
    store.save(record)

    loaded = store.load(record["project_id"], record["step_id"])

    assert loaded is not None
    assert loaded["status"] == "needs_attention"
    assert loaded["reason"] == "checkpoint_unreadable"
    assert not store.sdk_finish_marker(loaded)
    assert not store.eligible(loaded)


@pytest.mark.parametrize("reason", [[], {}])
def test_non_string_sdk_finish_attention_reason_fails_closed(
    tmp_path, reason: object,
) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _set_sdk_marker_phase(store, _sdk_marker(store), "needs_attention")
    record["reason"] = reason
    store.save(record)

    loaded = store.load(record["project_id"], record["step_id"])

    assert loaded == {
        "status": "needs_attention",
        "reason": "checkpoint_unreadable",
        "project_id": record["project_id"],
        "step_id": record["step_id"],
    }
    assert not store.sdk_finish_record(loaded)


@pytest.mark.parametrize(
    "phase",
    [
        "running",
        "runtime_event_pending",
        "done",
        "needs_attention",
        "needs_attention_rejected",
    ],
)
@pytest.mark.parametrize("identity_matches", [True, False])
def test_sdk_finish_record_refuses_execute_entry_without_any_action(
    tmp_path, phase: str, identity_matches: bool,
) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _set_sdk_marker_phase(store, _sdk_marker(store), phase)
    config = make_config()
    step = make_step().model_copy(update={"to": "f-sdk"})
    project = make_project(steps=[step])
    project.facts.append(Fact(
        id="f-sdk", description="finished",
        producer_execution_id=record["execution_id"], producer_step_id=step.id,
    ))
    before = store.load(project.project.id, step.id)

    class RefuseActions:
        def __getattr__(self, name):
            raise AssertionError(f"marker must not authorize {name}")

    outcome = run_execute_task(
        config, RefuseActions(), object(), project, "graph", step,
        config.workers[0], _identity(record["execution_id"], 1 if identity_matches else 2),
        "release-key", "commit-key", TaskCancellation(), recovery_store=store,
    )

    after = store.load(project.project.id, step.id)
    assert outcome == "needs_attention"
    assert after == before
    assert store.sdk_finish_record(after)


@pytest.mark.parametrize(
    "mutation",
    [
        "pending_base_sequence",
        "pending_event_sequence",
        "pending_post_target",
        "pending_outcome",
        "done_max_sequence",
        "attention_post_target",
    ],
)
def test_impossible_sdk_finish_event_phase_fails_before_send(
    tmp_path, mutation: str,
) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _set_sdk_marker_phase(
        store,
        _sdk_marker(store),
        "done" if mutation == "done_max_sequence" else "runtime_event_pending",
    )
    if mutation == "pending_base_sequence":
        record["runtime_seq"] = 1
    elif mutation == "pending_event_sequence":
        record["runtime_event"]["runtime_seq"] = 2
    elif mutation == "pending_post_target":
        record["post_event_status"] = "commit_pending"
    elif mutation == "pending_outcome":
        record["runtime_event_outcome"] = "needs_attention"
    elif mutation == "done_max_sequence":
        record["runtime_seq"] = 2**53 - 1
    else:
        record.update(
            status="needs_attention",
            reason="runtime_event_rejected",
            post_event_status="needs_attention",
        )
    store.save(record)

    class RefuseSend:
        def __getattr__(self, name):
            raise AssertionError(f"corrupt marker must not authorize {name}")

    loaded = store.load(record["project_id"], record["step_id"])
    outcome = run_runtime_event_task(
        RefuseSend(), record["project_id"], record["step_id"], store,
    )

    assert loaded is not None and loaded["status"] == "needs_attention"
    assert loaded["reason"] == "checkpoint_unreadable"
    assert outcome == "needs_attention"


def test_legacy_v1_journal_is_preserved_and_never_authorizes_replay(tmp_path) -> None:
    store = StepRecoveryStore(tmp_path / "recovery")
    legacy = {
        "version": 1,
        "project_id": "proj_001",
        "step_id": "s001",
        "status": "commit_pending",
        "execution_id": "00000000-0000-4000-8000-000000000001",
        "project_epoch": 0,
        "generation": 1,
        "commit_key": "legacy-commit-key",
        "payload": {"description": "uncertain legacy result"},
        "retry_after": 0,
    }
    source = (json.dumps(legacy, indent=2) + "\n").encode()
    path = store._path("proj_001", "s001")
    path.write_bytes(source)
    calls: list[tuple] = []

    class RefuseActions:
        def record_runtime_event(self, *args):
            calls.append(args)
            raise AssertionError("legacy journal must not authorize an event")

        def __getattr__(self, name):
            raise AssertionError(f"legacy journal must not authorize {name}")

    client = RefuseActions()
    record = store.load("proj_001", "s001")
    event_outcome = run_runtime_event_task(client, "proj_001", "s001", store)
    config = make_config()
    project = make_project(steps=[make_step()])
    execute_outcome = run_execute_task(
        config,
        client,
        RefuseActions(),
        project,
        "graph",
        project.steps[0],
        config.workers[0],
        _identity(legacy["execution_id"], legacy["generation"]),
        "replacement-release-key",
        legacy["commit_key"],
        TaskCancellation(),
        recovery_store=store,
    )

    assert record == {
        "status": "needs_attention",
        "reason": "checkpoint_unreadable",
        "project_id": "proj_001",
        "step_id": "s001",
    }
    assert not store.eligible(record)
    assert event_outcome == "needs_attention"
    assert execute_outcome == "needs_attention"
    assert calls == []
    assert path.read_bytes() == source
    assert "runtime_terminal_key" not in json.loads(path.read_text())
