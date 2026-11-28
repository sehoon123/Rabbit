from __future__ import annotations

import time

import pytest
import requests

from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.tasks import execute
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task
from cairn.server.models import Fact

from conftest import (
    FakeClient,
    FakeContainerManager,
    FakeDriver,
    FakeLease,
    make_config,
    make_execute_identity,
    make_project,
    make_step,
)


def _install_runtime(monkeypatch, process_result: ProcessResult) -> None:
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(
        execute.HeartbeatLease, "for_step", lambda *_a, **_k: FakeLease()
    )
    monkeypatch.setattr(
        execute, "_run_process", lambda *_a, **_k: process_result
    )


def _run(monkeypatch, tmp_path, client: FakeClient, process_result: ProcessResult,
         cancellation: TaskCancellation | None = None):
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "recovery")
    _install_runtime(monkeypatch, process_result)
    outcome = execute.run_execute_task(
        config,
        client,
        FakeContainerManager(),
        project,
        "graph",
        step,
        config.workers[0],
        make_execute_identity(),
        "release-key",
        "commit-key",
        cancellation or TaskCancellation(),
        recovery_store=store,
    )
    return outcome, store.load(project.project.id, step.id), store, config, project, step


def test_success_records_one_runtime_terminal_and_keeps_cleanup_unconfirmed(
    monkeypatch, tmp_path,
) -> None:
    client = FakeClient(make_project(steps=[make_step()]))

    outcome, record, *_ = _run(
        monkeypatch,
        tmp_path,
        client,
        ProcessResult(
            0,
            '{"accepted":true,"data":{"description":"durable result"}}',
            "",
        ),
    )

    assert outcome == "success"
    assert record is not None
    assert record["status"] == "done"
    assert record["runtime_seq"] == 1
    assert record["runtime_terminal_recorded"] is True
    assert len(client.runtime_events) == 1
    _, identity, runtime_seq, event_type, payload, key = client.runtime_events[0]
    assert identity == make_execute_identity()
    assert runtime_seq == 1
    assert event_type == "runtime_terminal"
    assert payload == {"outcome": "settled", "exit_code": None, "reason": None}
    assert key == record["runtime_terminal_key"]
    assert all(event[3] != "cleanup_confirmed" for event in client.runtime_events)


def test_response_loss_then_restart_replays_only_same_runtime_event(
    monkeypatch, tmp_path,
) -> None:
    client = FakeClient(make_project(steps=[make_step()]))
    sent_keys: list[str] = []

    def lose_response(project_id, identity, runtime_seq, type, payload, key):
        sent_keys.append(key)
        client.runtime_events.append(
            (project_id, identity, runtime_seq, type, payload, key)
        )
        return ApiResult(0, text="response lost")

    client.record_runtime_event = lose_response  # type: ignore[method-assign]
    first, record, store, config, project, step = _run(
        monkeypatch,
        tmp_path,
        client,
        ProcessResult(
            0,
            '{"accepted":true,"data":{"description":"durable result"}}',
            "",
        ),
    )
    assert first == "success"
    assert record is not None and record["status"] == "runtime_event_pending"
    stable_key = record["runtime_terminal_key"]
    record["retry_after"] = 0
    store.save(record)

    monkeypatch.setattr(
        execute,
        "_run_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("process action must not replay")
        ),
    )
    client.conclude_step = lambda *_a, **_k: (_ for _ in ()).throw(  # type: ignore[method-assign]
        AssertionError("conclude must not replay while event is pending")
    )
    client.release_step = lambda *_a, **_k: (_ for _ in ()).throw(  # type: ignore[method-assign]
        AssertionError("release must not replay while event is pending")
    )

    def replay_receipt(project_id, identity, runtime_seq, type, payload, key):
        sent_keys.append(key)
        return ApiResult(
            200,
            {
                "execution_id": identity.execution_id,
                "runtime_seq": runtime_seq,
                "type": type,
                "event_seq": 1,
                "cleanup_confirmed": False,
            },
        )

    client.record_runtime_event = replay_receipt  # type: ignore[method-assign]
    second = run_runtime_event_task(
        client,
        project.project.id,
        step.id,
        StepRecoveryStore(tmp_path / "recovery"),
    )

    recovered = store.load(project.project.id, step.id)
    assert second == "delivered"
    assert sent_keys == [stable_key, stable_key]
    assert recovered is not None
    assert recovered["status"] == "done"
    assert recovered["runtime_seq"] == 1
    assert recovered["runtime_terminal_recorded"] is True


@pytest.mark.parametrize(
    ("response", "expected_status"),
    [
        (ApiResult(503, text="unavailable"), "runtime_event_pending"),
        (ApiResult(422, text="invalid"), "needs_attention"),
    ],
)
def test_runtime_event_5xx_stays_pending_but_4xx_needs_attention(
    monkeypatch, tmp_path, response: ApiResult, expected_status: str,
) -> None:
    client = FakeClient(make_project(steps=[make_step()]))
    client.record_runtime_event = lambda *_a, **_k: response  # type: ignore[method-assign]

    outcome, record, *_ = _run(
        monkeypatch,
        tmp_path,
        client,
        ProcessResult(
            0,
            '{"accepted":true,"data":{"description":"durable result"}}',
            "",
        ),
    )

    assert outcome == "success"
    assert record is not None
    assert record["status"] == expected_status
    assert record["runtime_seq"] == 0
    assert record["post_event_status"] == "done"
    if expected_status == "needs_attention":
        assert record["reason"] == "runtime_event_rejected"


def test_commit_pending_event_recovery_restores_commit_then_concludes_without_action_replay(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "recovery")
    identity = make_execute_identity()
    conclude_responses = iter(
        [ApiResult(0, text="response lost"), ApiResult(200, {"fact": {"id": "f002"}})]
    )
    conclude_keys: list[str] = []

    def conclude_step(
        _project_id, _step_id, _worker, _description, _identity, key, finding=None,
    ):
        conclude_keys.append(key)
        return next(conclude_responses)

    client.conclude_step = conclude_step  # type: ignore[method-assign]
    event_responses = iter(
        [ApiResult(0, text="response lost"), ApiResult(200, {
            "execution_id": identity.execution_id,
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "event_seq": 1,
            "cleanup_confirmed": False,
        })]
    )
    event_keys: list[str] = []

    def record_event(_project_id, _identity, _seq, _type, _payload, key):
        event_keys.append(key)
        return next(event_responses)

    client.record_runtime_event = record_event  # type: ignore[method-assign]
    _install_runtime(
        monkeypatch,
        ProcessResult(
            0,
            '{"accepted":true,"data":{"description":"durable result"}}',
            "",
        ),
    )

    first = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "graph", step,
        config.workers[0], identity, "release-key", "commit-key",
        TaskCancellation(), recovery_store=store,
    )
    pending_event = store.load(project.project.id, step.id)
    assert first == "commit_pending"
    assert pending_event is not None
    assert pending_event["status"] == "runtime_event_pending"
    assert pending_event["post_event_status"] == "commit_pending"
    pending_event["retry_after"] = 0
    store.save(pending_event)

    monkeypatch.setattr(
        execute,
        "_run_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("process action must not replay")
        ),
    )
    second = run_runtime_event_task(
        client,
        project.project.id,
        step.id,
        StepRecoveryStore(tmp_path / "recovery"),
    )
    restored = store.load(project.project.id, step.id)
    assert second == "delivered"
    assert restored is not None and restored["status"] == "commit_pending"
    assert restored["runtime_seq"] == 1
    assert restored["runtime_terminal_recorded"] is True
    restored["retry_after"] = 0
    store.save(restored)

    third = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "newer graph", step,
        config.workers[0], identity, "release-key", "commit-key",
        TaskCancellation(), recovery_store=StepRecoveryStore(tmp_path / "recovery"),
    )
    final = store.load(project.project.id, step.id)
    assert third == "success"
    assert final is not None and final["status"] == "done"
    assert final["runtime_seq"] == 1
    assert conclude_keys == ["commit-key", "commit-key"]
    assert event_keys == [pending_event["runtime_terminal_key"]] * 2
    assert client.released == []


def test_summary_pending_emits_no_runtime_event(monkeypatch, tmp_path) -> None:
    config = make_config()
    config.workers[0].type = "pi"
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "recovery")
    _install_runtime(monkeypatch, ProcessResult(1, "", "failed"))

    outcome = execute.run_execute_task(
        config,
        client,
        FakeContainerManager(),
        project,
        "graph",
        step,
        config.workers[0],
        make_execute_identity(),
        "release-key",
        "commit-key",
        TaskCancellation(),
        recovery_store=store,
    )

    record = store.load(project.project.id, step.id)
    assert outcome == "summary_pending"
    assert record is not None and record["status"] == "summary_pending"
    assert record["runtime_seq"] == 0
    assert client.runtime_events == []


@pytest.mark.parametrize(
    ("process_result", "cancel_reason", "expected_outcome", "expected_reason"),
    [
        (ProcessResult(1, "", "failed"), None, "failed", "process_exit"),
        (ProcessResult(0, "", ""), "operator_stop", "cancelled", "operator_stop"),
    ],
)
def test_cancelled_and_failed_terminal_mapping(
    monkeypatch,
    tmp_path,
    process_result: ProcessResult,
    cancel_reason: str | None,
    expected_outcome: str,
    expected_reason: str,
) -> None:
    client = FakeClient(make_project(steps=[make_step()]))
    cancellation = TaskCancellation()
    if cancel_reason is not None:
        cancellation.cancel(cancel_reason)

    outcome, record, *_ = _run(
        monkeypatch, tmp_path, client, process_result, cancellation
    )

    assert outcome == expected_outcome
    assert record is not None and record["runtime_seq"] == 1
    assert client.runtime_events[0][4] == {
        "outcome": "cancelled" if cancel_reason else "failed",
        "exit_code": None,
        "reason": expected_reason,
    }
    assert client.runtime_events[0][3] == "runtime_terminal"


def _save_running_record(
    store: StepRecoveryStore,
    config,
    project,
    step,
    *,
    runtime_seq: int,
    runtime_terminal_recorded: bool,
) -> None:
    identity = make_execute_identity()
    store.save(
        {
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
            "runtime_seq": runtime_seq,
            "runtime_terminal_recorded": runtime_terminal_recorded,
            "runtime_terminal_key": "runtime-terminal-key",
            "session": None,
            "graph_yaml": "graph",
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": time.time(),
            "retry_after": 0,
        }
    )


def _save_sdk_finish_marker(store, config, project, step) -> dict:
    identity = make_execute_identity()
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
        "runtime_terminal_key": "stable-event-key",
        "sdk_domain_finished": True,
        "sdk_outcome_fact_id": "f-sdk",
        "summary_attempts": 0,
        "commit_attempts": 0,
        "retry_after": 0,
    }
    store.save(record)
    return record


def test_preadvanced_runtime_sequence_emits_terminal_at_next_sequence(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "recovery")
    _save_running_record(
        store,
        config,
        project,
        step,
        runtime_seq=7,
        runtime_terminal_recorded=False,
    )
    _install_runtime(
        monkeypatch,
        ProcessResult(
            0,
            '{"accepted":true,"data":{"description":"durable result"}}',
            "",
        ),
    )

    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "graph", step,
        config.workers[0], make_execute_identity(), "release-key", "commit-key",
        TaskCancellation(), recovery_store=store,
    )

    record = store.load(project.project.id, step.id)
    assert outcome == "success"
    assert record is not None
    assert record["runtime_seq"] == 8
    assert record["runtime_terminal_recorded"] is True
    assert client.runtime_events[0][2] == 8


def test_recorded_terminal_is_not_emitted_again(monkeypatch, tmp_path) -> None:
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "recovery")
    _save_running_record(
        store,
        config,
        project,
        step,
        runtime_seq=7,
        runtime_terminal_recorded=True,
    )
    _install_runtime(
        monkeypatch,
        ProcessResult(
            0,
            '{"accepted":true,"data":{"description":"durable result"}}',
            "",
        ),
    )

    outcome = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "graph", step,
        config.workers[0], make_execute_identity(), "release-key", "commit-key",
        TaskCancellation(), recovery_store=store,
    )

    record = store.load(project.project.id, step.id)
    assert outcome == "success"
    assert record is not None
    assert record["runtime_seq"] == 7
    assert record["runtime_terminal_recorded"] is True
    assert client.runtime_events == []


def test_post_ack_checkpoint_failure_retains_pending_event_and_key(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "recovery")
    identity = make_execute_identity()
    event = {
        "runtime_seq": 4,
        "type": "runtime_terminal",
        "payload": {"outcome": "failed", "exit_code": None, "reason": "failed"},
    }
    store.save(
        {
            "project_id": project.project.id,
            "step_id": step.id,
            "status": "runtime_event_pending",
            "instance": [project.project.created_at, step.created_at],
            "execution_id": identity.execution_id,
            "project_epoch": identity.project_epoch,
            "generation": identity.generation,
            "lease_expires_at": identity.lease_expires_at,
            "worker": config.workers[0].name,
            "worker_identity": worker_identity(config.workers[0]),
            "release_key": "release-key",
            "commit_key": "commit-key",
            "runtime_seq": 3,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "stable-event-key",
            "runtime_event": event,
            "post_event_status": "needs_attention",
            "runtime_event_outcome": "failed",
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": time.time(),
            "retry_after": 0,
        }
    )
    save = store.save
    calls = 0

    def fail_first_save(value):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("injected post-ack persistence failure")
        save(value)

    monkeypatch.setattr(store, "save", fail_first_save)

    outcome = run_runtime_event_task(client, project.project.id, step.id, store)

    record = StepRecoveryStore(tmp_path / "recovery").load(project.project.id, step.id)
    assert outcome == "pending"
    assert record is not None
    assert record["status"] == "runtime_event_pending"
    assert record["runtime_event"] == event
    assert record["runtime_terminal_key"] == "stable-event-key"
    assert record["runtime_terminal_recorded"] is False
    assert client.runtime_events[0][5] == "stable-event-key"


@pytest.mark.parametrize(
    ("mutation", "expected_reason"),
    [
        ("step_to", "sdk_finish_marker_step_fact_mismatch"),
        ("fact_missing", "sdk_finish_marker_fact_missing"),
        ("producer", "sdk_finish_marker_execution_mismatch"),
        ("instance", "sdk_finish_marker_instance_changed"),
    ],
)
def test_sdk_finish_marker_project_mismatch_never_sends_event(
    tmp_path, mutation: str, expected_reason: str,
) -> None:
    config = make_config()
    identity = make_execute_identity()
    step = make_step().model_copy(update={"to": "f-sdk"})
    project = make_project(steps=[step])
    project.facts.append(Fact(
        id="f-sdk", description="finished", producer_step_id=step.id,
        producer_execution_id=(
            "00000000-0000-4000-8000-000000000099"
            if mutation == "producer" else identity.execution_id
        ),
    ))
    if mutation == "step_to":
        project.steps[0] = step.model_copy(update={"to": "f-other"})
    elif mutation == "fact_missing":
        project.facts = [fact for fact in project.facts if fact.id != "f-sdk"]
    store = StepRecoveryStore(tmp_path / "recovery")
    store.save(
        {
            "project_id": project.project.id,
            "step_id": step.id,
            "status": "running",
            "instance": [
                "different" if mutation == "instance" else project.project.created_at,
                step.created_at,
            ],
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
            "runtime_terminal_key": "stable-event-key",
            "sdk_domain_finished": True,
            "sdk_outcome_fact_id": "f-sdk",
            "summary_attempts": 0,
            "commit_attempts": 0,
            "retry_after": 0,
        }
    )
    client = FakeClient(project)

    outcome = run_runtime_event_task(
        client, project.project.id, step.id, store, project,
    )

    record = store.load(project.project.id, step.id)
    assert outcome == "needs_attention"
    assert record is not None and record["status"] == "needs_attention"
    assert record["reason"] == expected_reason
    assert client.runtime_events == []


@pytest.mark.parametrize(
    ("failure", "expected_outcome", "expected_status", "expected_reason"),
    [
        ("404", "needs_attention", "needs_attention", "sdk_finish_marker_project_missing"),
        ("transient", "pending", "running", None),
    ],
)
def test_sdk_finish_marker_fresh_project_get_disposition(
    tmp_path, failure: str, expected_outcome: str,
    expected_status: str, expected_reason: str | None,
) -> None:
    config = make_config()
    step = make_step().model_copy(update={"to": "f-sdk"})
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "recovery")
    record = _save_sdk_finish_marker(store, config, project, step)

    class FailingGetClient:
        def get_project(self, _project_id):
            if failure == "404":
                response = requests.Response()
                response.status_code = 404
                raise requests.HTTPError("missing", response=response)
            raise requests.ConnectionError("temporary transport failure")

        def record_runtime_event(self, *_args, **_kwargs):
            raise AssertionError("fresh GET failure must not POST an event")

    outcome = run_runtime_event_task(
        FailingGetClient(), project.project.id, step.id, store,
    )

    loaded = store.load(record["project_id"], record["step_id"])
    assert outcome == expected_outcome
    assert loaded is not None and loaded["status"] == expected_status
    assert loaded.get("reason") == expected_reason
    if failure == "transient":
        assert loaded["retry_after"] > time.time()
        assert store.sdk_finish_marker(loaded)
    else:
        assert store.sdk_finish_record(loaded)
        assert not store.sdk_finish_marker(loaded)


def test_runtime_event_task_rejects_unreadable_stored_identity_before_send(
    tmp_path,
) -> None:
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    store = StepRecoveryStore(tmp_path / "recovery")
    identity = make_execute_identity()
    store.save(
        {
            "project_id": project.project.id,
            "step_id": step.id,
            "status": "runtime_event_pending",
            "instance": [project.project.created_at, step.created_at],
            "execution_id": identity.execution_id,
            "project_epoch": identity.project_epoch,
            "generation": identity.generation,
            "lease_expires_at": "not-a-timestamp",
            "commit_key": "commit-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "stable-event-key",
            "runtime_event": {
                "runtime_seq": 1,
                "type": "runtime_terminal",
                "payload": {"outcome": "failed", "exit_code": None, "reason": "failed"},
            },
            "post_event_status": "needs_attention",
            "runtime_event_outcome": "failed",
            "retry_after": 0,
        }
    )

    outcome = run_runtime_event_task(client, project.project.id, step.id, store)

    record = store.load(project.project.id, step.id)
    assert outcome == "needs_attention"
    assert record is not None
    assert record["status"] == "needs_attention"
    assert record["reason"] == "runtime_event_identity_unreadable"
    assert client.runtime_events == []
