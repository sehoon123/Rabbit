from __future__ import annotations

import pytest

from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.dispatcher.tasks import execute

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
    second = execute.run_execute_task(
        config,
        client,
        FakeContainerManager(),
        project,
        "new graph",
        step,
        config.workers[0],
        make_execute_identity(),
        "release-key",
        "commit-key",
        TaskCancellation(),
        recovery_store=StepRecoveryStore(tmp_path / "recovery"),
    )

    recovered = store.load(project.project.id, step.id)
    assert second == "success"
    assert sent_keys == [stable_key, stable_key]
    assert recovered is not None
    assert recovered["status"] == "done"
    assert recovered["runtime_seq"] == 1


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
    second = execute.run_execute_task(
        config, client, FakeContainerManager(), project, "new graph", step,
        config.workers[0], identity, "release-key", "commit-key",
        TaskCancellation(), recovery_store=StepRecoveryStore(tmp_path / "recovery"),
    )
    restored = store.load(project.project.id, step.id)
    assert second == "commit_pending"
    assert restored is not None and restored["status"] == "commit_pending"
    assert restored["runtime_seq"] == 1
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
