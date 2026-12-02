from __future__ import annotations

import copy
import time

import pytest
import requests

from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.runtime.runtime_terminal import (
    CleanupAttempt,
    begin_cleanup_observation,
    cleanup_owner_digest,
    cleanup_payload,
    report_cleanup_confirmed,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.tasks import decide, execute
from cairn.dispatcher.tasks.common import WorkerProcessPreLaunchError
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task
from cairn.server.models import Fact

from conftest import (
    FakeClient,
    FakeContainerManager,
    FakeDriver,
    FakeLease,
    make_config,
    make_decision_identity,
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
         cancellation: TaskCancellation | None = None, process_runner=None):
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    store = StepRecoveryStore(tmp_path / "recovery")
    _install_runtime(monkeypatch, process_result)
    if process_runner is not None:
        monkeypatch.setattr(execute, "_run_process", process_runner)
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


def test_strong_process_tree_evidence_records_cleanup_after_terminal(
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
            reaped=True,
            pipes_drained=True,
            processes_remaining=0,
            cleanup_supervisor_id="windows-job-object-v1",
        ),
    )

    assert outcome == "success"
    assert record is not None
    assert record["status"] == "done"
    assert record["runtime_seq"] == 2
    assert record["cleanup_confirmed"] is True
    assert [event[3] for event in client.runtime_events] == [
        "runtime_terminal",
        "cleanup_confirmed",
    ]
    cleanup = client.runtime_events[1]
    assert cleanup[2] == 2
    assert cleanup[4] == {
        "supervisor_id": "windows-job-object-v1",
        "processes_remaining": 0,
        "reaped": True,
        "pipes_drained": True,
        "note": "all launched processes are absent from their owned Windows Jobs",
    }
    assert cleanup[5] == record["cleanup_event_key"]


def test_process_group_absence_without_owned_windows_job_stays_unconfirmed(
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
            reaped=True,
            pipes_drained=True,
            processes_remaining=0,
        ),
    )

    assert outcome == "success"
    assert record is not None
    assert record.get("cleanup_confirmed") is False
    assert [event[3] for event in client.runtime_events] == ["runtime_terminal"]


def test_unobserved_later_process_attempt_prevents_cleanup_confirmation(
    monkeypatch, tmp_path,
) -> None:
    client = FakeClient(make_project(steps=[make_step()]))
    first = ProcessResult(
        0,
        "not-json",
        "",
        reaped=True,
        pipes_drained=True,
        processes_remaining=0,
        cleanup_supervisor_id="windows-job-object-v1",
    )
    calls = 0

    def process(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return first
        raise RuntimeError("second launch result unavailable")

    outcome, record, *_ = _run(
        monkeypatch, tmp_path, client, first, process_runner=process,
    )

    assert calls == 2
    assert outcome == "failed"
    assert record is not None
    assert record.get("cleanup_confirmed") is False
    assert record["cleanup_observation"]["process_count"] == 2
    assert record["cleanup_observation"]["confirmed_count"] == 1
    assert record.get("cleanup_payload") is None
    assert [event[3] for event in client.runtime_events] == ["runtime_terminal"]


def test_cleanup_attempt_is_durable_before_a_recovery_process_can_crash(
    monkeypatch, tmp_path,
) -> None:
    client = FakeClient(make_project(steps=[make_step()]))
    first = ProcessResult(
        0,
        "not-json",
        "",
        reaped=True,
        pipes_drained=True,
        processes_remaining=0,
        cleanup_supervisor_id="windows-job-object-v1",
    )
    calls = 0

    def process(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return first
        raise KeyboardInterrupt("simulated host crash after launch admission")

    with pytest.raises(KeyboardInterrupt):
        _run(monkeypatch, tmp_path, client, first, process_runner=process)

    record = StepRecoveryStore(tmp_path / "recovery").load("proj_001", "s001")
    assert record is not None
    assert record["cleanup_observation"]["process_count"] == 2
    assert record["cleanup_observation"]["confirmed_count"] == 1
    assert record.get("cleanup_payload") is None
    assert [event[3] for event in client.runtime_events] == []


def test_restarted_decision_keeps_unobserved_prior_process_in_cleanup_ledger() -> None:
    runtime_observation = {}
    decide._restore_decision_cleanup_observation(
        {
            "cleanup_observation": {
                "process_count": 1,
                "confirmed_count": 0,
                "confirmed_empty": True,
                "pipes_drained": True,
                "supervisor_id": None,
            },
        },
        runtime_observation,
    )
    before = copy.deepcopy(runtime_observation["cleanup_observation"])
    with pytest.raises(ValueError, match="legacy cleanup observation"):
        decide.begin_cleanup_observation(runtime_observation)
    with pytest.raises(ValueError, match="aggregate launch accounting"):
        decide.record_cleanup_observation(
            runtime_observation,
            ProcessResult(
                0,
                "",
                "",
                False,
                False,
                reaped=True,
                processes_remaining=0,
                pipes_drained=True,
                cleanup_supervisor_id="windows-job-object-v1",
            ),
            attempt_recorded=True,
        )

    assert runtime_observation["cleanup_observation"] == before
    assert runtime_observation["cleanup_observation"]["process_count"] == 1
    assert runtime_observation["cleanup_observation"]["confirmed_count"] == 0
    assert decide.cleanup_payload(runtime_observation["cleanup_observation"]) is None


def _owned_windows_job_observation():
    return {
        "supervisor_id": "windows-job-object-v1",
        "process_count": 1,
        "confirmed_count": 1,
        "confirmed_empty": True,
        "pipes_drained": True,
    }


def test_v2_result_and_rollback_require_exact_attempt_owner_token() -> None:
    runtime = {}
    token = begin_cleanup_observation(runtime, owner_digest="a" * 64)
    assert isinstance(token, CleanupAttempt)
    before = copy.deepcopy(runtime["cleanup_observation"])
    wrong_owner = CleanupAttempt(token.attempt_id, "b" * 64, token.previous_observation)
    process = ProcessResult(
        0, "", "", reaped=True, processes_remaining=0, pipes_drained=True,
        cleanup_supervisor_id="windows-job-object-v1",
    )

    with pytest.raises(ValueError, match="does not match"):
        decide.record_cleanup_observation(
            runtime, process, attempt=wrong_owner, attempt_recorded=True,
        )
    assert runtime["cleanup_observation"] == before
    with pytest.raises(ValueError, match="exact pending"):
        decide.rollback_rejected_cleanup_attempt(runtime, wrong_owner)
    assert runtime["cleanup_observation"] == before
    with pytest.raises(ValueError, match="requires its exact token"):
        decide.record_cleanup_observation(runtime, process, attempt_recorded=True)
    assert runtime["cleanup_observation"] == before


def test_terminal_decision_reports_owned_windows_job_cleanup() -> None:
    client = FakeClient(make_project())
    identity = make_decision_identity()
    events = []
    client.get_decision_state = lambda *_args: ApiResult(  # type: ignore[method-assign]
        200,
        type("State", (), {"current": False, "status": "succeeded"})(),
    )

    def record(*args):
        events.append(args)
        return ApiResult(200, {})

    client.record_runtime_event = record  # type: ignore[method-assign]
    class Store:
        def save(self, _record):
            return None

    observation = _owned_windows_job_observation()
    cleanup = cleanup_payload(observation)
    record = {
        "project_id": "p1",
        "status": "done",
        "cleanup_observation": observation,
        "cleanup_payload": cleanup,
        "cleanup_event_key": "stable-cleanup-key",
        "cleanup_confirmed": False,
    }

    assert decide._deliver_decision_cleanup(
        client, Store(), record, identity,
    ) == "delivered"

    assert len(events) == 1
    assert events[0][0:4] == ("p1", identity, 1, "cleanup_confirmed")
    assert events[0][4] == cleanup
    assert events[0][5] == "stable-cleanup-key"
    assert record["cleanup_confirmed"] is True
    assert record["status"] == "done"


def test_definitive_cleanup_rejection_blocks_automatic_redelivery() -> None:
    identity = make_execute_identity()
    observation = _owned_windows_job_observation()
    payload = cleanup_payload(observation)
    record = {
        "status": "done",
        "cleanup_observation": observation,
        "cleanup_payload": payload,
        "runtime_seq": 1,
        "runtime_terminal_recorded": True,
        "cleanup_confirmed": False,
        "cleanup_event_key": "cleanup-key",
    }
    client = type(
        "Client", (), {
            "record_runtime_event": lambda _self, *_args: ApiResult(409, {}),
        },
    )()
    result = report_cleanup_confirmed(
        client,
        "proj_001",
        identity,
        record,
        payload,
        "done",
        lambda **updates: record.update(updates),
    )

    assert result.status_code == 409
    assert record["status"] == "needs_attention"
    assert record["reason"] == "cleanup_event_rejected"
    assert record["cleanup_delivery_blocked"] is True


def test_decision_cleanup_response_loss_keeps_stable_durable_event() -> None:
    client = FakeClient(make_project())
    identity = make_decision_identity()
    client.get_decision_state = lambda *_args: ApiResult(  # type: ignore[method-assign]
        200,
        type("State", (), {"current": False, "status": "succeeded"})(),
    )
    sent_keys = []
    responses = iter([ApiResult(0, text="lost"), ApiResult(200, {})])

    def send(*args):
        sent_keys.append(args[5])
        return next(responses)

    client.record_runtime_event = send  # type: ignore[method-assign]

    class Store:
        def save(self, _record):
            return None

    observation = _owned_windows_job_observation()
    record = {
        "project_id": "p1",
        "status": "done",
        "cleanup_observation": observation,
        "cleanup_payload": cleanup_payload(observation),
        "cleanup_event_key": "stable-decision-cleanup",
        "cleanup_confirmed": False,
    }

    assert decide._deliver_decision_cleanup(
        client, Store(), record, identity,
    ) == "cleanup_pending"
    assert record["status"] == "cleanup_event_pending"
    assert decide._deliver_decision_cleanup(
        client, Store(), record, identity,
    ) == "delivered"
    assert sent_keys == ["stable-decision-cleanup", "stable-decision-cleanup"]
    assert record["cleanup_confirmed"] is True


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
        [
            ApiResult(0, text="response lost"),
            ApiResult(200, {
                "execution_id": identity.execution_id,
                "runtime_seq": 1,
                "type": "runtime_terminal",
                "event_seq": 1,
                "cleanup_confirmed": False,
            }),
            ApiResult(200, {
                "execution_id": identity.execution_id,
                "runtime_seq": 2,
                "type": "cleanup_confirmed",
                "event_seq": 2,
                "cleanup_confirmed": True,
            }),
        ]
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
            reaped=True,
            pipes_drained=True,
            processes_remaining=0,
            cleanup_supervisor_id="windows-job-object-v1",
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
    assert final["runtime_seq"] == 2
    assert final["cleanup_confirmed"] is True
    assert conclude_keys == ["commit-key", "commit-key"]
    assert event_keys == [
        pending_event["runtime_terminal_key"],
        pending_event["runtime_terminal_key"],
        final["cleanup_event_key"],
    ]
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


def test_legacy_v1_attempt_is_accounted_but_not_forwarded_to_local_process(
    monkeypatch, tmp_path,
) -> None:
    from cairn.dispatcher.config import LocalConfig
    from cairn.dispatcher.runtime.local_backend import LocalBackend

    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    backend._linux_supervisor_store = None  # type: ignore[attr-defined]
    forwarded = []
    events = []

    class Process:
        @staticmethod
        def start(admission=None) -> None:
            events.append("job_assigned")
            assert admission is None or admission()
            events.append("target_released")

        @staticmethod
        def communicate(timeout=None) -> ProcessResult:
            return ProcessResult(
                0, "", "", reaped=True, processes_remaining=0,
                pipes_drained=True, cleanup_supervisor_id="windows-job-object-v1",
            )

    def build_process(*_args, **kwargs):
        forwarded.append(kwargs.get("cleanup_attempt"))
        return Process()

    backend.build_exec_process = build_process  # type: ignore[method-assign]
    runtime = {
        "cleanup_observation": {
            "process_count": 0,
            "confirmed_count": 0,
            "confirmed_empty": True,
            "pipes_drained": True,
            "supervisor_id": None,
        }
    }
    checkpoints = []

    def checkpoint(**updates):
        checkpoints.append(copy.deepcopy(updates))

    result = execute._run_observed_process(
        backend,
        str(tmp_path),
        make_config().workers[0],
        ["command"],
        phase="execute",
        timeout=1,
        lease=FakeLease(),
        cancellation=TaskCancellation(),
        runtime_observation=runtime,
        checkpoint=checkpoint,
        owner_digest="a" * 64,
    )

    assert result.cleanup_supervisor_id == "windows-job-object-v1"
    assert forwarded == [None]
    assert events == ["job_assigned", "target_released"]
    assert checkpoints[0]["cleanup_observation"]["process_count"] == 1
    assert runtime["cleanup_observation"]["confirmed_count"] == 1
    assert cleanup_payload(runtime["cleanup_observation"]) is not None


def test_cleanup_checkpoint_failure_precedes_cli_process_construction(
    monkeypatch,
) -> None:
    runtime = {}
    monkeypatch.setattr(
        execute,
        "_run_process",
        lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("checkpoint failure must precede process construction")
        ),
    )

    with pytest.raises(OSError, match="checkpoint save failed"):
        execute._run_observed_process(
            object(),
            "container",
            object(),
            ["command"],
            phase="execute",
            timeout=1,
            lease=None,
            cancellation=TaskCancellation(),
            runtime_observation=runtime,
            checkpoint=lambda **_updates: (_ for _ in ()).throw(
                OSError("checkpoint save failed")
            ),
            owner_digest="b" * 64,
        )


def test_definitive_prelaunch_failure_rolls_back_only_exact_new_attempt(
    monkeypatch,
) -> None:
    runtime: dict = {}
    first_owner = cleanup_owner_digest(
        "execute", "project", "created", "step", "created", "execution", 1, 1, "execute",
    )
    begin_cleanup_observation(runtime, owner_digest=first_owner)
    before = copy.deepcopy(runtime["cleanup_observation"])

    def fail(*_args, **_kwargs):
        raise WorkerProcessPreLaunchError("definitive prelaunch")

    monkeypatch.setattr(execute, "_run_process", fail)
    second_owner = cleanup_owner_digest(
        "execute", "project", "created", "step", "created", "execution", 1, 1, "pi_sdk",
    )
    with pytest.raises(WorkerProcessPreLaunchError):
        execute._run_observed_process(
            object(), "container", object(), ["command"], phase="execute",
            timeout=1, lease=object(), cancellation=TaskCancellation(),
            runtime_observation=runtime, checkpoint=lambda **_kwargs: None,
            owner_digest=second_owner,
        )
    assert runtime["cleanup_observation"] == before
