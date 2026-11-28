from __future__ import annotations

from collections import deque
from collections.abc import Iterator
from concurrent.futures import Future
import hashlib
import pytest

from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import ApiResult, DecisionIdentity
from cairn.server.models import DecisionState
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.workers.health import HealthResult
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.tasks import decide, execute
from cairn.dispatcher.tasks.common import write_conclude_result_with_fact_id

from conftest import (
    FakeClient,
    FakeContainerManager,
    FakeDriver,
    FakeLease,
    make_config,
    make_execute_identity,
    make_step,
    make_project,
)


def _lease_factory(lease: FakeLease):
    return lambda *_args, **_kwargs: lease


def _decision_context(tmp_path, project, config):
    content = project.model_dump_json(by_alias=True).encode()
    identity = DecisionIdentity(
        execution_id="00000000-0000-4000-8000-000000000002",
        project_epoch=0,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
        knowledge_revision=0,
        planning_revision=0,
        event_seq=1,
        snapshot_sha256=hashlib.sha256(content).hexdigest(),
    )
    store = DecisionRecoveryStore(tmp_path / "decision-recovery")
    record = store.new_record(
        project.project, config.workers[0], "initial",
        worker_identity(config.workers[0]),
    )
    record.update(
        status="running",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=content.decode(),
    )
    store.save(record)
    return content, identity, store, record


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (ApiResult(0, text="transport lost"), "commit_pending"),
        (ApiResult(200, text="{broken", uncertain=True), "commit_pending"),
        (ApiResult(503, text="upstream error"), "commit_pending"),
        (ApiResult(403, text="inactive"), "needs_attention"),
        (ApiResult(409, text="stale"), "needs_attention"),
        (ApiResult(422, text="invalid"), "needs_attention"),
    ],
)
def test_conclude_response_classification_preserves_uncertain_commands(
    response: ApiResult, expected: str,
) -> None:
    client = FakeClient(make_project(steps=[make_step()]))
    client.conclude_step = lambda *_args, **_kwargs: response  # type: ignore[method-assign]

    result = write_conclude_result_with_fact_id(
        client,
        "proj_001",
        "s001",
        "test-worker",
        "result",
        make_execute_identity(),
        "stable-commit-key",
        source="classification-test",
    )

    assert result.status == expected
    assert client.released == []


def test_decide_writes_stored_snapshot_and_applies_one_atomic_plan(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_args, **_kwargs: ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next step"}]}}',
            "",
        ),
    )

    outcome = decide.run_decide_task(
        config, client, containers, project, snapshot_bytes, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "success"
    assert client.created_steps == []
    assert len(client.applied_plans) == 1
    delta = client.applied_plans[0][2]
    assert delta.steps[0].client_key == "step-000"
    assert delta.steps[0].description == "next step"
    assert client.released_decisions == []
    assert lease.started and lease.stopped
    assert len(containers.writes) == 1
    container_name, path, content = containers.writes[0]
    assert container_name == "container-proj_001"
    assert path.startswith("/tmp/cairn-prompts/decide-")
    assert path.endswith("/graph.yaml")
    assert "title: test" in content


def test_execute_early_plain_text_exit_uses_conclude_fallback(monkeypatch) -> None:
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    results: Iterator[ProcessResult] = iter([
        ProcessResult(0, "Need inspect files and keep working.", ""),
        ProcessResult(0, '{"accepted":true,"data":{"description":"confirmed fact"}}', ""),
    ])

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, containers, project, "facts:\n- id: f001\n", step, config.workers[0],
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    assert ("proj_001", "s001", "test-worker") == (client.concluded[0][0], client.concluded[0][1], client.concluded[0][2])
    assert len(containers.writes) == 2
    assert "/execute-" in containers.writes[0][1]
    assert "/execute_conclude-" in containers.writes[1][1]
    assert len(driver.execute_prompts) == 1
    assert len(driver.conclude_prompts) == 1
    assert lease.started and lease.stopped


def test_execute_conclude_fallback_preserves_finding(monkeypatch) -> None:
    config = make_config()
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    results: Iterator[ProcessResult] = iter([
        ProcessResult(0, "plain text", ""),
        ProcessResult(
            0,
            '{"accepted":true,"data":{"description":"confirmed","finding":'
            '{"title":"finding","severity":"high","description":"details"}}}',
            "",
        ),
    ])

    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))
    monkeypatch.setattr(execute, "_run_process", lambda *_args, **_kwargs: next(results))

    outcome = execute.run_execute_task(
        config, client, containers, project, "graph", step, config.workers[0],
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "success"
    assert client.concluded == [("proj_001", "s001", "test-worker", "confirmed")]


def test_execute_healthcheck_failure_releases_claim(monkeypatch) -> None:
    config = make_config()
    config.runtime.worker_healthcheck = "startup_and_task"
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()

    driver = FakeDriver()
    driver.health = HealthResult(ok=False, status=401, detail="unauthorized")
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", _lease_factory(lease))

    outcome = execute.run_execute_task(
        config, client, containers, project, "graph", step, config.workers[0],
        make_execute_identity(), "release-key", "commit-key", TaskCancellation(),
    )

    assert outcome == "unhealthy"
    assert client.released == [("proj_001", "s001", "test-worker")]
    assert containers.writes == []


@pytest.mark.parametrize("first_status", [0, 503])
def test_commit_pending_restart_reuses_key_without_release_or_action_replay(
    monkeypatch, tmp_path, first_status: int,
) -> None:
    config = make_config()
    config.tasks.execute.recovery_attempts = 1
    step = make_step()
    project = make_project(steps=[step])
    client = FakeClient(project)
    containers = FakeContainerManager()
    identity = make_execute_identity()
    store = StepRecoveryStore(tmp_path / "recovery")
    commit_keys: list[str] = []
    responses = iter(
        [
            ApiResult(first_status, text="response uncertain"),
            ApiResult(200, {"fact": {"id": "f002"}}),
        ]
    )

    def conclude_step(
        _project_id, _step_id, _worker, _description, _identity, idempotency_key,
        finding=None,
    ):
        commit_keys.append(idempotency_key)
        return next(responses)

    client.conclude_step = conclude_step  # type: ignore[method-assign]
    monkeypatch.setattr(execute, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(execute.HeartbeatLease, "for_step", lambda *_a, **_k: FakeLease())
    process_calls = 0

    def process_once(*_args, **_kwargs):
        nonlocal process_calls
        process_calls += 1
        return ProcessResult(
            0,
            '{"accepted":true,"data":{"description":"durable result"}}',
            "",
        )

    monkeypatch.setattr(execute, "_run_process", process_once)
    first = execute.run_execute_task(
        config, client, containers, project, "graph", step, config.workers[0],
        identity, "release-key", "durable-commit-key", TaskCancellation(),
        recovery_store=store,
    )
    record = store.load(project.project.id, step.id)

    assert first == "commit_pending"
    assert record is not None and record["status"] == "commit_pending"
    assert record["commit_key"] == "durable-commit-key"
    assert record["payload"] == {"description": "durable result"}
    assert record["runtime_seq"] == 1
    assert record["post_event_status"] == "commit_pending"
    assert len(client.runtime_events) == 1
    assert client.runtime_events[0][3] == "runtime_terminal"
    assert client.released == []

    record["retry_after"] = 0
    store.save(record)

    def action_replay(*_args, **_kwargs):
        raise AssertionError("process action must not run during commit replay")

    monkeypatch.setattr(execute, "_run_process", action_replay)
    second = execute.run_execute_task(
        config, client, containers, project, "new graph", step, config.workers[0],
        identity, "release-key", "durable-commit-key", TaskCancellation(),
        recovery_store=store,
    )

    assert second == "success"
    assert process_calls == 1
    assert commit_keys == ["durable-commit-key", "durable-commit-key"]
    assert client.released == []
    assert len(client.runtime_events) == 1
    final_record = store.load(project.project.id, step.id)
    assert final_record["status"] == "done"
    assert final_record["runtime_seq"] == 1


def test_decide_complete_is_one_plan_completion(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_args, **_kwargs: ProcessResult(
            0,
            '{"accepted":true,"data":{"complete":{"goal_id":"g001","from":["f001"],"description":"done"}}}',
            "",
        ),
    )

    outcome = decide.run_decide_task(
        config, client, containers, project, snapshot_bytes, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "success"
    assert client.applied_plans[0][2].completion.goal_id == "g001"
    assert client.completed == []


def test_decide_startup_only_mode_skips_task_healthcheck(monkeypatch, tmp_path) -> None:
    config = make_config()
    config.runtime.worker_healthcheck = "startup_only"
    project = make_project()
    client = FakeClient(project)
    containers = FakeContainerManager()
    lease = FakeLease()
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    driver = FakeDriver()

    def _boom(*_a, **_k):
        raise AssertionError("task healthcheck should be skipped")

    driver.check_health = _boom  # type: ignore[method-assign]
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", _lease_factory(lease))
    monkeypatch.setattr(
        decide,
        "run_worker_process",
        lambda *_args, **_kwargs: ProcessResult(
            0,
            '{"accepted":true,"data":{"steps":[{"from":["f001"],"description":"next"}]}}',
            "",
        ),
    )

    outcome = decide.run_decide_task(
        config, client, containers, project, snapshot_bytes, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "success"
    assert client.applied_plans[0][2].steps[0].description == "next"


def test_decide_commit_pending_restart_replays_only_exact_plan(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta(
        "steps", {"steps": [{"from": ["f001"], "description": "durable", "priority": 0}]}, identity,
    )
    expected_delta = delta.model_dump(mode="json", by_alias=True)
    record.update(status="commit_pending", plan_delta=expected_delta)
    store.save(record)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide, "get_driver",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("CLI must not rerun")),
    )

    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project, snapshot_bytes,
        config.workers[0], identity, record["release_key"], record["commit_key"],
        TaskCancellation(), store,
    )

    assert outcome == "success"
    assert len(client.applied_plans) == 1
    assert client.applied_plans[0][2].model_dump(mode="json", by_alias=True) == expected_delta
    assert client.applied_plans[0][3] == record["commit_key"]


def test_decide_unreadable_success_then_invalid_receipt_preserves_exact_plan_and_key(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta(
        "steps", {"steps": [{"from": ["f001"], "description": "durable", "priority": 0}]}, identity,
    )
    expected = delta.model_dump(mode="json", by_alias=True)
    record.update(status="commit_pending", plan_delta=expected)
    store.save(record)
    wire_outcomes = ["unreadable_success", "invalid_receipt"]
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409, data={"detail": {"code": "INVALID_APPLY_RECEIPT"}}
    )

    assert decide.run_decision_receipt_recovery(client, store, store.load(project.project.id)) == "needs_attention"
    assert wire_outcomes == ["unreadable_success", "invalid_receipt"]
    saved = store.load(project.project.id)
    assert saved["status"] == "needs_attention"
    assert saved["plan_delta"] == expected
    assert saved["commit_key"] == record["commit_key"]
    assert client.released_decisions == []


def test_release_conflict_retires_only_matching_terminal_authority(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(
        status="release_pending", release_outcome="parse_failed", reason="parse_failed",
    )
    store.save(record)
    client.release_decision = lambda *_args, **_kwargs: ApiResult(409, text="stale")  # type: ignore[method-assign]
    client.get_decision_state = lambda *_args, **_kwargs: ApiResult(  # type: ignore[attr-defined]
        200,
        DecisionState(
            project_id=project.project.id,
            execution_id=identity.execution_id,
            owner_actor="service:dispatcher",
            project_epoch=identity.project_epoch,
            generation=identity.generation,
            status="expired",
            reason="lease_expired",
            lease_expires_at=identity.lease_expires_at,
            current=False,
            project_status="active",
        ),
    )

    outcome = decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    )

    assert outcome == "failed"
    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    assert saved["reason"] == "authority_terminal:expired"


@pytest.mark.parametrize(
    ("state_status", "state_current"),
    [("running", False), ("expired", True), (None, False)],
)
def test_release_conflict_preserves_unresolved_or_nonterminal_evidence(
    tmp_path, state_status, state_current,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(
        status="release_pending", release_outcome="parse_failed", reason="parse_failed",
    )
    store.save(record)
    client.release_decision = lambda *_args, **_kwargs: ApiResult(409, text="conflict")  # type: ignore[method-assign]
    state = None if state_status is None else DecisionState(
        project_id=project.project.id,
        execution_id=identity.execution_id,
        owner_actor="service:dispatcher",
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        status=state_status,
        reason=None,
        lease_expires_at=identity.lease_expires_at,
        current=state_current,
        project_status="active",
    )
    client.get_decision_state = lambda *_args, **_kwargs: (  # type: ignore[attr-defined]
        ApiResult(503, text="unavailable") if state is None else ApiResult(200, state)
    )

    decide.run_decision_receipt_recovery(client, store, store.load(project.project.id))

    saved = store.load(project.project.id)
    assert saved["status"] == "release_pending"
    assert saved["retry_after"] > 0
    assert saved["reason"].startswith("authority_")


@pytest.mark.parametrize(
    ("code", "expected", "backs_off"),
    [
        ("INVALID_PLAN_DELTA", "failed", True),
        ("STALE_DECISION_FENCE", "continue", False),
    ],
)
def test_receipt_replay_release_outcome_controls_decide_backoff(
    tmp_path, code, expected, backs_off,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta(
        "noop", None, identity,
    )
    record.update(
        status="commit_pending",
        plan_delta=delta.model_dump(mode="json", by_alias=True),
    )
    store.save(record)
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409, {"detail": {"code": code}},
    )

    outcome = decide.run_decision_receipt_recovery(
        client, store, store.load(project.project.id),
    )
    future: Future[str] = Future()
    future.set_result(outcome)
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.futures = {
        future: RunningTask(
            project.project.id,
            "decision_receipt",
            config.workers[0].name,
            None,
            execution_identity=identity,
            release_key=record["release_key"],
        )
    }
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.task_history = deque(maxlen=10)
    loop._log_state = {}
    loop._reap_futures()

    key = (project.project.id, "decide", config.workers[0].name)
    assert outcome == expected
    assert len(client.released_decisions) == 1
    assert (key in loop.worker_failed_until) is backs_off
    assert [item["outcome"] for item in loop.task_history] == (["failed"] if backs_off else [])


def test_invalid_plan_release_retries_account_failure_once(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta("noop", None, identity)
    record.update(
        status="commit_pending",
        plan_delta=delta.model_dump(mode="json", by_alias=True),
    )
    store.save(record)
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409, {"detail": {"code": "INVALID_PLAN_DELTA"}},
    )
    releases = iter([
        ApiResult(503, text="unavailable"),
        ApiResult(0, text="response lost"),
        ApiResult(200, {}),
    ])
    client.release_decision = lambda *_args, **_kwargs: next(releases)  # type: ignore[method-assign]

    outcomes = []
    for _ in range(3):
        saved = store.load(project.project.id)
        saved["retry_after"] = 0
        store.save(saved)
        outcomes.append(decide.run_decision_receipt_recovery(client, store, saved))

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop.task_history = deque(maxlen=10)
    loop._log_state = {}
    for outcome in outcomes:
        future: Future[str] = Future()
        future.set_result(outcome)
        loop.futures = {future: RunningTask(
            project.project.id, "decision_receipt", config.workers[0].name, None,
            execution_identity=identity, release_key=record["release_key"],
        )}
        loop._reap_futures()

    assert outcomes == ["failed", "release_pending", "continue"]
    key = (project.project.id, "decide", config.workers[0].name)
    assert loop.worker_failure_counts[key] == 1
    assert [item["outcome"] for item in loop.task_history] == ["failed"]
    saved = store.load(project.project.id)
    assert saved["status"] == "done"
    assert saved["release_outcome"] == "invalid_plan"
    assert saved["failure_accounted"] is True
    assert saved["reason"] == "release_confirmed"


def test_stale_plan_continues_only_after_release_confirmation(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta("noop", None, identity)
    record.update(
        status="commit_pending",
        plan_delta=delta.model_dump(mode="json", by_alias=True),
    )
    store.save(record)
    client.apply_plan = lambda *_args, **_kwargs: ApiResult(  # type: ignore[method-assign]
        409, {"detail": {"code": "STALE_DECISION_FENCE"}},
    )
    releases = iter([ApiResult(503), ApiResult(200, {})])
    client.release_decision = lambda *_args, **_kwargs: next(releases)  # type: ignore[method-assign]

    first = decide.run_decision_receipt_recovery(client, store, store.load(project.project.id))
    saved = store.load(project.project.id)
    saved["retry_after"] = 0
    store.save(saved)
    second = decide.run_decision_receipt_recovery(client, store, saved)

    assert [first, second] == ["release_pending", "continue"]
    assert store.load(project.project.id)["failure_accounted"] is False


def test_release_conflict_enters_authority_only_rechecks_until_terminal(tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    _snapshot, identity, store, record = _decision_context(tmp_path, project, config)
    record.update(
        status="release_pending", release_outcome="parse_failed", reason="parse_failed",
    )
    store.save(record)
    release_calls = 0

    def conflict(*_args, **_kwargs):
        nonlocal release_calls
        release_calls += 1
        return ApiResult(409, text="conflict")

    states = iter([
        ApiResult(503),
        ApiResult(200, DecisionState(
            project_id=project.project.id, execution_id=identity.execution_id,
            owner_actor="service:dispatcher", project_epoch=identity.project_epoch,
            generation=identity.generation, status="running", reason=None,
            lease_expires_at=identity.lease_expires_at, current=True, project_status="active",
        )),
        ApiResult(503),
        ApiResult(503),
        ApiResult(200, DecisionState(
            project_id=project.project.id, execution_id=identity.execution_id,
            owner_actor="service:dispatcher", project_epoch=identity.project_epoch,
            generation=identity.generation, status="expired", reason="lease_expired",
            lease_expires_at=identity.lease_expires_at, current=False, project_status="active",
        )),
    ])
    client.release_decision = conflict  # type: ignore[method-assign]
    client.get_decision_state = lambda *_args, **_kwargs: next(states)  # type: ignore[method-assign]

    for _ in range(3):
        saved = store.load(project.project.id)
        saved["retry_after"] = 0
        store.save(saved)
        decide.run_decision_receipt_recovery(client, store, saved)
    quarantined = store.load(project.project.id)
    assert quarantined["status"] == "authority_pending"
    assert quarantined["authority_mode"] == "state_recheck"
    assert quarantined["authority_context"] == "release_pending"
    assert release_calls == 3

    quarantined["retry_after"] = 0
    store.save(quarantined)
    assert decide.run_decision_receipt_recovery(client, store, quarantined) == "authority_pending"
    still_quarantined = store.load(project.project.id)
    assert still_quarantined["status"] == "authority_pending"
    assert still_quarantined["retry_after"] > 0
    assert release_calls == 3

    still_quarantined["retry_after"] = 0
    store.save(still_quarantined)
    assert decide.run_decision_receipt_recovery(client, store, still_quarantined) == "continue"
    assert store.load(project.project.id)["status"] == "done"
    assert release_calls == 3


def test_decide_success_checkpoint_ambiguity_preserves_plan_and_never_releases(
    monkeypatch, tmp_path,
) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    delta = decide.normalize_plan_delta(
        "steps", {"steps": [{"from": ["f001"], "description": "durable", "priority": 0}]}, identity,
    )
    expected = delta.model_dump(mode="json", by_alias=True)
    record.update(status="commit_pending", plan_delta=expected)
    store.save(record)
    original_save = store.save
    failed = False

    def ambiguous_save(value):
        nonlocal failed
        if value.get("status") == "done" and not failed:
            failed = True
            raise OSError("fsync outcome unknown")
        original_save(value)

    monkeypatch.setattr(store, "save", ambiguous_save)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())

    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project, snapshot_bytes, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "needs_attention"
    saved = store.load(project.project.id)
    assert saved["status"] == "needs_attention"
    assert saved["plan_delta"] == expected
    assert saved["commit_key"] == record["commit_key"]
    assert client.released_decisions == []


def test_decide_precommit_container_exception_durably_releases(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    containers = FakeContainerManager()
    containers.ensure_running = lambda *_args: (_ for _ in ()).throw(RuntimeError("start failed"))  # type: ignore[method-assign]
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())

    outcome = decide.run_decide_task(
        config, client, containers, project, snapshot_bytes, config.workers[0],
        identity, record["release_key"], record["commit_key"], TaskCancellation(), store,
    )

    assert outcome == "failed"
    assert store.load(project.project.id)["status"] == "done"
    assert client.released_decisions[0][3] == record["release_key"]


def test_decide_parse_failure_releases_exact_identity_and_stable_key(monkeypatch, tmp_path) -> None:
    config = make_config()
    project = make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide, "run_worker_process", lambda *_a, **_k: ProcessResult(0, "{broken", ""),
    )

    outcome = decide.run_decide_task(
        config, client, FakeContainerManager(), project, snapshot_bytes,
        config.workers[0], identity, record["release_key"], record["commit_key"],
        TaskCancellation(), store,
    )

    assert outcome == "failed"
    assert client.released_decisions == [
        (project.project.id, config.workers[0].name, identity, record["release_key"])
    ]
    assert store.load(project.project.id)["status"] == "done"


@pytest.mark.parametrize(
    ("payload", "expected_kind"),
    [
        ('{"accepted":true,"data":{}}', "work_remains"),
        ('{"accepted":true,"data":{"terminal_limitation":{"code":"blocked","description":"No valid action"}}}', "terminal_limitation"),
    ],
)
def test_decide_normalizes_typed_no_op_results(
    monkeypatch, tmp_path, payload: str, expected_kind: str,
) -> None:
    config = make_config()
    project = make_project(steps=[make_step()]) if expected_kind == "work_remains" else make_project()
    client = FakeClient(project)
    snapshot_bytes, identity, store, record = _decision_context(tmp_path, project, config)
    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: FakeDriver())
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(
        decide, "run_worker_process", lambda *_a, **_k: ProcessResult(0, payload, ""),
    )

    assert decide.run_decide_task(
        config, client, FakeContainerManager(), project, snapshot_bytes,
        config.workers[0], identity, record["release_key"], record["commit_key"],
        TaskCancellation(), store,
    ) == "success"
    assert client.applied_plans[0][2].no_op.kind == expected_kind
