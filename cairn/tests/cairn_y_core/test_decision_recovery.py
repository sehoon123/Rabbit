from __future__ import annotations

import hashlib
import json

import pytest

from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.step_recovery import worker_identity
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from conftest import make_config, make_project


def _record(store, project):
    config = make_config()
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
    record = store.new_record(
        project.project, config.workers[0], "initial",
        worker_identity(config.workers[0]),
    )
    return record, identity, content


def test_decision_recovery_persists_strict_states_and_stable_keys(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, identity, content = _record(store, project)
    keys = tuple(record[name] for name in ("claim_key", "commit_key", "release_key"))
    store.save(record)
    loaded = store.load(project.project.id)
    assert loaded is not None and loaded["status"] == "claim_pending"
    assert tuple(loaded[name] for name in ("claim_key", "commit_key", "release_key")) == keys

    loaded.update(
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
    store.save(loaded)
    assert store.load(project.project.id)["status"] == "running"
    assert not list(store.root.glob(".decision-*"))


def test_decision_recovery_corruption_fails_closed_and_preserves_evidence(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    path = store._path(project.project.id)
    path.write_text("{broken", encoding="utf-8")
    before = path.read_bytes()
    record = store.load(project.project.id)
    assert record == {
        "version": 1,
        "project_id": project.project.id,
        "status": "needs_attention",
        "reason": "checkpoint_unreadable",
    }
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    "mutation",
    [
        lambda value: value.pop("generation"),
        lambda value: value.update(status=[]),
        lambda value: value.update(generation=10**1000),
    ],
)
def test_decision_recovery_malformed_fields_fail_closed_without_touching_bytes(
    tmp_path, mutation,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, identity, content = _record(store, project)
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
    mutation(record)
    path = store._path(project.project.id)
    path.write_text(__import__("json").dumps(record), encoding="utf-8")
    before = path.read_bytes()
    assert store.load(project.project.id)["reason"] == "checkpoint_unreadable"
    assert path.read_bytes() == before


def test_decision_recovery_archives_project_id_reuse(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    old = make_project()
    record, _identity, _content = _record(store, old)
    store.save(record)
    new = old.model_copy(deep=True)
    new.project.created_at = "2027-01-01T00:00:00Z"
    assert store.for_project(new) is None
    assert len(list(store.root.glob("archived-*.json"))) == 1
    assert not store._path(old.project.id).exists()


def test_decision_recovery_preserves_valid_delta_when_quarantined(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, identity, content = _record(store, project)
    record.update(
        status="needs_attention",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=content.decode(),
        plan_delta={
            "basis": identity.basis(),
            "no_op": {"kind": "terminal_limitation", "code": "blocked", "description": "bounded"},
        },
    )
    store.save(record)
    assert store.load(project.project.id)["plan_delta"] == record["plan_delta"]


def test_decision_recovery_mismatched_delta_basis_fails_closed_without_rewriting(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, identity, content = _record(store, project)
    record.update(
        status="commit_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=content.decode(),
        plan_delta={
            "basis": identity.basis() | {"planning_revision": identity.planning_revision + 1},
            "no_op": {"kind": "terminal_limitation", "code": "blocked", "description": "bounded"},
        },
    )
    path = store._path(project.project.id)
    path.write_text(json.dumps(record, separators=(",", ":")), encoding="utf-8")
    before = path.read_bytes()

    loaded = store.load(project.project.id)

    assert loaded["status"] == "needs_attention"
    assert loaded["reason"] == "checkpoint_unreadable"
    assert path.read_bytes() == before

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.futures = {}
    loop.decision_recovery = store
    loop.executor = type(
        "Executor", (), {"submit": lambda *_args: (_ for _ in ()).throw(
            AssertionError("corrupt receipt must not be reaped")
        )},
    )()
    assert loop._try_dispatch_decision_receipt(project.project) is False
    assert loop._try_dispatch_decision_receipt(project.project) is False
    assert path.read_bytes() == before


def test_decision_recovery_rejects_delta_before_commit_pending(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    record["plan_delta"] = {"basis": {}}
    try:
        store.save(record)
    except ValueError as exc:
        assert "PlanDelta is permitted only at commit_pending" in str(exc)
    else:
        raise AssertionError("invalid pre-commit PlanDelta must not be persisted")
