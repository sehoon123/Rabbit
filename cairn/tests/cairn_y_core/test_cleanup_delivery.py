from __future__ import annotations

from dataclasses import replace
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import pytest
import requests

from cairn.dispatcher.protocol.client import ApiResult, CairnClient
from cairn.dispatcher.runtime.cleanup_delivery import CleanupDeliveryStore, deliver_cleanup_record
from cairn.dispatcher.runtime.cleanup_recovery import reconcile_current_linux_cleanup
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.fs import load_unique_json
from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorStore
from cairn.dispatcher.runtime.runtime_terminal import (
    cleanup_owner_digest, cleanup_payload, reconcile_linux_cleanup_observation,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.tasks import decide
from cairn.dispatcher.tasks.decide import run_decision_receipt_recovery
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task


EXECUTION_ID = "11111111-1111-4111-8111-111111111111"
ATTEMPT_ID = "2" * 32
EXECUTE_OWNER_PARTS = [
    "execute", "project", "project-created", "step", "step-created",
    EXECUTION_ID, 1, 1, "execute",
]
DECIDE_OWNER_PARTS = [
    "decide", "project", ["project-created"], EXECUTION_ID, 1, 1, "5" * 64, "decide",
]
OWNER = str(cleanup_owner_digest(*EXECUTE_OWNER_PARTS))


def _hold_recovery_namespace_lock(root: str, entered, release) -> None:
    from cairn.dispatcher.runtime.fs import RecoveryNamespaceLock

    with RecoveryNamespaceLock(Path(root)):
        entered.set()
        release.wait(5)


def _fifo_recovery_operation(
    root: str, kind: str, operation: str, value: dict, digest: str | None, output,
) -> None:
    store = (
        StepRecoveryStore(Path(root))
        if kind == "execute"
        else DecisionRecoveryStore(Path(root))
    )
    if operation == "cas":
        output.put(store.save_if_digest(value, str(digest)))
    else:
        output.put(store.load("project"))


def _observation(*, owner_parts: list | None = None) -> dict:
    parts = owner_parts or EXECUTE_OWNER_PARTS
    owner = str(cleanup_owner_digest(*parts))
    return {
        "version": 2,
        "attempts": [{
            "attempt_id": ATTEMPT_ID,
            "owner_digest": owner,
            "owner_parts": parts,
            "state": "pending",
            "supervisor_id": None,
            "processes_remaining": None,
            "reaped": False,
            "pipes_drained": True,
            "evidence_sha256": None,
        }],
        "process_count": 1,
        "confirmed_count": 0,
        "confirmed_empty": False,
        "pipes_drained": True,
        "supervisor_id": None,
    }


def _helper_record(owner: str = OWNER) -> dict:
    return {
        "version": 1,
        "attempt_id": ATTEMPT_ID,
        "owner_digest": owner,
        "supervisor_id": "linux-subreaper-v1",
        "state": "complete",
        "boot_id": "11111111-1111-4111-8111-111111111111",
        "helper_pid": 10,
        "helper_start_ticks": 20,
        "target_started": True,
        "target_pid": 11,
        "target_start_ticks": 21,
        "target_returncode": 0,
        "shutdown_reason": "normal_exit",
        "root_reaped": True,
        "adopted_reaped": 0,
        "processes_remaining": 0,
        "completed_at_unix_ns": 1,
        "failure": None,
    }


def _symlink_or_skip(link: Path, target: Path) -> None:
    try:
        link.symlink_to(target)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")


def _write_helper(spec, record: dict) -> None:
    encoded = json.dumps(
        record, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode()
    spec.record_path.write_bytes(encoded)
    Path(str(spec.record_path) + ".durable").write_text(
        hashlib.sha256(encoded).hexdigest(), encoding="ascii",
    )


def _archived_execute(observation: dict) -> dict:
    return {
        "execution_id": EXECUTION_ID,
        "project_id": "project",
        "step_id": "step",
        "instance": ["project-created", "step-created"],
        "status": "done",
        "commit_key": "commit-key",
        "project_epoch": 1,
        "generation": 1,
        "lease_expires_at": "2099-01-01T00:00:00Z",
        "runtime_terminal_recorded": True,
        "runtime_seq": 1,
        "runtime_terminal_key": "terminal-key",
        "runtime_event": {
            "runtime_seq": 1, "type": "runtime_terminal",
            "payload": {"outcome": "settled", "exit_code": None, "reason": None},
        },
        "cleanup_event_key": "stable-cleanup-key",
        "cleanup_observation": observation,
        "retry_after": 0,
    }


def _stores(tmp_path: Path):
    steps = StepRecoveryStore(tmp_path / "steps")
    decisions = DecisionRecoveryStore(tmp_path / "decisions")
    linux = LinuxSupervisorStore(tmp_path / "linux")
    delivery = CleanupDeliveryStore(tmp_path / "delivery")
    return steps, decisions, linux, delivery


@pytest.mark.parametrize("encoded", [
    '{"outer":{"supervisor_id":"wrong","supervisor_id":"linux-subreaper-v1"}}',
    '{"supervisor_id":"wrong","supervisor\\u005fid":"linux-subreaper-v1"}',
    '{"attempts":[{"attempt_id":"a","attempt_id":"b"}]}',
])
def test_unique_journal_json_rejects_nested_and_escape_equivalent_members(encoded):
    with pytest.raises(ValueError, match="duplicate JSON object member"):
        load_unique_json(encoded)


def test_archive_delivery_deduplicates_and_replays_identical_event_after_response_loss(
    tmp_path: Path,
) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation())
    (steps.root / "archived-a.json").write_text(json.dumps(record), encoding="utf-8")
    (steps.root / "archived-b.json").write_text(json.dumps(record), encoding="utf-8")
    spec = linux.spec(ATTEMPT_ID, OWNER, 1)
    _write_helper(spec, _helper_record())

    scan = reconcile_current_linux_cleanup(
        step_store=steps,
        decision_store=decisions,
        linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    pending = delivery.load(EXECUTION_ID)
    assert pending is not None and pending["status"] == "pending"
    assert pending["attempt_ids"] == [ATTEMPT_ID]
    assert pending["cleanup_event"]["runtime_seq"] == 2

    class Client:
        def __init__(self):
            self.calls = []

        def record_runtime_event(self, *args, single_attempt):
            assert single_attempt is True
            self.calls.append(args)
            if len(self.calls) == 1:
                raise ConnectionError("response lost")
            return ApiResult(200)

    client = Client()
    assert not scan.authorized
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID) == "ineligible"
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID, capability=scan.authorized[EXECUTION_ID]) == "pending"
    retry = delivery.load(EXECUTION_ID)
    assert retry is not None
    retry["retry_after"] = 0
    delivery.save(retry)
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux, cleanup_delivery_store=delivery,
    )
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID, capability=scan.authorized[EXECUTION_ID]) == "delivered"
    assert client.calls[0] == client.calls[1]
    assert delivery.load(EXECUTION_ID)["status"] == "delivered"


def test_pending_archive_delivery_order_uses_durable_retry_then_execution_id(
    tmp_path: Path,
) -> None:
    _record, _archive, kwargs, _scan, first = _seed_archive_delivery(
        tmp_path, "execute",
    )
    delivery = kwargs["cleanup_delivery_store"]
    first.update(retry_after=10)
    delivery.save(first)
    second_id = "00000000-0000-4000-8000-000000000009"
    second = dict(first, execution_id=second_id, retry_after=0)
    delivery.save(second)

    assert [item["execution_id"] for item in delivery.pending()] == [
        second_id, EXECUTION_ID,
    ]
    second.update(retry_after=20)
    delivery.save(second)
    assert [item["execution_id"] for item in delivery.pending()] == [
        EXECUTION_ID, second_id,
    ]


def test_canonical_authority_normalizes_attempt_order_without_rewriting_journal(
    tmp_path: Path,
) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    first = _observation()
    second_parts = [*EXECUTE_OWNER_PARTS[:8], "pi_sdk"]
    second_owner = str(cleanup_owner_digest(*second_parts))
    second = {
        "attempt_id": "8" * 32,
        "owner_digest": second_owner,
        "owner_parts": second_parts,
        "state": "pending",
        "supervisor_id": None,
        "processes_remaining": None,
        "reaped": False,
        "pipes_drained": True,
        "evidence_sha256": None,
    }
    first["attempts"].append(second)
    first.update(process_count=2, pipes_drained=True)
    canonical_observation = json.loads(json.dumps(first))
    canonical_observation["attempts"].reverse()
    archive = _archived_execute(first)
    (steps.root / "archived-order.json").write_text(json.dumps(archive))
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())
    _write_helper(
        linux.spec("8" * 32, second_owner, 1),
        dict(_helper_record(second_owner), attempt_id="8" * 32),
    )
    initial = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert not initial.authorized
    assert EXECUTION_ID in reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    ).authorized

    canonical = _archived_execute(canonical_observation)
    steps.save(canonical)
    imported = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert not imported.canonical_authorized
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert not scan.canonical_authorized
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert EXECUTION_ID in scan.canonical_authorized
    assert [attempt["attempt_id"] for attempt in steps.load(
        "project", "step",
    )["cleanup_observation"]["attempts"]] == ["8" * 32, ATTEMPT_ID]


def test_cp1252_execute_archive_uses_shared_legacy_decoder(tmp_path: Path) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation())
    record["graph_yaml"] = "description: café"
    (steps.root / "archived-cp1252.json").write_bytes(
        json.dumps(record, ensure_ascii=False).encode("cp1252"),
    )
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())

    scan = reconcile_current_linux_cleanup(
        step_store=steps,
        decision_store=decisions,
        linux_store=linux,
        cleanup_delivery_store=delivery,
    )

    assert not scan.authorized
    assert EXECUTION_ID in reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    ).authorized
    assert delivery.load(EXECUTION_ID)["status"] == "pending"


def test_late_helper_completion_materializes_only_on_later_restart_scan(tmp_path: Path) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    (steps.root / "archived-a.json").write_text(
        json.dumps(_archived_execute(_observation())), encoding="utf-8",
    )
    reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert delivery.load(EXECUTION_ID) is None

    spec = linux.spec(ATTEMPT_ID, OWNER, 1)
    _write_helper(spec, _helper_record())
    reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert delivery.load(EXECUTION_ID)["status"] == "pending"


def _decision_record() -> dict:
    return {
        "execution_id": EXECUTION_ID,
        "project_id": "project",
        "project_instance": ["project-created"],
        "version": 2,
        "status": "done",
        "worker": "decision-worker",
        "worker_identity": "worker-identity",
        "trigger": "trigger",
        "claim_key": "claim-key",
        "commit_key": "commit-key",
        "release_key": "release-key",
        "claim_attempts": 1,
        "commit_attempts": 1,
        "release_attempts": 0,
        "failure_accounted": False,
        "retry_after": 0,
        "created_at": 1.0,
        "project_epoch": 1,
        "generation": 1,
        "lease_expires_at": "2099-01-01T00:00:00Z",
        "knowledge_revision": 2,
        "planning_revision": 3,
        "event_seq": 4,
        "snapshot_sha256": "5" * 64,
        "cleanup_event_key": "decision-cleanup-key",
        "cleanup_observation": _observation(owner_parts=DECIDE_OWNER_PARTS),
        "cleanup_retry_after": 0,
    }


def test_archived_decision_rechecks_terminal_authority_and_sends_sequence_one(tmp_path: Path) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _decision_record()
    (decisions.root / "archived-a.json").write_text(json.dumps(record), encoding="utf-8")
    decision_owner = str(cleanup_owner_digest(*DECIDE_OWNER_PARTS))
    spec = linux.spec(ATTEMPT_ID, decision_owner, 1)
    _write_helper(spec, _helper_record(decision_owner))
    imported = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert not imported.authorized
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )

    class State:
        current = False
        status = "succeeded"

    class Client:
        def __init__(self):
            self.calls = []

        def get_decision_state(self, *_args):
            return ApiResult(200, State())

        def record_runtime_event(self, *args, single_attempt):
            assert single_attempt is True
            self.calls.append(args)
            return ApiResult(200)

    client = Client()
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID, capability=scan.authorized[EXECUTION_ID]) == "delivered"
    assert client.calls[0][2:5] == (1, "cleanup_confirmed", delivery.load(EXECUTION_ID)["cleanup_event"]["payload"])


def test_conflicting_archived_attempt_owner_becomes_durable_attention(tmp_path: Path) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    (steps.root / "archived-a.json").write_text(
        json.dumps(_archived_execute(_observation())), encoding="utf-8",
    )
    (steps.root / "archived-b.json").write_text(
        json.dumps(_archived_execute(_observation(owner_parts=[
            "execute", "project", "other-project-created", "step", "step-created",
            EXECUTION_ID, 1, 1, "execute",
        ]))), encoding="utf-8",
    )
    reconcile_current_linux_cleanup(
        step_store=steps,
        decision_store=decisions,
        linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    attention = delivery.load(EXECUTION_ID)
    assert attention is not None
    assert attention == {
        "version": 1,
        "execution_id": EXECUTION_ID,
        "status": "needs_attention",
        "reason": "cleanup_attempt_owner_binding_mismatch",
    }


def test_legacy_v1_linux_archive_is_skipped_without_exception(tmp_path: Path) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    legacy = {
        "process_count": 1, "confirmed_count": 1, "confirmed_empty": True,
        "pipes_drained": True, "supervisor_id": "linux-subreaper-v1",
    }
    (steps.root / "archived-legacy.json").write_text(
        json.dumps(_archived_execute(legacy)), encoding="utf-8",
    )
    assert reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    ).changed == 0
    assert delivery.load(EXECUTION_ID) is None


def test_archived_complete_linux_evidence_requires_durable_helper_record(
    tmp_path: Path,
) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    observation = _observation()
    attempt = observation["attempts"][0]
    attempt.update(
        state="complete", supervisor_id="linux-subreaper-v1",
        processes_remaining=0, reaped=True, evidence_sha256="a" * 64,
    )
    observation.update(
        confirmed_count=1, confirmed_empty=True, supervisor_id="linux-subreaper-v1",
    )
    (steps.root / "archived-complete.json").write_text(
        json.dumps(_archived_execute(observation)), encoding="utf-8",
    )
    reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert delivery.load(EXECUTION_ID) is None


def test_copied_owner_bound_evidence_is_rejected_for_other_execution(tmp_path: Path) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    copied = _archived_execute(_observation())
    copied["execution_id"] = "22222222-2222-4222-8222-222222222222"
    (steps.root / "archived-copied.json").write_text(json.dumps(copied), encoding="utf-8")
    reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    attention = delivery.load(copied["execution_id"])
    assert attention is not None
    assert attention["reason"] == "cleanup_attempt_owner_binding_mismatch"


def test_incomparable_archive_histories_are_attention_and_scan_is_idempotent(
    tmp_path: Path,
) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    first = _observation()
    second_parts = [
        "execute", "project", "project-created", "step", "step-created",
        EXECUTION_ID, 1, 1, "pi_sdk",
    ]
    second = _observation(owner_parts=second_parts)
    second["attempts"][0]["attempt_id"] = "9" * 32
    (steps.root / "archived-a.json").write_text(
        json.dumps(_archived_execute(first)), encoding="utf-8",
    )
    (steps.root / "archived-b.json").write_text(
        json.dumps(_archived_execute(second)), encoding="utf-8",
    )
    assert reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    ).changed == 1
    path = next(delivery.root.glob("*.json"))
    before = path.stat().st_mtime_ns
    assert delivery.load(EXECUTION_ID)["reason"] == "cleanup_attempt_history_incomparable"
    assert reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    ).changed == 0
    assert path.stat().st_mtime_ns == before


def test_active_execution_journal_is_not_rewritten(tmp_path: Path) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation())
    steps.save(record)
    path = steps._path("project", "step")
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())
    assert steps.load("project", "step")["status"] == "done"
    before = path.read_bytes()
    reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
        active_execution_ids=frozenset({EXECUTION_ID}),
    )
    assert path.read_bytes() == before
    assert delivery.load(EXECUTION_ID) is None
    reconcile_current_linux_cleanup(step_store=steps, decision_store=decisions, linux_store=linux)
    assert steps.load("project", "step")["status"] == "cleanup_event_pending"


def test_unresolved_superset_suspends_frozen_pending_delivery(tmp_path: Path) -> None:
    steps, decisions, linux, delivery = _stores(tmp_path)
    first_record = _archived_execute(_observation())
    (steps.root / "archived-a.json").write_text(json.dumps(first_record), encoding="utf-8")
    helper = _helper_record()
    spec = linux.spec(ATTEMPT_ID, OWNER, 1)
    _write_helper(spec, helper)
    reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    pending = delivery.load(EXECUTION_ID)
    assert pending is not None and pending["status"] == "pending"
    frozen_key = pending["cleanup_event_key"]
    frozen_event = pending["cleanup_event"]

    digest = hashlib.sha256(json.dumps(
        helper, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode()).hexdigest()
    superset = _observation()
    superset["attempts"][0].update(
        state="complete", supervisor_id="linux-subreaper-v1",
        processes_remaining=0, reaped=True, evidence_sha256=digest,
    )
    second_parts = [
        "execute", "project", "project-created", "step", "step-created",
        EXECUTION_ID, 1, 1, "pi_sdk",
    ]
    second_owner = str(cleanup_owner_digest(*second_parts))
    superset["attempts"].append({
        "attempt_id": "8" * 32, "owner_digest": second_owner,
        "owner_parts": second_parts, "state": "pending", "supervisor_id": None,
        "processes_remaining": None, "reaped": False, "pipes_drained": True,
        "evidence_sha256": None,
    })
    superset.update(
        process_count=2, confirmed_count=1, confirmed_empty=False,
        pipes_drained=True, supervisor_id="linux-subreaper-v1",
    )
    (steps.root / "archived-b.json").write_text(
        json.dumps(_archived_execute(superset)), encoding="utf-8",
    )
    reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    suspended = delivery.load(EXECUTION_ID)
    assert suspended["status"] == "suspended"
    assert suspended["cleanup_event_key"] == frozen_key
    assert suspended["cleanup_event"] == frozen_event


class _RecordingClient:
    def __init__(self, result=ApiResult(200)):
        self.events = []
        self.result = result

    def get_decision_state(self, *_args):
        return ApiResult(200, SimpleNamespace(current=False, status="succeeded"))

    def record_runtime_event(self, *args, single_attempt=False):
        assert single_attempt is (args[3] == "cleanup_confirmed")
        self.events.append(args)
        return self.result


def _seed_archive_delivery(tmp_path, kind):
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation()) if kind == "execute" else _decision_record()
    store = steps if kind == "execute" else decisions
    archive = store.root / "archived-a.json"
    archive.write_text(json.dumps(record))
    owner = record["cleanup_observation"]["attempts"][0]["owner_digest"]
    spec = linux.spec(ATTEMPT_ID, owner, 1)
    _write_helper(spec, _helper_record(owner))
    kwargs = dict(step_store=steps, decision_store=decisions, linux_store=linux, cleanup_delivery_store=delivery)
    imported = reconcile_current_linux_cleanup(**kwargs)
    original = delivery.load(EXECUTION_ID)
    assert original["status"] == "pending" and not imported.authorized
    scan = reconcile_current_linux_cleanup(**kwargs)
    assert EXECUTION_ID in scan.authorized
    return record, archive, kwargs, scan, original


def _freeze_cleanup(record, kind, linux):
    assert reconcile_linux_cleanup_observation(record["cleanup_observation"], linux)
    payload = cleanup_payload(record["cleanup_observation"])
    record.update(
        status="cleanup_event_pending", cleanup_payload=payload, cleanup_confirmed=False,
        cleanup_post_event_status="done", retry_after=0,
        cleanup_event={"runtime_seq": 2 if kind == "execute" else 1,
                       "type": "cleanup_confirmed", "payload": payload},
    )


def _run_canonical_cleanup(client, kind, kwargs):
    linux = kwargs["linux_store"]
    scan = reconcile_current_linux_cleanup(**kwargs)
    if scan.changed and EXECUTION_ID not in scan.canonical_authorized:
        scan = reconcile_current_linux_cleanup(**kwargs)
    grant = scan.canonical_authorized.get(EXECUTION_ID)
    if kind == "execute":
        return run_runtime_event_task(
            client,
            "project",
            "step",
            kwargs["step_store"],
            linux_store=linux,
            cleanup_grant=grant,
        )
    store = kwargs["decision_store"]
    return run_decision_receipt_recovery(
        client,
        store,
        store.load("project"),
        linux_store=linux,
        cleanup_grant=grant,
    )


def _canonical_journal(kind, kwargs):
    if kind == "execute":
        return kwargs["step_store"], ("project", "step")
    return kwargs["decision_store"], ("project",)


def _confirmed_archive(record, original, kwargs):
    kind = original["kind"]
    _freeze_cleanup(record, kind, kwargs["linux_store"])
    store, key = _canonical_journal(kind, kwargs)
    store.save(record)
    client = _RecordingClient()
    _run_canonical_cleanup(client, kind, kwargs)
    assert len(client.events) == 1
    assert client.events[0][4:] == (original["cleanup_event"]["payload"], original["cleanup_event_key"])
    confirmed = store.load(*key)
    assert confirmed["cleanup_confirmed"] is True and confirmed["last_cleanup_event_status"] == 200
    store._path(*key).unlink()
    return confirmed


@pytest.mark.parametrize("kind", ["execute", "decide"])
@pytest.mark.parametrize("status", ["pending", "suspended"])
def test_resolved_maximal_archive_delivers_frozen_outbox_without_post(tmp_path, kind, status):
    record, archive, kwargs, _, original = _seed_archive_delivery(tmp_path, kind)
    delivery = kwargs["cleanup_delivery_store"]
    original.update(last_status_code=503, retry_after=5)
    delivery.save(original)
    if status == "suspended":
        delivery.suspend(original, "cleanup_evidence_incomplete_or_changed")
        suspended, suspended_digest = delivery.load_with_digest(EXECUTION_ID)
        assert suspended["status"] == "suspended" and suspended_digest is not None
        assert delivery.save_if_digest(original, suspended_digest)
    resolved = _confirmed_archive(record, original, kwargs)
    archive.with_name("archived-resolved.json").write_text(json.dumps(resolved))

    scan = reconcile_current_linux_cleanup(**kwargs)
    assert not scan.authorized
    client = _RecordingClient()
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID) == "delivered"
    assert not client.events
    assert delivery.load(EXECUTION_ID) == dict(original, status="delivered", retry_after=0)
    assert reconcile_current_linux_cleanup(**kwargs).changed == 0


@pytest.mark.parametrize("kind,field", [
    ("execute", "cleanup_payload"), ("execute", "cleanup_event"), ("execute", "runtime_event"),
    ("execute", "runtime_seq"), ("execute", "cleanup_event_key"),
    ("execute", "cleanup_post_event_status"), ("execute", "last_cleanup_event_status"),
    ("decide", "cleanup_payload"), ("decide", "cleanup_event_key"),
    ("decide", "cleanup_observation"), ("decide", "last_cleanup_event_status"),
])
def test_resolved_archive_rejects_missing_exact_receipt_fields(tmp_path, kind, field):
    record, archive, kwargs, _, original = _seed_archive_delivery(tmp_path, kind)
    delivery = kwargs["cleanup_delivery_store"]
    resolved = _confirmed_archive(record, original, kwargs)
    del resolved[field]
    archive.with_name("archived-resolved.json").write_text(json.dumps(resolved))
    scan = reconcile_current_linux_cleanup(**kwargs)
    assert not scan.authorized
    kept = delivery.load(EXECUTION_ID)
    assert kept["status"] == "needs_attention"
    assert kept["cleanup_event"] == original["cleanup_event"]
    assert kept["cleanup_event_key"] == original["cleanup_event_key"]


@pytest.mark.parametrize("kind", ["execute", "decide"])
@pytest.mark.parametrize("outbox_status", ["pending", "suspended"])
def test_pending_archive_confirmation_bit_alone_cannot_resolve_outbox(tmp_path, kind, outbox_status):
    record, archive, kwargs, _, original = _seed_archive_delivery(tmp_path, kind)
    delivery = kwargs["cleanup_delivery_store"]
    if outbox_status == "suspended":
        delivery.suspend(original, "cleanup_evidence_incomplete_or_changed")
    _freeze_cleanup(record, kind, kwargs["linux_store"])
    assert record["cleanup_event"] == original["cleanup_event"]
    record["cleanup_confirmed"] = True
    archive.with_name("archived-pending.json").write_text(json.dumps(record))

    assert not reconcile_current_linux_cleanup(**kwargs).authorized
    kept = delivery.load(EXECUTION_ID)
    assert kept["status"] == "needs_attention"
    assert kept["cleanup_event"] == original["cleanup_event"]
    assert kept["cleanup_event_key"] == original["cleanup_event_key"]


@pytest.mark.parametrize("kind,updates", [
    ("execute", {"status": "cleanup_event_pending"}),
    ("execute", {"cleanup_post_event_status": "needs_attention"}),
    ("execute", {"last_cleanup_event_status": 503}),
    ("decide", {"status": "cleanup_event_pending"}),
    ("decide", {"cleanup_event": None}),
    ("decide", {"cleanup_post_event_status": "done"}),
    ("decide", {"last_cleanup_event_status": "200"}),
])
def test_confirmed_archive_requires_exact_post_receipt_phase_and_success(tmp_path, kind, updates):
    record, archive, kwargs, _, original = _seed_archive_delivery(tmp_path, kind)
    resolved = _confirmed_archive(record, original, kwargs)
    resolved.update(updates)
    archive.with_name("archived-resolved.json").write_text(json.dumps(resolved))

    assert not reconcile_current_linux_cleanup(**kwargs).authorized
    kept = kwargs["cleanup_delivery_store"].load(EXECUTION_ID)
    assert kept["status"] == "needs_attention"
    assert kept["cleanup_event"] == original["cleanup_event"]
    assert kept["cleanup_event_key"] == original["cleanup_event_key"]


def test_resolved_subset_followed_by_larger_attempt_history_is_attention(tmp_path):
    record, archive, kwargs, _, original = _seed_archive_delivery(tmp_path, "execute")
    delivery = kwargs["cleanup_delivery_store"]
    resolved = _confirmed_archive(record, original, kwargs)
    archive.with_name("archived-resolved.json").write_text(json.dumps(resolved))
    superset = _observation()
    superset["attempts"].append(dict(superset["attempts"][0], attempt_id="9" * 32))
    superset["process_count"] = 2
    archive.with_name("archived-superset.json").write_text(json.dumps(_archived_execute(superset)))

    scan = reconcile_current_linux_cleanup(**kwargs)
    client = _RecordingClient()
    assert not scan.authorized
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID) == "needs_attention"
    assert not client.events
    assert delivery.load(EXECUTION_ID) == dict(
        original, status="needs_attention", reason="cleanup_resolved_attempt_history_incomplete",
    )


@pytest.mark.parametrize("root", ["step_store", "decision_store"])
@pytest.mark.parametrize("corruption", [
    "malformed_json", "duplicate_key", "nonfinite", "positive_overflow", "negative_overflow",
    "unclassifiable", "oversized", "symlink", "unreadable",
])
def test_unclassifiable_companion_suspends_complete_archive_scan(tmp_path, monkeypatch, root, corruption):
    from cairn.dispatcher.runtime import cleanup_recovery
    from conftest import make_config

    _, archive, kwargs, _, original = _seed_archive_delivery(tmp_path, "execute")
    delivery = kwargs["cleanup_delivery_store"]
    companion = kwargs[root].root / "archived-companion.json"
    if corruption == "malformed_json":
        companion.write_text("{ broken")
    elif corruption == "duplicate_key":
        companion.write_text('{"project_id":"other","step_id":"other","status":"claim_pending",'
                             '"execution_id":null,"execution_id":null}')
    elif corruption == "nonfinite":
        companion.write_text('{"project_id":"other","step_id":"other","status":"claim_pending","delay":NaN}')
    elif corruption in {"positive_overflow", "negative_overflow"}:
        value = "1e309" if corruption == "positive_overflow" else "-1e309"
        companion.write_text(
            '{"project_id":"other","step_id":"other","status":"claim_pending","delay":' + value + '}'
        )
    elif corruption == "unclassifiable":
        companion.write_text('{"project_id":"other","step_id":"other","status":"done"}')
    elif corruption == "oversized":
        with companion.open("wb") as handle:
            handle.truncate(cleanup_recovery._MAX_JOURNAL_BYTES + 1)
    elif corruption == "symlink":
        _symlink_or_skip(companion, archive)
    else:
        companion.write_text("{}")
        read = cleanup_recovery._read_journal

        def deny_companion(path, *, kind=None):
            if path == companion:
                raise PermissionError(path)
            return read(path, kind=kind)

        monkeypatch.setattr(cleanup_recovery, "_read_journal", deny_companion)

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.container_manager = SimpleNamespace(linux_supervisor_store=kwargs["linux_store"])
    loop.futures = {}
    loop.config = make_config()
    loop.step_recovery, loop.decision_recovery = kwargs["step_store"], kwargs["decision_store"]
    loop.cleanup_delivery = delivery
    loop.client = _RecordingClient()
    assert loop._reconcile_linux_cleanup() is True
    assert not loop.client.events
    kept = delivery.load(EXECUTION_ID)
    assert kept == dict(original, status="suspended", suspension_reason="cleanup_evidence_incomplete_or_changed")


@pytest.mark.parametrize("already_seen", [False, True])
def test_archive_capability_rechecks_companion_in_other_root_before_post(tmp_path, already_seen):
    _, _, kwargs, scan, original = _seed_archive_delivery(tmp_path, "execute")
    companion = kwargs["decision_store"].root / "archived-companion.json"
    if already_seen:
        # A valid pre-claim archive has no cleanup execution to group.
        companion.write_text('{"project_id":"other","status":"claim_pending"}')
        scan = reconcile_current_linux_cleanup(**kwargs)
        assert EXECUTION_ID in scan.authorized
    companion.write_text("{ broken")

    delivery = kwargs["cleanup_delivery_store"]
    client = _RecordingClient()
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID, capability=scan.authorized[EXECUTION_ID]) == "suspended"
    assert not client.events
    assert delivery.load(EXECUTION_ID) == original


@pytest.mark.parametrize("kind", ["execute", "decide"])
@pytest.mark.parametrize("companion_ledger", ["missing", "legacy"])
def test_fresh_scan_blocks_same_execution_companion_without_comparable_attempt_ledger(tmp_path, kind, companion_ledger):
    record, archive, kwargs, prior_scan, original = _seed_archive_delivery(tmp_path, kind)
    delivery = kwargs["cleanup_delivery_store"]
    _freeze_cleanup(record, kind, kwargs["linux_store"])
    record["cleanup_event_key"] = "other-frozen-key"
    record["cleanup_event"]["payload"]["pipes_drained"] = False
    if companion_ledger == "missing":
        del record["cleanup_observation"]
    else:
        record["cleanup_observation"] = {
            "supervisor_id": "windows-job-object-v1", "process_count": 2,
            "confirmed_count": 2, "confirmed_empty": True, "pipes_drained": False,
        }
    archive.with_name("archived-companion.json").write_text(json.dumps(record))

    client = _RecordingClient()
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID,
                                  capability=prior_scan.authorized[EXECUTION_ID]) == "suspended"
    fresh_scan = reconcile_current_linux_cleanup(**kwargs)
    assert not fresh_scan.authorized
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID) == "needs_attention"
    assert not client.events
    kept = delivery.load(EXECUTION_ID)
    assert kept["reason"] == ("cleanup_observation_missing" if companion_ledger == "missing"
                              else "cleanup_legacy_attempt_history_conflict")
    assert kept["cleanup_event"] == original["cleanup_event"]
    assert kept["cleanup_event_key"] == original["cleanup_event_key"]


@pytest.mark.parametrize("kind", ["execute", "decide"])
def test_no_attempt_companion_with_reserved_key_does_not_block_fresh_scan(tmp_path, kind):
    record, archive, kwargs, _, original = _seed_archive_delivery(tmp_path, kind)
    record.update(status="running", cleanup_observation=None, cleanup_confirmed=False, cleanup_payload=None)
    archive.with_name("archived-prelaunch.json").write_text(json.dumps(record))
    scan = reconcile_current_linux_cleanup(**kwargs)
    delivery = kwargs["cleanup_delivery_store"]
    assert EXECUTION_ID in scan.authorized
    assert delivery.load(EXECUTION_ID) == original


@pytest.mark.parametrize("kind", ["execute", "decide"])
@pytest.mark.parametrize("rescan", [False, True])
def test_same_key_canonical_other_execution_suspends_archive_delivery(tmp_path, kind, rescan):
    record, _, kwargs, scan, original = _seed_archive_delivery(tmp_path, kind)
    delivery = kwargs["cleanup_delivery_store"]
    store = kwargs["step_store" if kind == "execute" else "decision_store"]
    other = dict(record, execution_id="22222222-2222-4222-8222-222222222222")
    del other["cleanup_observation"]
    store.save(other)
    key = (record["project_id"], record["step_id"]) if kind == "execute" else (record["project_id"],)
    assert store.load(*key)["execution_id"] == other["execution_id"]
    if rescan:
        scan = reconcile_current_linux_cleanup(**kwargs)
        assert not scan.authorized
    client = _RecordingClient()
    result = deliver_cleanup_record(client, delivery, EXECUTION_ID, capability=scan.authorized.get(EXECUTION_ID))
    assert result == "suspended"
    assert not client.events
    kept = delivery.load(EXECUTION_ID)
    if rescan:
        assert kept["status"] == "suspended"
    else:
        assert kept == original
    assert store.archive(*key)
    restored = reconcile_current_linux_cleanup(**kwargs)
    if rescan:
        assert not restored.authorized
        restored = reconcile_current_linux_cleanup(**kwargs)
    assert EXECUTION_ID in restored.authorized


@pytest.mark.parametrize("kind", ["execute", "decide"])
@pytest.mark.parametrize("cut", ["none", "record", "marker", "digest", "incomplete", "event", "event-label", "instance"])
def test_canonical_linux_recovery_reopens_exact_frozen_evidence(tmp_path, kind, cut):
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation()) if kind == "execute" else _decision_record()
    checkpoint = steps._path("project", "step") if kind == "execute" else decisions._path("project")
    observation = record["cleanup_observation"]
    pending_observation = json.loads(json.dumps(observation))
    owner = observation["attempts"][0]["owner_digest"]
    spec = linux.spec(ATTEMPT_ID, owner, 1)
    helper = _helper_record(owner)
    _write_helper(spec, helper)
    assert reconcile_linux_cleanup_observation(observation, linux)
    event = {
        "runtime_seq": 2 if kind == "execute" else 1,
        "type": "cleanup_confirmed", "payload": cleanup_payload(observation),
    }
    record.update(status="cleanup_event_pending", cleanup_payload=event["payload"],
                  cleanup_event=json.loads(json.dumps(event)), cleanup_post_event_status="done")
    (steps if kind == "execute" else decisions).save(record)
    if cut == "record":
        spec.record_path.unlink()
    elif cut == "marker":
        Path(str(spec.record_path) + ".durable").unlink()
    elif cut == "digest":
        _write_helper(spec, dict(helper, completed_at_unix_ns=2))
    elif cut == "incomplete":
        record["cleanup_observation"] = pending_observation
    elif cut == "event":
        record["cleanup_event"]["payload"]["note"] += " "
    elif cut == "event-label":
        record["cleanup_event"]["payload"]["supervisor_id"] += " "
        record["cleanup_payload"]["supervisor_id"] += " "
    elif cut == "instance":
        record["instance" if kind == "execute" else "project_instance"][0] = "changed project creation"
    if cut in {"incomplete", "event", "event-label", "instance"}:
        checkpoint.write_text(json.dumps(dict(record, version=1 if kind == "execute" else 2)))
    client = _RecordingClient()
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux, cleanup_delivery_store=delivery,
    )
    grant = scan.canonical_authorized.get(EXECUTION_ID)
    if kind == "execute":
        run_runtime_event_task(
            client, "project", "step", steps,
            linux_store=linux, cleanup_grant=grant,
        )
    else:
        loaded = decisions.load("project")
        if loaded.get("reason") != "checkpoint_unreadable":
            run_decision_receipt_recovery(
                client, decisions, loaded,
                linux_store=linux, cleanup_grant=grant,
            )
    assert len(client.events) == (1 if cut == "none" else 0)
    if cut != "none":
        kept = json.loads(checkpoint.read_bytes())
        assert kept["cleanup_event"] == record["cleanup_event"]
        assert kept["cleanup_event_key"] == record["cleanup_event_key"]


def _capture_runtime_event_posts(monkeypatch, client, first_cleanup_post=None):
    posts = []

    def send(request, **_kwargs):
        assert request.method == "POST" and request.url.endswith(f"/{EXECUTION_ID}/events")
        event = json.loads(request.body)
        posts.append((event, request.headers["Idempotency-Key"]))
        cleanup = event["type"] == "cleanup_confirmed"
        if cleanup and first_cleanup_post is not None and sum(
            body["type"] == "cleanup_confirmed" for body, _ in posts
        ) == 1:
            first_cleanup_post()
        response = requests.Response()
        response.status_code = 200
        response.headers["Content-Type"] = "application/json"
        response.url = request.url
        response.request = request
        response._content = json.dumps({
            "execution_id": EXECUTION_ID, "runtime_seq": event["runtime_seq"],
            "type": event["type"], "event_seq": event["runtime_seq"], "cleanup_confirmed": cleanup,
        }).encode()
        response._content_consumed = True
        return response

    monkeypatch.setattr(client._session().get_adapter("http://"), "send", send)
    monkeypatch.setattr(client, "get_decision_state", lambda *_args: _RecordingClient().get_decision_state())
    return posts


@pytest.mark.parametrize("kind", ["execute", "decide"])
@pytest.mark.parametrize("supervisor", [
    "linux-subreaper-v1 ", "LINUX-SUBREAPER-V1", "host-supervisor", "windows-job-object-v1",
])
@pytest.mark.parametrize("remove_marker", [False, True])
def test_canonical_recovery_rejects_cached_supervisor_not_derived_from_ledger(
    tmp_path, monkeypatch, kind, supervisor, remove_marker,
):
    record, _, kwargs, _, _ = _seed_archive_delivery(tmp_path, kind)
    linux = kwargs["linux_store"]
    observation = record["cleanup_observation"]
    assert reconcile_linux_cleanup_observation(observation, linux)
    record["cleanup_payload"] = dict(cleanup_payload(observation), supervisor_id=supervisor)
    if kind == "execute":
        record.update(status="runtime_event_pending", runtime_seq=0, runtime_terminal_recorded=False,
                      post_event_status="done", runtime_event_outcome="success")
    store, key = _canonical_journal(kind, kwargs)
    store.save(record)
    if remove_marker:
        spec = linux.spec(ATTEMPT_ID, observation["attempts"][0]["owner_digest"], 1)
        Path(str(spec.record_path) + ".durable").unlink()
    client = CairnClient("http://server")
    posts = _capture_runtime_event_posts(monkeypatch, client)
    try:
        _run_canonical_cleanup(client, kind, kwargs)
    finally:
        client.close()
    # Step still records its terminal predecessor; neither sender attempts cleanup.
    assert [body["type"] for body, _ in posts] == (["runtime_terminal"] if kind == "execute" else [])
    assert store.load(*key)["cleanup_payload"] == record["cleanup_payload"]
    assert store.load(*key).get("cleanup_confirmed") is not True


@pytest.mark.parametrize("sender,cut", [
    ("execute", "marker"), ("decide", "marker"), ("archive", "marker"),
    ("archive", "canonical"), ("archive", "companion"),
])
def test_guarded_linux_cleanup_posts_once_when_transport_failure_invalidates_proof(
    tmp_path, monkeypatch, sender, cut,
):
    kind = "execute" if sender == "archive" else sender
    record, _, kwargs, scan, original = _seed_archive_delivery(tmp_path, kind)
    linux = kwargs["linux_store"]
    store, key = _canonical_journal(kind, kwargs)
    if sender != "archive":
        _freeze_cleanup(record, kind, linux)
        store.save(record)

    def fail_before_commit():
        if cut == "marker":
            owner = record["cleanup_observation"]["attempts"][0]["owner_digest"]
            spec = linux.spec(ATTEMPT_ID, owner, 1)
            Path(str(spec.record_path) + ".durable").unlink()
        elif cut == "canonical":
            store.save(dict(record, execution_id="22222222-2222-4222-8222-222222222222",
                            cleanup_observation=None))
        else:
            (kwargs["decision_store"].root / "archived-companion.json").write_text("{")
        raise requests.ConnectionError("connection failed before commit")

    client = CairnClient("http://server")
    posts = _capture_runtime_event_posts(monkeypatch, client, fail_before_commit)
    try:
        if sender == "archive":
            delivery = kwargs["cleanup_delivery_store"]
            assert deliver_cleanup_record(client, delivery, EXECUTION_ID,
                                          capability=scan.authorized[EXECUTION_ID]) == "pending"
            kept = delivery.load(EXECUTION_ID)
            assert not reconcile_current_linux_cleanup(**kwargs).authorized
        else:
            assert _run_canonical_cleanup(client, kind, kwargs) == (
                "pending" if kind == "execute" else "cleanup_pending"
            )
            kept = store.load(*key)
            assert kept["status"] == "cleanup_event_pending"
            _run_canonical_cleanup(client, kind, kwargs)
    finally:
        client.close()
    assert posts == [(original["cleanup_event"], original["cleanup_event_key"])]
    assert kept["cleanup_event"] == original["cleanup_event"]
    assert kept["cleanup_event_key"] == original["cleanup_event_key"]
    assert kept.get("cleanup_confirmed") is not True


@pytest.mark.parametrize("cut", ["delete", "corrupt", "canonical", "active", "helper", "superset"])
@pytest.mark.parametrize("rescan", [False, True])
def test_archive_requires_current_scan_and_immediate_proof(tmp_path, cut, rescan):
    if not rescan and cut == "active":
        pytest.skip("the scheduler owns its active set and scans before dispatch")
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation())
    archive = steps.root / "archived-a.json"
    archive.write_text(json.dumps(record))
    spec = linux.spec(ATTEMPT_ID, OWNER, 1)
    _write_helper(spec, _helper_record())
    kwargs = dict(step_store=steps, decision_store=decisions, linux_store=linux, cleanup_delivery_store=delivery)
    imported = reconcile_current_linux_cleanup(**kwargs)
    assert not imported.authorized
    scan = reconcile_current_linux_cleanup(**kwargs)
    original = delivery.load(EXECUTION_ID)
    if cut == "delete":
        archive.unlink()
    elif cut == "corrupt":
        archive.write_text("not a journal")
    elif cut == "canonical":
        steps.save({key: value for key, value in record.items() if key != "cleanup_observation"})
    elif cut == "helper":
        _write_helper(spec, dict(_helper_record(), completed_at_unix_ns=2))
    elif cut == "superset":
        observation = record["cleanup_observation"]
        parts = [*EXECUTE_OWNER_PARTS[:8], "execute_conclude_format", 0]
        entry = dict(observation["attempts"][0], attempt_id="9" * 32, owner_parts=parts,
                     owner_digest=str(cleanup_owner_digest(*parts)), pipes_drained=False)
        observation["attempts"].append(entry)
        observation.update(process_count=2, pipes_drained=False)
        _write_helper(linux.spec(entry["attempt_id"], entry["owner_digest"], 1), dict(
            _helper_record(entry["owner_digest"]), attempt_id=entry["attempt_id"],
        ))
        (steps.root / "archived-b.json").write_text(json.dumps(record))
    if rescan:
        active_ids = frozenset({EXECUTION_ID}) if cut == "active" else frozenset()
        scan = reconcile_current_linux_cleanup(**kwargs, active_execution_ids=active_ids)
        assert not scan.authorized
    client = _RecordingClient()
    deliver_cleanup_record(client, delivery, EXECUTION_ID, capability=scan.authorized.get(EXECUTION_ID))
    assert not client.events
    kept = delivery.load(EXECUTION_ID)
    assert kept["status"] in (
        {"suspended", "needs_attention"} if rescan else {"pending"}
    )
    for key in ("cleanup_event_key", "cleanup_event", "authority_sha256", "sources_sha256", "attempt_ids"):
        assert kept[key] == original[key]


def test_archive_accepts_pending_to_complete_pipe_transition_and_retains_rejection(tmp_path):
    steps, decisions, linux, delivery = _stores(tmp_path)
    early = _observation()
    early["pipes_drained"] = early["attempts"][0]["pipes_drained"] = False
    late = _observation()
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())
    assert reconcile_linux_cleanup_observation(late, linux)
    for tag, observation in (("early", early), ("late", late)):
        (steps.root / f"archived-{tag}.json").write_text(json.dumps(_archived_execute(observation)))
    imported = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert not imported.authorized
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    original = delivery.load(EXECUTION_ID)
    assert original["cleanup_event"]["payload"]["pipes_drained"] is True
    client = _RecordingClient(ApiResult(409))
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID,
                                  capability=scan.authorized[EXECUTION_ID]) == "needs_attention"
    assert len(client.events) == 1
    kept = delivery.load(EXECUTION_ID)
    assert kept == dict(original, status="needs_attention", reason="cleanup_event_rejected", last_status_code=409)


@pytest.mark.parametrize("field", ["state", "supervisor", "key", "terminal"])
def test_corrupt_cleanup_archives_never_authorize_delivery(tmp_path, field):
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation())
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())
    assert reconcile_linux_cleanup_observation(record["cleanup_observation"], linux)
    if field == "state":
        record["cleanup_observation"]["attempts"][0]["state"] = []
    elif field == "supervisor":
        record["cleanup_observation"]["attempts"][0]["supervisor_id"] = []
    elif field == "key":
        record["cleanup_event_key"] = ["bad"]
    else:
        record["runtime_seq"] = 0
    (steps.root / "archived-corrupt.json").write_text(json.dumps(record))
    steps.save(record)
    if field in {"state", "supervisor"}:
        assert steps.load("project", "step")["reason"] == "checkpoint_unreadable"
    steps._path("project", "step").unlink()
    scan = reconcile_current_linux_cleanup(step_store=steps, decision_store=decisions, linux_store=linux,
                                           cleanup_delivery_store=delivery)
    assert not scan.authorized
    assert delivery.load(EXECUTION_ID)["status"] == "needs_attention"


def test_scheduler_does_not_deliver_when_cleanup_scan_errors(tmp_path, monkeypatch):
    import cairn.dispatcher.scheduler.loop as scheduler

    steps, decisions, linux, delivery = _stores(tmp_path)
    (steps.root / "archived-a.json").write_text(json.dumps(_archived_execute(_observation())))
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())
    reconcile_current_linux_cleanup(step_store=steps, decision_store=decisions, linux_store=linux,
                                    cleanup_delivery_store=delivery)
    assert delivery.load(EXECUTION_ID)["status"] == "pending"
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.container_manager = SimpleNamespace(linux_supervisor_store=linux)
    loop.futures = {}
    loop.step_recovery, loop.decision_recovery, loop.cleanup_delivery = steps, decisions, delivery
    loop.client = _RecordingClient()

    def fail(**_kwargs):
        raise OSError("scan I/O failed")

    monkeypatch.setattr(scheduler, "reconcile_current_linux_cleanup", fail)
    assert loop._reconcile_linux_cleanup() is False
    assert not loop.client.events


def test_runtime_event_running_task_excludes_canonical_sdk_journal_during_terminal_post(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from conftest import make_config, make_project, make_step

    steps, decisions, linux, delivery = _stores(tmp_path)
    step = make_step().model_copy(update={"id": "step", "created_at": "step-created"})
    project = make_project(steps=[step])
    project.project.id = "project"
    project.project.created_at = "project-created"
    project.project.status = "stopped"
    parts = [*EXECUTE_OWNER_PARTS[:8], "pi_sdk"]
    owner = str(cleanup_owner_digest(*parts))
    record = _archived_execute(_observation(owner_parts=parts))
    record.update(
        sdk_domain_finished=True, sdk_outcome_fact_id="fact", worker="pi-sdk", worker_identity="worker",
        status="runtime_event_pending", runtime_seq=0, runtime_terminal_recorded=False,
        post_event_status="done", runtime_event_outcome="success",
    )
    steps.save(record)
    entered, resume = Event(), Event()

    class Client(_RecordingClient):
        def record_runtime_event(self, *args):
            assert args[3] == "runtime_terminal"
            entered.set()
            assert resume.wait(5)
            return super().record_runtime_event(*args)

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = make_config()
    loop.container_manager = SimpleNamespace(linux_supervisor_store=linux)
    loop.futures = {}
    loop._log_state = {}
    loop.step_recovery, loop.decision_recovery, loop.cleanup_delivery = steps, decisions, delivery
    loop.client = Client()
    loop.client.get_project_without_evidence = lambda _pid: project
    checkpoint = steps._path("project", "step")
    before = checkpoint.read_bytes()
    with ThreadPoolExecutor(max_workers=1) as pool:
        loop.executor = pool
        try:
            assert loop._try_dispatch_runtime_event(SimpleNamespace(id="project", created_at=project.project.created_at))
            assert entered.wait(5)
            assert next(iter(loop.futures.values())).execution_identity.execution_id == EXECUTION_ID
            _write_helper(linux.spec(ATTEMPT_ID, owner, 1), _helper_record(owner))
            assert loop._reconcile_linux_cleanup()
            assert checkpoint.read_bytes() == before
        finally:
            resume.set()
        assert next(iter(loop.futures)).result(timeout=5) == "delivered"
    # The genuine terminal receipt was saved; stopped recovery preserves `done`
    # when a later sweep can freeze cleanup, even for a finished SDK marker.
    completed = steps.load("project", "step")
    assert completed["status"] == "done" and completed["runtime_terminal_recorded"]
    assert reconcile_linux_cleanup_observation(completed["cleanup_observation"], linux)
    steps.save(completed)
    pending = loop._prepare_stopped_cleanup_recovery(project, completed)
    assert pending["status"] == "cleanup_event_pending" and pending["cleanup_post_event_status"] == "done"
    assert steps.load("project", "step")["status"] == "cleanup_event_pending"
    rejected = _RecordingClient(ApiResult(409))
    assert run_runtime_event_task(
        rejected, "project", "step", steps, linux_store=linux,
    ) == "pending"
    assert not rejected.events
    deferred = steps.load("project", "step")
    assert StepRecoveryStore.sdk_finish_record(deferred)
    assert deferred["status"] == "cleanup_event_pending"
    assert deferred["cleanup_event"] == pending["cleanup_event"]


@pytest.mark.parametrize("conflict", ["key", "body", "authority", "delivered", "unreadable"])
def test_equal_pending_ledger_outbox_conflict_blocks_before_helper_import(tmp_path, conflict):
    record, _archive, kwargs, _scan, _original = _seed_archive_delivery(tmp_path, "execute")
    kwargs["step_store"].save(record)
    delivery = kwargs["cleanup_delivery_store"]
    outbox = delivery.load(EXECUTION_ID)
    if conflict == "key":
        outbox["cleanup_event_key"] = "different-cleanup-key"
    elif conflict == "body":
        outbox["cleanup_event"]["payload"]["pipes_drained"] = False
    elif conflict == "authority":
        outbox["authority_sha256"] = "0" * 64
    elif conflict == "delivered":
        outbox["status"] = "delivered"
    else:
        delivery._path(EXECUTION_ID).write_text("{", encoding="utf-8")
    if conflict != "unreadable":
        delivery.save(outbox)

    scan = reconcile_current_linux_cleanup(**kwargs)
    if not scan.canonical_conflicts:
        # Evidence import and cleanup permission are separate scans.
        scan = reconcile_current_linux_cleanup(**kwargs)

    assert scan.canonical_conflicts == {EXECUTION_ID}
    assert not scan.authorized
    kept = kwargs["step_store"].load("project", "step")
    assert kept["cleanup_delivery_blocked"] is True
    assert kept["cleanup_observation"]["attempts"][0]["state"] == (
        "pending" if conflict in {"key", "delivered", "unreadable"} else "complete"
    )
    client = _RecordingClient()
    assert run_runtime_event_task(
        client, "project", "step", kwargs["step_store"],
        linux_store=kwargs["linux_store"],
    ) == "needs_attention"
    assert not client.events


def test_sequence_one_replay_never_falls_through_to_conflicting_linux_cleanup(
    tmp_path,
):
    record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    linux = kwargs["linux_store"]
    assert reconcile_linux_cleanup_observation(record["cleanup_observation"], linux)
    payload = cleanup_payload(record["cleanup_observation"])
    record.update(
        status="runtime_event_pending",
        runtime_seq=0,
        runtime_terminal_recorded=False,
        cleanup_payload=payload,
        cleanup_confirmed=False,
        runtime_event={
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "payload": {"outcome": "settled", "exit_code": None, "reason": None},
        },
        post_event_status="done",
        runtime_event_outcome="success",
        retry_after=0,
    )
    kwargs["step_store"].save(record)
    outbox = kwargs["cleanup_delivery_store"].load(EXECUTION_ID)
    outbox["authority_sha256"] = "0" * 64
    kwargs["cleanup_delivery_store"].save(outbox)

    client = _RecordingClient()
    assert run_runtime_event_task(
        client, "project", "step", kwargs["step_store"], linux_store=linux,
    ) == "delivered"
    assert len(client.events) == 1
    assert client.events[0][3] == "runtime_terminal"

    scan = reconcile_current_linux_cleanup(**kwargs)
    assert scan.canonical_conflicts == {EXECUTION_ID}
    assert not scan.canonical_authorized
    assert len(client.events) == 1


@pytest.mark.parametrize("kind", ["execute", "decide"])
def test_matching_archive_outbox_and_canonical_authority_posts_exactly_once(tmp_path, kind):
    record, _archive, kwargs, _prior, original = _seed_archive_delivery(tmp_path, kind)
    store, key = _canonical_journal(kind, kwargs)
    store.save(record)

    scan = reconcile_current_linux_cleanup(**kwargs)
    client = _RecordingClient()
    result = _run_canonical_cleanup(client, kind, kwargs)

    assert not scan.authorized
    assert result in {"delivered", "continue"}
    assert len(client.events) == 1
    assert client.events[0][0] == "project"
    assert client.events[0][2:] == (
        original["cleanup_event"]["runtime_seq"], "cleanup_confirmed",
        original["cleanup_event"]["payload"], original["cleanup_event_key"],
    )
    assert store.load(*key)["cleanup_confirmed"] is True
    reconcile_current_linux_cleanup(**kwargs)
    assert len(client.events) == 1


@pytest.mark.parametrize("predecessor", ["key", "body"])
def test_execute_predecessor_conflict_blocks_without_outbox(tmp_path, predecessor):
    record, archive, kwargs, _scan, _original = _seed_archive_delivery(tmp_path, "execute")
    _freeze_cleanup(record, "execute", kwargs["linux_store"])
    kwargs["step_store"].save(record)
    archived = json.loads(json.dumps(record))
    if predecessor == "key":
        archived["runtime_terminal_key"] = "different-terminal-key"
    else:
        archived["runtime_event"]["payload"]["reason"] = "different valid reason"
    archive.write_text(json.dumps(archived), encoding="utf-8")
    kwargs["cleanup_delivery_store"]._path(EXECUTION_ID).unlink()

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert scan.canonical_conflicts == {EXECUTION_ID}
    assert kwargs["cleanup_delivery_store"].load(EXECUTION_ID)["reason"] == \
        "cleanup_terminal_authority_conflict"
    client = _RecordingClient()
    assert run_runtime_event_task(
        client, "project", "step", kwargs["step_store"], linux_store=kwargs["linux_store"],
    ) == "pending"
    assert not client.events


@pytest.mark.parametrize("kind", ["execute", "decide"])
@pytest.mark.parametrize("with_outbox", [False, True])
def test_canonical_pipe_observation_must_match_archive_request(tmp_path, kind, with_outbox):
    record, archive, kwargs, _scan, original = _seed_archive_delivery(tmp_path, kind)
    archived = json.loads(archive.read_text(encoding="utf-8"))
    _freeze_cleanup(archived, kind, kwargs["linux_store"])
    archive.write_text(json.dumps(archived), encoding="utf-8")
    archive_before = archive.read_bytes()
    if not with_outbox:
        kwargs["cleanup_delivery_store"]._path(EXECUTION_ID).unlink()
    canonical = json.loads(json.dumps(record))
    canonical["cleanup_observation"]["attempts"][0]["pipes_drained"] = False
    canonical["cleanup_observation"]["pipes_drained"] = False
    store, key = _canonical_journal(kind, kwargs)
    store.save(canonical)

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert scan.canonical_conflicts == {EXECUTION_ID}
    assert archive.read_bytes() == archive_before
    kept = store.load(*key)
    assert kept["cleanup_observation"]["attempts"][0]["pipes_drained"] is False
    client = _RecordingClient()
    _run_canonical_cleanup(client, kind, kwargs)
    assert not client.events
    if with_outbox:
        outbox = kwargs["cleanup_delivery_store"].load(EXECUTION_ID)
        assert outbox["cleanup_event_key"] == original["cleanup_event_key"]
        assert outbox["cleanup_event"] == original["cleanup_event"]


@pytest.mark.parametrize("kind", ["execute", "decide"])
@pytest.mark.parametrize("occupied", ["duplicate", "dangling_symlink"])
def test_occupied_unreadable_outbox_blocks_without_rewrite(tmp_path, kind, occupied):
    record, _archive, kwargs, _scan, _original = _seed_archive_delivery(tmp_path, kind)
    store, _key = _canonical_journal(kind, kwargs)
    store.save(record)
    delivery = kwargs["cleanup_delivery_store"]
    path = delivery._path(EXECUTION_ID)
    if occupied == "duplicate":
        serialized = path.read_text(encoding="utf-8")
        serialized = serialized.replace(
            '"cleanup_event_key":', '"cleanup_event_key":"shadow","cleanup_event_key":', 1,
        )
        path.write_text(serialized, encoding="utf-8")
        before = path.read_bytes()
    else:
        path.unlink()
        target = tmp_path / "missing-outbox-target"
        _symlink_or_skip(path, target)
        before = path.readlink()

    assert delivery.load(EXECUTION_ID)["reason"] == "cleanup_delivery_unreadable"
    assert delivery.pending() == []
    scan = reconcile_current_linux_cleanup(**kwargs)

    assert scan.canonical_conflicts == {EXECUTION_ID}
    assert not scan.authorized
    if occupied == "duplicate":
        assert path.read_bytes() == before
    else:
        assert path.is_symlink() and path.readlink() == before
    client = _RecordingClient()
    _run_canonical_cleanup(client, kind, kwargs)
    assert not client.events


def test_v1_windows_canonical_journal_is_not_blocked_by_v2_arbitration(tmp_path):
    steps, decisions, linux, delivery = _stores(tmp_path)
    legacy = {
        "process_count": 1,
        "confirmed_count": 1,
        "confirmed_empty": True,
        "pipes_drained": True,
        "supervisor_id": "windows-job-object-v1",
    }
    steps.save(_archived_execute(legacy))

    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )

    assert not scan.canonical_conflicts
    assert steps.load("project", "step").get("cleanup_delivery_blocked") is not True


@pytest.mark.parametrize("conflict", ["archive_key", "archive_body", "archive_confirmed", "outbox_key"])
def test_equal_ledger_conflicting_authority_blocks_canonical_cleanup(tmp_path, conflict):
    record, archive, kwargs, _scan, original = _seed_archive_delivery(tmp_path, "execute")
    linux = kwargs["linux_store"]
    _freeze_cleanup(record, "execute", linux)
    kwargs["step_store"].save(record)
    archived = json.loads(json.dumps(record))
    if conflict == "archive_key":
        archived["cleanup_event_key"] = "different-cleanup-key"
    elif conflict == "archive_body":
        archived["cleanup_event"]["payload"]["pipes_drained"] = False
    elif conflict == "archive_confirmed":
        archived["cleanup_confirmed"] = True
        archived["last_cleanup_event_status"] = 200
    else:
        archived = _archived_execute(record["cleanup_observation"])
        outbox = kwargs["cleanup_delivery_store"].load(EXECUTION_ID)
        outbox["cleanup_event_key"] = "different-cleanup-key"
        kwargs["cleanup_delivery_store"].save(outbox)
    archive.write_text(json.dumps(archived), encoding="utf-8")

    scan = reconcile_current_linux_cleanup(**kwargs)
    assert scan.canonical_conflicts == {EXECUTION_ID}
    client = _RecordingClient()
    assert run_runtime_event_task(
        client, "project", "step", kwargs["step_store"], linux_store=linux,
    ) == "pending"
    kept = kwargs["step_store"].load("project", "step")
    assert kept["cleanup_delivery_blocked"] is True
    assert kept["cleanup_event"] == record["cleanup_event"]
    assert kept["cleanup_event_key"] == record["cleanup_event_key"]
    assert not client.events
    assert kwargs["cleanup_delivery_store"].load(EXECUTION_ID)["status"] == "needs_attention"
    assert original["attempt_ids"] == [ATTEMPT_ID]


def test_decision_cleanup_after_lease_renewal_uses_reloaded_identity(tmp_path):
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _decision_record()
    owner = record["cleanup_observation"]["attempts"][0]["owner_digest"]
    _write_helper(linux.spec(ATTEMPT_ID, owner, 1), _helper_record(owner))
    _freeze_cleanup(record, "decide", linux)
    decisions.save(record)
    reloaded = decisions.identity(record)
    original = replace(reloaded, lease_expires_at="2098-01-01T00:00:00Z")
    identities = []

    class Client(_RecordingClient):
        def get_decision_state(self, _project_id, identity):
            identities.append(("state", identity))
            return super().get_decision_state(_project_id, identity)

        def record_runtime_event(self, project_id, identity, *args, **kwargs):
            identities.append(("post", identity))
            return super().record_runtime_event(project_id, identity, *args, **kwargs)

    scan = reconcile_current_linux_cleanup(
        step_store=steps,
        decision_store=decisions,
        linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert decide._deliver_decision_cleanup(
        Client(), decisions, decisions.load("project"), original,
        linux_store=linux,
        cleanup_grant=scan.canonical_authorized[EXECUTION_ID],
    ) == "delivered"
    assert identities == [("state", reloaded), ("post", reloaded)]
    assert decisions.load("project")["cleanup_confirmed"] is True


def test_decision_cleanup_immutable_fence_mismatch_makes_no_requests(tmp_path):
    _steps, decisions, linux, _delivery = _stores(tmp_path)
    record = _decision_record()
    owner = record["cleanup_observation"]["attempts"][0]["owner_digest"]
    _write_helper(linux.spec(ATTEMPT_ID, owner, 1), _helper_record(owner))
    _freeze_cleanup(record, "decide", linux)
    decisions.save(record)
    identity = replace(decisions.identity(record), knowledge_revision=record["knowledge_revision"] + 1)

    class Client:
        def get_decision_state(self, *_args):
            raise AssertionError("immutable fence mismatch must not GET")

        def record_runtime_event(self, *_args, **_kwargs):
            raise AssertionError("immutable fence mismatch must not POST")

    assert decide._deliver_decision_cleanup(
        Client(), decisions, decisions.load("project"), identity, linux_store=linux,
    ) == "cleanup_waiting"
    assert decisions.load("project")["cleanup_confirmed"] is not True


def _seed_canonical_grant(tmp_path: Path, kind: str):
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation()) if kind == "execute" else _decision_record()
    owner = record["cleanup_observation"]["attempts"][0]["owner_digest"]
    _write_helper(linux.spec(ATTEMPT_ID, owner, 1), _helper_record(owner))
    _freeze_cleanup(record, kind, linux)
    store = steps if kind == "execute" else decisions
    key = ("project", "step") if kind == "execute" else ("project",)
    store.save(record)
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    return record, store, key, linux, delivery, scan.canonical_authorized[EXECUTION_ID]


def _assert_checkpoint_writer_is_unblocked(store, value):
    finished = threading.Event()
    thread = threading.Thread(
        target=lambda: (store.save(value), finished.set()), daemon=True,
    )
    thread.start()
    assert finished.wait(2)
    thread.join(2)
    assert not thread.is_alive()


def test_decision_failed_helper_proof_after_get_releases_send_boundary(tmp_path):
    record, store, key, linux, _delivery, grant = _seed_canonical_grant(
        tmp_path, "decide",
    )
    owner = record["cleanup_observation"]["attempts"][0]["owner_digest"]
    marker = Path(str(linux.spec(ATTEMPT_ID, owner, 1).record_path) + ".durable")

    class Client(_RecordingClient):
        def get_decision_state(self, *_args):
            marker.unlink()
            return super().get_decision_state(*_args)

    assert run_decision_receipt_recovery(
        Client(), store, store.load(*key), linux_store=linux,
        cleanup_grant=grant,
    ) == "cleanup_waiting"
    assert grant._send_boundary is None
    _assert_checkpoint_writer_is_unblocked(store, store.load(*key))


def test_decision_exceptional_final_revalidation_releases_send_boundary(
    tmp_path, monkeypatch,
):
    record, store, key, linux, _delivery, grant = _seed_canonical_grant(
        tmp_path, "decide",
    )
    armed = False
    real_load_complete = linux.load_complete

    class Client(_RecordingClient):
        def get_decision_state(self, *_args):
            nonlocal armed
            armed = True
            return super().get_decision_state(*_args)

    def interrupt_final_revalidation(*args, **kwargs):
        if armed and grant._send_boundary is not None:
            raise KeyboardInterrupt("final proof interrupted")
        return real_load_complete(*args, **kwargs)

    monkeypatch.setattr(linux, "load_complete", interrupt_final_revalidation)
    client = Client()
    with pytest.raises(KeyboardInterrupt, match="final proof interrupted"):
        run_decision_receipt_recovery(
            client, store, store.load(*key), linux_store=linux,
            cleanup_grant=grant,
        )
    assert not client.events
    assert grant._send_boundary is None
    _assert_checkpoint_writer_is_unblocked(store, store.load(*key))


def test_execute_failed_helper_proof_releases_send_boundary(
    tmp_path, monkeypatch,
):
    from cairn.dispatcher.runtime import cleanup_recovery

    record, store, key, linux, _delivery, grant = _seed_canonical_grant(
        tmp_path, "execute",
    )
    owner = record["cleanup_observation"]["attempts"][0]["owner_digest"]
    marker = Path(str(linux.spec(ATTEMPT_ID, owner, 1).record_path) + ".durable")
    real_verify = cleanup_recovery.verified_cleanup_payload
    removed = False

    def fail_after_caller_entry(*args, **kwargs):
        nonlocal removed
        if not removed:
            removed = True
            marker.unlink()
        return real_verify(*args, **kwargs)

    monkeypatch.setattr(
        cleanup_recovery, "verified_cleanup_payload", fail_after_caller_entry,
    )
    client = _RecordingClient()
    assert run_runtime_event_task(
        client, "project", "step", store,
        linux_store=linux, cleanup_grant=grant,
    ) == "pending"
    assert not client.events and grant._send_boundary is None
    _assert_checkpoint_writer_is_unblocked(store, store.load(*key))


def test_identical_outbox_retries_directory_fsync_before_authorization(tmp_path, monkeypatch):
    from cairn.dispatcher.runtime import cleanup_delivery

    _record, _archive, kwargs, _scan, original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    delivery = kwargs["cleanup_delivery_store"]
    calls = []
    monkeypatch.setattr(
        cleanup_delivery,
        "fsync_directory_if_supported",
        lambda root: calls.append(root),
    )

    assert delivery.save(original) is False
    assert calls == [delivery.root]
    calls.clear()
    loaded, digest = delivery.load_with_digest(
        EXECUTION_ID, require_durable=True,
    )
    assert loaded == original and digest is not None
    assert calls == [delivery.root]


def test_archive_import_scan_persists_only_and_later_scan_authorizes(tmp_path):
    steps, decisions, linux, delivery = _stores(tmp_path)
    archive = steps.root / "archived-import.json"
    archive.write_text(json.dumps(_archived_execute(_observation())), encoding="utf-8")
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())
    kwargs = dict(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )

    imported = reconcile_current_linux_cleanup(**kwargs)
    assert not imported.authorized
    assert delivery.load(EXECUTION_ID)["status"] == "pending"

    authorized = reconcile_current_linux_cleanup(**kwargs)
    assert EXECUTION_ID in authorized.authorized


def test_same_execution_cross_kind_canonical_conflict_blocks_all_grants(tmp_path):
    steps, decisions, linux, delivery = _stores(tmp_path)
    execute = _archived_execute(_observation())
    decision = _decision_record()
    steps.save(execute)
    decisions.save(decision)
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )

    assert not scan.authorized and not scan.canonical_authorized
    assert scan.canonical_conflicts == {EXECUTION_ID}
    assert delivery.load(EXECUTION_ID)["reason"] == "cleanup_execution_kind_conflict"
    assert steps.load("project", "step")["cleanup_delivery_blocked"] is True
    assert decisions.load("project")["cleanup_delivery_blocked"] is True


def test_late_canonical_inventory_change_consumes_grant_without_post(tmp_path):
    _record, _archive, kwargs, scan, original = _seed_archive_delivery(tmp_path, "execute")
    other = _archived_execute(_observation())
    other.update(
        execution_id="22222222-2222-4222-8222-222222222222",
        project_id="other-project", step_id="other-step", cleanup_observation=None,
    )
    kwargs["step_store"].save(other)
    client = _RecordingClient()

    assert deliver_cleanup_record(
        client, kwargs["cleanup_delivery_store"], EXECUTION_ID,
        capability=scan.authorized[EXECUTION_ID],
    ) == "suspended"
    assert not client.events
    assert kwargs["cleanup_delivery_store"].load(EXECUTION_ID) == original
    assert not scan.authorized[EXECUTION_ID].consume(original)


def test_archive_outbox_change_during_decision_get_makes_no_post_and_no_write(tmp_path):
    _record, _archive, kwargs, scan, _original = _seed_archive_delivery(tmp_path, "decide")
    delivery = kwargs["cleanup_delivery_store"]

    class Client(_RecordingClient):
        def get_decision_state(self, *_args):
            replacement = delivery.load(EXECUTION_ID)
            replacement["retry_after"] = 123
            delivery.save(replacement)
            return super().get_decision_state(*_args)

    client = Client()
    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID, capability=scan.authorized[EXECUTION_ID],
    ) == "suspended"
    assert not client.events
    assert delivery.load(EXECUTION_ID)["retry_after"] == 123


def test_cleanup_capability_is_one_use_after_uncertain_post_and_deadline(tmp_path):
    _record, _archive, kwargs, scan, _original = _seed_archive_delivery(tmp_path, "execute")
    delivery = kwargs["cleanup_delivery_store"]
    client = _RecordingClient(ApiResult(0, uncertain=True))
    capability = scan.authorized[EXECUTION_ID]

    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID, capability=capability,
    ) == "pending"
    due = delivery.load(EXECUTION_ID)
    due["retry_after"] = 0
    delivery.save(due)
    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID, capability=capability,
    ) == "suspended"
    assert len(client.events) == 1


@pytest.mark.parametrize("kind", ["execute", "decide"])
def test_canonical_grant_is_one_use_and_post_cas_preserves_newer_checkpoint(tmp_path, kind):
    record, store, key, linux, delivery, grant = _seed_canonical_grant(tmp_path, kind)

    class Client(_RecordingClient):
        def record_runtime_event(self, *args, **kwargs):
            newer = store.load(*key)
            if kind == "execute":
                newer["retry_after"] = 77
            else:
                newer["cleanup_retry_after"] = 77
            store.save(newer)
            return super().record_runtime_event(*args, **kwargs)

    client = Client()
    if kind == "execute":
        result = run_runtime_event_task(
            client, "project", "step", store, linux_store=linux,
            cleanup_grant=grant,
        )
    else:
        result = run_decision_receipt_recovery(
            client, store, store.load(*key), linux_store=linux,
            cleanup_grant=grant,
        )
    assert result in {"delivered", "continue"}
    kept = store.load(*key)
    assert kept.get("cleanup_confirmed") is not True
    assert kept["retry_after" if kind == "execute" else "cleanup_retry_after"] == 77
    assert len(client.events) == 1

    if kind == "execute":
        run_runtime_event_task(
            client, "project", "step", store, linux_store=linux,
            cleanup_grant=grant,
        )
    else:
        run_decision_receipt_recovery(
            client, store, store.load(*key), linux_store=linux,
            cleanup_grant=grant,
        )
    assert len(client.events) == 1


@pytest.mark.parametrize("kind,due", [("execute", 12.5), ("decide", 34.5)])
def test_canonical_due_at_uses_execute_and_decision_cleanup_deadlines(tmp_path, kind, due):
    record, store, key, linux, delivery, _grant = _seed_canonical_grant(tmp_path, kind)
    field = "retry_after" if kind == "execute" else "cleanup_retry_after"
    record = store.load(*key)
    record[field] = due
    store.save(record)
    scan = reconcile_current_linux_cleanup(
        step_store=store if kind == "execute" else StepRecoveryStore(tmp_path / "unused-steps"),
        decision_store=store if kind == "decide" else DecisionRecoveryStore(tmp_path / "unused-decisions"),
        linux_store=linux, cleanup_delivery_store=delivery,
    )
    assert scan.canonical_authorized[EXECUTION_ID].due_at == due


def test_malformed_surrogate_identifier_isolated_without_rewrite_or_grant(tmp_path):
    steps, decisions, linux, delivery = _stores(tmp_path)
    path = decisions.root / "malformed-surrogate.json"
    path.write_text(
        json.dumps({"project_id": "\ud800", "execution_id": EXECUTION_ID}),
        encoding="utf-8",
    )
    before = path.read_bytes()

    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )

    assert not scan.authorized and not scan.canonical_authorized
    assert path.read_bytes() == before
    assert delivery.load(EXECUTION_ID) is None


def test_canonical_decision_authority_rejection_is_terminal_and_frozen(tmp_path):
    record, store, key, linux, _delivery, grant = _seed_canonical_grant(tmp_path, "decide")
    frozen_event = json.loads(json.dumps(record["cleanup_event"]))
    frozen_key = record["cleanup_event_key"]

    class Client(_RecordingClient):
        def get_decision_state(self, *_args):
            return ApiResult(409, {"detail": {"code": "STALE_DECISION_FENCE"}})

    client = Client()
    assert run_decision_receipt_recovery(
        client, store, store.load(*key), linux_store=linux, cleanup_grant=grant,
    ) == "needs_attention"
    kept = store.load(*key)
    assert kept["status"] == "needs_attention"
    assert kept["cleanup_delivery_blocked"] is True
    assert kept["reason"] == "cleanup_authority_rejected:STALE_DECISION_FENCE"
    assert kept["cleanup_event"] == frozen_event
    assert kept["cleanup_event_key"] == frozen_key
    assert not client.events


def test_raw_incomparable_history_blocks_canonical_cleanup_without_rewriting_frozen_request(tmp_path):
    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation())
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())
    assert reconcile_linux_cleanup_observation(record["cleanup_observation"], linux)
    payload = cleanup_payload(record["cleanup_observation"])
    record.update(status="cleanup_event_pending", cleanup_payload=payload, cleanup_post_event_status="done",
                  cleanup_event={"runtime_seq": 2, "type": "cleanup_confirmed", "payload": payload})
    steps.save(record)
    different = _observation()
    different["attempts"][0]["attempt_id"] = "3" * 32
    (steps.root / "archived-conflicting.json").write_text(json.dumps(_archived_execute(different)))
    scan = reconcile_current_linux_cleanup(step_store=steps, decision_store=decisions, linux_store=linux,
                                           cleanup_delivery_store=delivery)
    assert scan.canonical_conflicts == {EXECUTION_ID}
    assert delivery.load(EXECUTION_ID)["reason"] == "cleanup_attempt_history_incomparable"
    client = _RecordingClient()
    assert run_runtime_event_task(client, "project", "step", steps, linux_store=linux) == "pending"
    kept = steps.load("project", "step")
    assert kept["cleanup_delivery_blocked"] is True
    assert kept["cleanup_event"] == record["cleanup_event"]
    assert kept["cleanup_event_key"] == record["cleanup_event_key"]
    assert not client.events


@pytest.mark.parametrize("kind", ["execute", "decide"])
def test_replaced_canonical_grant_never_enters_sequence_one_or_decision_domain(tmp_path, kind):
    _record, store, key, linux, _delivery, grant = _seed_canonical_grant(tmp_path, kind)
    replacement = store.load(*key)
    if kind == "execute":
        replacement.update(
            status="runtime_event_pending",
            runtime_seq=0,
            runtime_terminal_recorded=False,
            runtime_event={
                "runtime_seq": 1, "type": "runtime_terminal",
                "payload": {"outcome": "lost", "exit_code": None, "reason": "replacement"},
            },
            post_event_status="needs_attention",
            runtime_event_outcome="failed",
        )
    else:
        replacement.update(
            status="authority_pending", authority_mode="state_recheck",
            authority_context="release_pending", authority_attempts=0,
            release_outcome="stale_plan",
        )
        replacement.pop("cleanup_event", None)
        replacement.pop("cleanup_post_event_status", None)
    store.save(replacement)

    class Client(_RecordingClient):
        def get_decision_state(self, *_args):
            raise AssertionError("stale cleanup grant must not perform Decision GET")

        def apply_plan(self, *_args):
            raise AssertionError("stale cleanup grant must not apply")

        def release_decision(self, *_args):
            raise AssertionError("stale cleanup grant must not release")

    client = Client()
    if kind == "execute":
        assert run_runtime_event_task(
            client, "project", "step", store, linux_store=linux, cleanup_grant=grant,
        ) == "pending"
    else:
        assert run_decision_receipt_recovery(
            client, store, replacement, linux_store=linux, cleanup_grant=grant,
        ) == "cleanup_waiting"
    assert not client.events


def test_archive_old_capability_cannot_send_after_exact_byte_restore_but_fresh_can(tmp_path):
    _record, _archive, kwargs, scan, original = _seed_archive_delivery(tmp_path, "execute")
    delivery = kwargs["cleanup_delivery_store"]
    capability = scan.authorized[EXECUTION_ID]
    client = _RecordingClient(ApiResult(0, uncertain=True))

    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID, capability=capability,
    ) == "pending"
    delivery._path(EXECUTION_ID).write_bytes(json.dumps(
        original, ensure_ascii=False, separators=(",", ":"),
    ).encode())
    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID, capability=capability,
    ) == "suspended"
    assert len(client.events) == 1

    fresh = reconcile_current_linux_cleanup(**kwargs)
    assert EXECUTION_ID in fresh.authorized
    client.result = ApiResult(200)
    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID, capability=fresh.authorized[EXECUTION_ID],
    ) == "delivered"
    assert len(client.events) == 2


def test_archive_suspend_and_reactivation_preserve_retry_deadline(tmp_path):
    _record, archive, kwargs, _scan, original = _seed_archive_delivery(tmp_path, "execute")
    delivery = kwargs["cleanup_delivery_store"]
    delayed = dict(original, retry_after=time.time() + 120)
    delivery.save(delayed)
    before = archive.read_bytes()
    archive.write_text("{broken", encoding="utf-8")
    reconcile_current_linux_cleanup(**kwargs)
    assert delivery.load(EXECUTION_ID)["retry_after"] == delayed["retry_after"]
    archive.write_bytes(before)
    reconcile_current_linux_cleanup(**kwargs)
    assert delivery.load(EXECUTION_ID)["retry_after"] == delayed["retry_after"]


def test_archive_decision_403_is_terminal_and_not_retried(tmp_path):
    _record, _archive, kwargs, scan, _original = _seed_archive_delivery(tmp_path, "decide")

    class Client(_RecordingClient):
        def get_decision_state(self, *_args):
            self.state_calls += 1
            return ApiResult(403, {"detail": "host authority is required"})

    client = Client()
    client.state_calls = 0
    assert deliver_cleanup_record(
        client, kwargs["cleanup_delivery_store"], EXECUTION_ID,
        capability=scan.authorized[EXECUTION_ID],
    ) == "needs_attention"
    assert client.state_calls == 1 and not client.events
    kept = kwargs["cleanup_delivery_store"].load(EXECUTION_ID)
    assert kept["reason"] == "cleanup_authority_rejected:forbidden"
    assert not reconcile_current_linux_cleanup(**kwargs).authorized


def test_cross_instance_outbox_cas_cannot_overwrite_intervening_save(tmp_path):
    _record, _archive, kwargs, _scan, original = _seed_archive_delivery(tmp_path, "execute")
    first = CleanupDeliveryStore(kwargs["cleanup_delivery_store"].root)
    second = CleanupDeliveryStore(first.root)
    _loaded, digest = first.load_with_digest(EXECUTION_ID)
    assert digest is not None
    entered = threading.Event()
    release = threading.Event()
    original_save_locked = first._save_locked

    def paused_save(value):
        entered.set()
        assert release.wait(2)
        return original_save_locked(value)

    first._save_locked = paused_save  # type: ignore[method-assign]
    outcomes = []
    stale = dict(original, retry_after=11)
    newer = dict(original, retry_after=22)
    cas_thread = threading.Thread(
        target=lambda: outcomes.append(first.save_if_digest(stale, digest)),
    )
    save_thread = threading.Thread(target=lambda: second.save(newer))
    cas_thread.start()
    assert entered.wait(2)
    save_thread.start()
    time.sleep(0.05)
    assert save_thread.is_alive()
    release.set()
    cas_thread.join(2)
    save_thread.join(2)
    assert outcomes == [True]
    assert second.load(EXECUTION_ID)["retry_after"] == 22


def test_long_non_uuid_execution_is_silent_and_byte_preserving(tmp_path):
    steps, decisions, linux, delivery = _stores(tmp_path)
    path = decisions.root / "malformed-long.json"
    path.write_text(json.dumps({
        "project_id": "project",
        "execution_id": "x" * 65536,
        "status": "done",
    }), encoding="utf-8")
    before = path.read_bytes()
    scan = reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    assert not scan.authorized and not scan.canonical_authorized
    assert path.read_bytes() == before
    assert delivery.pending() == []


def test_linux_grant_rejects_windows_replacement_without_post_or_checkpoint_write(tmp_path):
    _record, store, key, linux, _delivery, grant = _seed_canonical_grant(tmp_path, "execute")
    replacement = store.load(*key)
    windows_observation = {
        "process_count": 1,
        "confirmed_count": 1,
        "confirmed_empty": True,
        "pipes_drained": True,
        "supervisor_id": "windows-job-object-v1",
    }
    windows_payload = cleanup_payload(windows_observation)
    replacement.update(
        cleanup_observation=windows_observation,
        cleanup_payload=windows_payload,
        cleanup_event={
            "runtime_seq": 2,
            "type": "cleanup_confirmed",
            "payload": windows_payload,
        },
    )
    store.save(replacement)
    before = store._path(*key).read_bytes()
    client = _RecordingClient()

    assert run_runtime_event_task(
        client, "project", "step", store, linux_store=linux, cleanup_grant=grant,
    ) == "pending"
    assert not client.events
    assert store._path(*key).read_bytes() == before


def test_missing_outbox_attempt_consumes_archive_capability_before_restore(tmp_path):
    _record, _archive, kwargs, scan, _original = _seed_archive_delivery(tmp_path, "execute")
    delivery = kwargs["cleanup_delivery_store"]
    path = delivery._path(EXECUTION_ID)
    encoded = path.read_bytes()
    capability = scan.authorized[EXECUTION_ID]
    path.unlink()
    client = _RecordingClient()

    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID, capability=capability,
    ) == "ineligible"
    path.write_bytes(encoded)
    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID, capability=capability,
    ) == "suspended"
    assert not client.events


def test_stale_decision_inventory_is_rejected_before_get_or_write(tmp_path):
    _record, _archive, kwargs, scan, _original = _seed_archive_delivery(tmp_path, "decide")
    delivery = kwargs["cleanup_delivery_store"]
    before = delivery._path(EXECUTION_ID).read_bytes()
    unrelated = _archived_execute(_observation())
    unrelated.update(
        execution_id="22222222-2222-4222-8222-222222222222",
        project_id="other", step_id="other-step", cleanup_observation=None,
    )
    kwargs["step_store"].save(unrelated)

    class Client:
        def get_decision_state(self, *_args):
            raise AssertionError("stale inventory must be rejected before Decision GET")

        def record_runtime_event(self, *_args, **_kwargs):
            raise AssertionError("stale inventory must not POST")

    assert deliver_cleanup_record(
        Client(), delivery, EXECUTION_ID, capability=scan.authorized[EXECUTION_ID],
    ) == "suspended"
    assert delivery._path(EXECUTION_ID).read_bytes() == before


@pytest.mark.skipif(os.name != "posix", reason="FIFO discovery is POSIX-only")
def test_commit_discovery_skips_unrelated_fifo_and_returns_eligible_record(tmp_path):
    steps = StepRecoveryStore(tmp_path / "steps")
    eligible = _archived_execute(_observation())
    eligible["status"] = "commit_pending"
    steps.save(eligible)
    fifo = steps.root / "unrelated.json"
    os.mkfifo(fifo)
    try:
        found = steps.commit_pending_for_project("project")
    finally:
        fifo.unlink()
    assert [record["step_id"] for record in found] == ["step"]


def test_invalid_archive_identity_fences_top_level_and_owner_execution(tmp_path):
    _record, archive, kwargs, _scan, _original = _seed_archive_delivery(tmp_path, "execute")
    bad_id = "22222222-2222-4222-8222-222222222222"
    bad = _archived_execute(_observation())
    bad.update(
        execution_id=bad_id,
        project_id="other",
        step_id="other-step",
        lease_expires_at="x" * 65536,
    )
    archive.with_name("archived-oversized-lease.json").write_text(json.dumps(bad))

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert EXECUTION_ID not in scan.authorized
    assert bad_id not in scan.authorized
    assert kwargs["cleanup_delivery_store"].load(bad_id) is None
    assert kwargs["cleanup_delivery_store"].load(EXECUTION_ID)["status"] == "suspended"


def test_unrelated_non_uuid_checkpoint_is_isolated_without_suspending_healthy_archive(tmp_path):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(tmp_path, "execute")
    steps = kwargs["step_store"]
    bad = _archived_execute(_observation())
    bad.pop("cleanup_observation")
    bad.update(project_id="other", step_id="other-step", execution_id="not-a-uuid")
    steps.save(bad)
    path = steps._path("other", "other-step")
    before = path.read_bytes()

    scan = reconcile_current_linux_cleanup(**kwargs)

    fence = steps.load("other", "other-step")
    assert path.exists() and fence is not None and not StepRecoveryStore.eligible(fence)
    assert any(candidate.read_bytes() == before for candidate in steps.root.glob("archived-*.json"))
    assert EXECUTION_ID in scan.authorized
    assert kwargs["cleanup_delivery_store"].load(EXECUTION_ID)["status"] == "pending"


def test_unsendable_canonical_does_not_starve_healthy_archive_at_one_worker(tmp_path):
    from conftest import make_config

    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(tmp_path, "execute")
    steps = kwargs["step_store"]
    linux = kwargs["linux_store"]
    bad_id = "22222222-2222-4222-8222-222222222222"
    parts = list(EXECUTE_OWNER_PARTS)
    parts[1], parts[3], parts[5] = "other", "other-step", bad_id
    observation = _observation(owner_parts=parts)
    observation["attempts"][0]["attempt_id"] = "3" * 32
    owner = observation["attempts"][0]["owner_digest"]
    helper = dict(_helper_record(owner), attempt_id="3" * 32)
    _write_helper(linux.spec("3" * 32, owner, 1), helper)
    bad = _archived_execute(observation)
    bad.update(
        project_id="other", step_id="other-step", execution_id=bad_id,
        lease_expires_at="not-a-date",
    )
    _freeze_cleanup(bad, "execute", linux)
    steps.save(bad)

    loop = DispatcherLoop.__new__(DispatcherLoop)
    config = make_config()
    loop.config = config.model_copy(update={"runtime": config.runtime.model_copy(
        update={"max_workers": 1, "max_project_workers": 1},
    )})
    loop.futures = {}
    loop.container_manager = SimpleNamespace(linux_supervisor_store=linux)
    loop.step_recovery = steps
    loop.decision_recovery = kwargs["decision_store"]
    loop.cleanup_delivery = kwargs["cleanup_delivery_store"]
    loop.client = _RecordingClient()

    for _ in range(3):
        assert loop._reconcile_linux_cleanup() is True
    assert loop.cleanup_delivery.load(EXECUTION_ID)["status"] == "delivered"
    assert [call[1].execution_id for call in loop.client.events] == [EXECUTION_ID]


def test_persistent_journal_directory_fsync_failure_never_grants_or_posts(tmp_path, monkeypatch):
    from cairn.dispatcher.runtime import cleanup_recovery, step_recovery

    steps, decisions, linux, delivery = _stores(tmp_path)
    record = _archived_execute(_observation())
    _write_helper(linux.spec(ATTEMPT_ID, OWNER, 1), _helper_record())
    _freeze_cleanup(record, "execute", linux)

    def fail_barrier(_root):
        raise OSError("persistent directory fsync failure")

    monkeypatch.setattr(step_recovery, "fsync_directory_if_supported", fail_barrier)
    with pytest.raises(OSError, match="persistent directory fsync failure"):
        steps.save(record)
    assert steps._path("project", "step").exists()
    monkeypatch.setattr(cleanup_recovery, "fsync_directory_if_supported", fail_barrier)

    kwargs = dict(
        step_store=steps,
        decision_store=decisions,
        linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    for _ in range(2):
        with pytest.raises(OSError, match="persistent directory fsync failure"):
            reconcile_current_linux_cleanup(**kwargs)

    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(runtime=SimpleNamespace(max_workers=1))
    loop.futures = {}
    loop.container_manager = SimpleNamespace(linux_supervisor_store=linux)
    loop.step_recovery = steps
    loop.decision_recovery = decisions
    loop.cleanup_delivery = delivery
    loop.client = _RecordingClient()
    assert loop._reconcile_linux_cleanup() is False
    assert not loop.client.events


def test_suspend_digest_cas_preserves_concurrent_retry_deadline(tmp_path, monkeypatch):
    _record, archive, kwargs, _scan, original = _seed_archive_delivery(tmp_path, "execute")
    delivery = kwargs["cleanup_delivery_store"]
    archive.write_text("{broken", encoding="utf-8")
    original_suspend = delivery.suspend
    replacement = dict(original, retry_after=9876)
    raced = False

    def race(record, reason, *, expected_sha256=None):
        nonlocal raced
        if not raced:
            raced = True
            delivery.save(replacement)
        return original_suspend(record, reason, expected_sha256=expected_sha256)

    monkeypatch.setattr(delivery, "suspend", race)
    reconcile_current_linux_cleanup(**kwargs)

    kept = delivery.load(EXECUTION_ID)
    assert kept["status"] == "pending"
    assert kept["retry_after"] == 9876


def test_recovery_namespace_lock_releases_after_open_and_unlock_failures(tmp_path, monkeypatch):
    from cairn.dispatcher.runtime.fs import RecoveryNamespaceLock

    lock = RecoveryNamespaceLock(tmp_path)
    obstruction = tmp_path / ".recovery.lock"
    obstruction.mkdir()
    with pytest.raises(OSError):
        with lock:
            pytest.fail("opening the lock path should fail")
    obstruction.rmdir()

    entered = threading.Event()
    thread = threading.Thread(target=lambda: (lock.__enter__(), entered.set(), lock.__exit__(None, None, None)))
    thread.start()
    assert entered.wait(2)
    thread.join(2)
    assert not thread.is_alive()

    if os.name == "posix":
        import fcntl

        real_flock = fcntl.flock
        failed = False

        def fail_first_unlock(fd, operation):
            nonlocal failed
            if operation == fcntl.LOCK_UN and not failed:
                failed = True
                raise OSError("injected unlock failure")
            return real_flock(fd, operation)

        monkeypatch.setattr(fcntl, "flock", fail_first_unlock)
        with pytest.raises(OSError, match="injected unlock failure"):
            with lock:
                pass
        entered.clear()
        thread = threading.Thread(target=lambda: (lock.__enter__(), entered.set(), lock.__exit__(None, None, None)))
        thread.start()
        assert entered.wait(2)
        thread.join(2)
        assert not thread.is_alive()


@pytest.mark.skipif(os.name != "posix", reason="POSIX flock process exclusion")
def test_recovery_namespace_lock_excludes_second_process(tmp_path):
    from cairn.dispatcher.runtime.fs import RecoveryNamespaceLock

    context = multiprocessing.get_context("spawn")
    entered = context.Event()
    release = context.Event()
    process = context.Process(
        target=_hold_recovery_namespace_lock,
        args=(str(tmp_path), entered, release),
    )
    with RecoveryNamespaceLock(tmp_path):
        process.start()
        assert not entered.wait(0.25)
    assert entered.wait(2)
    release.set()
    process.join(3)
    assert process.exitcode == 0


def test_oversized_attempt_history_isolated_without_blocking_healthy_archive(tmp_path):
    _record, healthy_archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    linux = kwargs["linux_store"]
    delivery = kwargs["cleanup_delivery_store"]
    bad_id = "22222222-2222-4222-8222-222222222222"
    owner_parts = list(EXECUTE_OWNER_PARTS)
    owner_parts[1], owner_parts[3], owner_parts[5] = (
        "large-project", "large-step", bad_id,
    )
    template = _observation(owner_parts=owner_parts)["attempts"][0]
    attempts = []
    for number in range(1900):
        attempt_id = f"{number:032x}"
        attempts.append(dict(template, attempt_id=attempt_id))
        helper = dict(_helper_record(template["owner_digest"]), attempt_id=attempt_id)
        _write_helper(
            linux.spec(attempt_id, template["owner_digest"], 1), helper,
        )
    observation = {
        "version": 2,
        "attempts": attempts,
        "process_count": len(attempts),
        "confirmed_count": 0,
        "confirmed_empty": False,
        "pipes_drained": True,
        "supervisor_id": None,
    }
    oversized = _archived_execute(observation)
    oversized.update(
        execution_id=bad_id,
        project_id="large-project",
        step_id="large-step",
    )
    oversized_path = healthy_archive.with_name("archived-large-attempt-history.json")
    oversized_path.write_text(json.dumps(oversized), encoding="utf-8")
    oversized_bytes = oversized_path.read_bytes()

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert oversized_path.read_bytes() == oversized_bytes
    isolated = delivery.load(bad_id)
    assert isolated == {
        "version": 1,
        "execution_id": bad_id,
        "status": "needs_attention",
        "reason": "cleanup_delivery_oversized",
    }
    assert delivery._path(bad_id).stat().st_size < 1024
    assert EXECUTION_ID in scan.authorized
    assert delivery.load(EXECUTION_ID)["status"] == "pending"

    client = _RecordingClient()
    assert deliver_cleanup_record(
        client,
        delivery,
        EXECUTION_ID,
        capability=scan.authorized[EXECUTION_ID],
    ) == "delivered"
    assert [event[1].execution_id for event in client.events] == [EXECUTION_ID]


def test_invalid_archive_identity_fences_only_its_execution(tmp_path):
    _record, archive, kwargs, _scan, original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    malformed = json.loads(archive.read_text(encoding="utf-8"))
    malformed["lease_expires_at"] = "not-an-identity-date"
    archive.with_name("archived-malformed-identity.json").write_text(
        json.dumps(malformed), encoding="utf-8",
    )

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert EXECUTION_ID not in scan.authorized
    kept = kwargs["cleanup_delivery_store"].load(EXECUTION_ID)
    assert kept["status"] == "suspended"
    assert kept["cleanup_event_key"] == original["cleanup_event_key"]
    assert kept["cleanup_event"] == original["cleanup_event"]


@pytest.mark.parametrize("execution_id", ["", 7, "not-a-uuid"])
def test_invalid_canonical_execution_is_byte_preservingly_isolated(
    tmp_path, execution_id,
):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    steps = kwargs["step_store"]
    malformed = _archived_execute(_observation())
    malformed.update(
        project_id="isolated-project", step_id="isolated-step",
        execution_id=execution_id, cleanup_observation=None,
    )
    path = steps._path("isolated-project", "isolated-step")
    encoded = json.dumps(malformed).encode("utf-8")
    path.write_bytes(encoded)

    scan = reconcile_current_linux_cleanup(**kwargs)

    fence = steps.load("isolated-project", "isolated-step")
    assert path.exists() and fence is not None and not StepRecoveryStore.eligible(fence)
    assert any(candidate.read_bytes() == encoded for candidate in steps.root.glob("archived-*.json"))
    assert EXECUTION_ID in scan.authorized


def test_windows_v2_canonical_never_consumes_linux_scheduler_budget(tmp_path):
    from conftest import make_config

    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    windows_id = "22222222-2222-4222-8222-222222222222"
    parts = list(EXECUTE_OWNER_PARTS)
    parts[1], parts[3], parts[5] = "windows-project", "windows-step", windows_id
    observation = _observation(owner_parts=parts)
    observation["attempts"][0].update(
        attempt_id="3" * 32,
        state="complete",
        supervisor_id="windows-job-object-v1",
        processes_remaining=0,
        reaped=True,
        evidence_sha256=None,
    )
    observation.update(
        confirmed_count=1, confirmed_empty=True,
        supervisor_id="windows-job-object-v1",
    )
    windows = _archived_execute(observation)
    windows.update(
        project_id="windows-project", step_id="windows-step", execution_id=windows_id,
    )
    payload = cleanup_payload(observation)
    windows.update(
        status="cleanup_event_pending",
        cleanup_payload=payload,
        cleanup_confirmed=False,
        cleanup_post_event_status="done",
        cleanup_event={"runtime_seq": 2, "type": "cleanup_confirmed", "payload": payload},
    )
    kwargs["step_store"].save(windows)

    scan = reconcile_current_linux_cleanup(**kwargs)
    assert windows_id not in scan.canonical_authorized
    assert EXECUTION_ID in scan.authorized

    loop = DispatcherLoop.__new__(DispatcherLoop)
    config = make_config()
    loop.config = config.model_copy(update={"runtime": config.runtime.model_copy(
        update={"max_workers": 1, "max_project_workers": 1},
    )})
    loop.futures = {}
    loop.container_manager = SimpleNamespace(linux_supervisor_store=kwargs["linux_store"])
    loop.step_recovery = kwargs["step_store"]
    loop.decision_recovery = kwargs["decision_store"]
    loop.cleanup_delivery = kwargs["cleanup_delivery_store"]
    loop.client = _RecordingClient()

    assert loop._reconcile_linux_cleanup() is True
    assert [call[1].execution_id for call in loop.client.events] == [EXECUTION_ID]


def test_outbox_create_once_and_digest_cas_keep_key_and_delivery_monotonic(tmp_path):
    _record, _archive, kwargs, _scan, original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    root = kwargs["cleanup_delivery_store"].root
    path = kwargs["cleanup_delivery_store"]._path(EXECUTION_ID)
    path.unlink()
    first = CleanupDeliveryStore(root)
    second = CleanupDeliveryStore(root)
    left = dict(original, cleanup_event_key="left-key")
    right = dict(original, cleanup_event_key="right-key")
    barrier = threading.Barrier(2)
    outcomes = []

    def create(store, value):
        barrier.wait()
        outcomes.append(store.save_if_absent(value))

    threads = [
        threading.Thread(target=create, args=(first, left)),
        threading.Thread(target=create, args=(second, right)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(2)
    assert sorted(outcomes) == [False, True]
    winner, stale_digest = first.load_with_digest(EXECUTION_ID)
    assert winner["cleanup_event_key"] in {"left-key", "right-key"}
    assert stale_digest is not None

    delivered = dict(winner, status="delivered", retry_after=0)
    assert second.save_if_digest(delivered, stale_digest)
    stale = dict(winner, status="pending", cleanup_event_key="stale-key")
    assert not first.save_if_digest(stale, stale_digest)
    kept = first.load(EXECUTION_ID)
    assert kept["status"] == "delivered"
    assert kept["cleanup_event_key"] == winner["cleanup_event_key"]


def test_max_sized_outbox_attention_falls_back_to_bounded_fence(tmp_path):
    _record, archive, kwargs, _scan, original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    delivery = kwargs["cleanup_delivery_store"]
    maximum = 64 * 1024
    enlarged = json.loads(json.dumps(original))
    enlarged["cleanup_event"]["payload"]["note"] = ""
    base = json.dumps(enlarged, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    enlarged["cleanup_event"]["payload"]["note"] = "x" * (maximum - len(base))
    encoded = json.dumps(enlarged, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    assert len(encoded) == maximum
    delivery.save(enlarged)
    canonical_bytes = delivery._path(EXECUTION_ID).read_bytes()
    canonical_digest = hashlib.sha256(canonical_bytes).hexdigest()
    assert canonical_bytes == encoded
    source_before = archive.read_bytes()

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert not scan.authorized
    assert archive.read_bytes() == source_before
    assert delivery.load(EXECUTION_ID) == {
        "version": 1,
        "execution_id": EXECUTION_ID,
        "status": "needs_attention",
        "reason": "cleanup_frozen_authority_changed",
    }
    assert delivery.load_quarantined_bytes(
        EXECUTION_ID, canonical_digest,
    ) == canonical_bytes
    assert not delivery.save_if_digest(enlarged, canonical_digest)
    assert delivery.pending() == []
    assert not reconcile_current_linux_cleanup(**kwargs).authorized
    client = _RecordingClient()
    assert deliver_cleanup_record(client, delivery, EXECUTION_ID) == "needs_attention"
    assert not client.events


@pytest.mark.skipif(os.name != "posix", reason="FIFO replacement race is POSIX-only")
def test_commit_discovery_fifo_replacement_after_bounded_read_never_hangs(
    tmp_path, monkeypatch,
):
    from cairn.dispatcher.runtime import step_recovery

    steps = StepRecoveryStore(tmp_path / "steps")
    eligible = _archived_execute(_observation())
    eligible["status"] = "commit_pending"
    steps.save(eligible)
    path = steps._path("project", "step")
    read = step_recovery.read_bounded_regular_file
    replaced = False

    def replace_after_read(candidate, *, minimum, maximum):
        nonlocal replaced
        encoded = read(candidate, minimum=minimum, maximum=maximum)
        if candidate == path and not replaced:
            replaced = True
            candidate.unlink()
            os.mkfifo(candidate)
        return encoded

    monkeypatch.setattr(step_recovery, "read_bounded_regular_file", replace_after_read)
    try:
        started = time.monotonic()
        assert steps.commit_pending_for_project("project") == []
        assert time.monotonic() - started < 1
    finally:
        path.unlink()


def test_lone_surrogate_proof_import_fences_one_execution_and_preserves_bytes(tmp_path):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    steps = kwargs["step_store"]
    linux = kwargs["linux_store"]
    bad_id = "22222222-2222-4222-8222-222222222222"
    parts = list(EXECUTE_OWNER_PARTS)
    parts[1], parts[3], parts[5] = "bad-project", "bad-step", bad_id
    observation = _observation(owner_parts=parts)
    observation["attempts"][0]["attempt_id"] = "3" * 32
    owner = observation["attempts"][0]["owner_digest"]
    _write_helper(
        linux.spec("3" * 32, owner, 1),
        dict(_helper_record(owner), attempt_id="3" * 32),
    )
    malformed = _archived_execute(observation)
    malformed.update(
        project_id="bad-project", step_id="bad-step", execution_id=bad_id,
        graph_yaml="escaped-\ud800",
    )
    path = steps._path("bad-project", "bad-step")
    encoded = json.dumps(dict(malformed, version=1)).encode("utf-8")
    path.write_bytes(encoded)

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert path.read_bytes() == encoded
    assert bad_id in scan.canonical_conflicts
    assert kwargs["cleanup_delivery_store"].load(bad_id)["reason"] == \
        "cleanup_proof_import_unserializable"
    assert EXECUTION_ID in scan.authorized


def test_proof_import_oserror_aborts_scan_without_unrelated_grant(
    tmp_path, monkeypatch,
):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    steps = kwargs["step_store"]
    linux = kwargs["linux_store"]
    bad_id = "22222222-2222-4222-8222-222222222222"
    parts = list(EXECUTE_OWNER_PARTS)
    parts[1], parts[3], parts[5] = "bad-project", "bad-step", bad_id
    observation = _observation(owner_parts=parts)
    observation["attempts"][0]["attempt_id"] = "3" * 32
    owner = observation["attempts"][0]["owner_digest"]
    _write_helper(
        linux.spec("3" * 32, owner, 1),
        dict(_helper_record(owner), attempt_id="3" * 32),
    )
    importing = _archived_execute(observation)
    importing.update(
        project_id="bad-project", step_id="bad-step", execution_id=bad_id,
    )
    steps.save(importing)
    original_save = steps.save_if_digest

    def fail_import(value, digest):
        if value.get("execution_id") == bad_id:
            raise OSError("proof import durability failed")
        return original_save(value, digest)

    monkeypatch.setattr(steps, "save_if_digest", fail_import)
    scan = None
    with pytest.raises(OSError, match="proof import durability failed"):
        scan = reconcile_current_linux_cleanup(**kwargs)

    assert scan is None
    assert steps.load("bad-project", "bad-step")["cleanup_observation"][
        "attempts"
    ][0]["state"] == "pending"
    client = _RecordingClient()
    assert deliver_cleanup_record(
        client, kwargs["cleanup_delivery_store"], EXECUTION_ID,
    ) == "ineligible"
    assert not client.events


def _add_complete_archive(
    kwargs, *, execution_id: str, project_id: str, step_id: str,
    attempt_id: str, tag: str,
):
    parts = list(EXECUTE_OWNER_PARTS)
    parts[1], parts[3], parts[5] = project_id, step_id, execution_id
    observation = _observation(owner_parts=parts)
    observation["attempts"][0]["attempt_id"] = attempt_id
    owner = observation["attempts"][0]["owner_digest"]
    _write_helper(
        kwargs["linux_store"].spec(attempt_id, owner, 1),
        dict(_helper_record(owner), attempt_id=attempt_id),
    )
    record = _archived_execute(observation)
    record.update(
        execution_id=execution_id, project_id=project_id, step_id=step_id,
    )
    path = kwargs["step_store"].root / f"archived-{tag}.json"
    path.write_text(json.dumps(record), encoding="utf-8")
    return path, record


def test_invalid_top_level_id_fences_owner_uuid_without_blocking_unrelated(tmp_path):
    _record, archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    unrelated_id = "33333333-3333-4333-8333-333333333333"
    _add_complete_archive(
        kwargs,
        execution_id=unrelated_id,
        project_id="unrelated-project",
        step_id="unrelated-step",
        attempt_id="3" * 32,
        tag="unrelated-owner-fence",
    )
    malformed = json.loads(archive.read_text(encoding="utf-8"))
    malformed["execution_id"] = "not-a-uuid"
    malformed_path = archive.with_name("archived-hidden-owner.json")
    malformed_bytes = json.dumps(malformed).encode("utf-8")
    malformed_path.write_bytes(malformed_bytes)

    first = reconcile_current_linux_cleanup(**kwargs)
    second = reconcile_current_linux_cleanup(**kwargs)

    assert malformed_path.read_bytes() == malformed_bytes
    assert EXECUTION_ID not in first.authorized
    assert EXECUTION_ID not in second.authorized
    assert unrelated_id in second.authorized


@pytest.mark.parametrize("owner_corruption", ["unrecognized", "digest-invalid"])
def test_unclassifiable_owner_cleanup_evidence_cannot_forge_uuid_fence(
    tmp_path, owner_corruption,
):
    _record, archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    malformed = json.loads(archive.read_text(encoding="utf-8"))
    malformed["execution_id"] = ""
    attempt = malformed["cleanup_observation"]["attempts"][0]
    if owner_corruption == "unrecognized":
        attempt["owner_parts"] = ["unknown-owner-shape", EXECUTION_ID]
        attempt["owner_digest"] = str(cleanup_owner_digest(*attempt["owner_parts"]))
    else:
        attempt["owner_digest"] = "0" * 64
    malformed_path = archive.with_name("archived-unclassifiable-owner.json")
    malformed_bytes = json.dumps(malformed).encode("utf-8")
    malformed_path.write_bytes(malformed_bytes)

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert EXECUTION_ID in scan.authorized
    assert not scan.canonical_authorized
    assert malformed_path.read_bytes() == malformed_bytes


def test_owner_tuple_without_standalone_v2_attempt_cannot_forge_fence(tmp_path):
    _record, archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    malformed = json.loads(archive.read_text(encoding="utf-8"))
    malformed["execution_id"] = ""
    owner = malformed["cleanup_observation"]["attempts"][0]
    malformed["cleanup_observation"]["attempts"] = [{
        "owner_parts": owner["owner_parts"],
        "owner_digest": owner["owner_digest"],
    }]
    malformed_path = archive.with_name("archived-owner-tuple-only.json")
    malformed_path.write_text(json.dumps(malformed), encoding="utf-8")

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert EXECUTION_ID in scan.authorized
    assert malformed_path.exists()


def test_valid_top_level_uuid_and_other_owner_uuid_fence_both(tmp_path):
    _record, archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    top_level_id = "22222222-2222-4222-8222-222222222222"
    unrelated_id = "33333333-3333-4333-8333-333333333333"
    _add_complete_archive(
        kwargs,
        execution_id=unrelated_id,
        project_id="unrelated-project",
        step_id="unrelated-step",
        attempt_id="4" * 32,
        tag="unrelated-mismatched-owner",
    )
    mismatched = json.loads(archive.read_text(encoding="utf-8"))
    mismatched.update(
        execution_id=top_level_id,
        project_id="mismatched-project",
        step_id="mismatched-step",
    )
    hidden = dict(
        mismatched["cleanup_observation"]["attempts"][0],
        attempt_id="5" * 32,
    )
    mismatched["cleanup_observation"]["attempts"].append(hidden)
    # Reject this source before owner binding/cached-payload checks. Both
    # digest-valid owner entries must nevertheless fence their UUID.
    mismatched["cleanup_observation"]["process_count"] = 1
    mismatch_path = archive.with_name("archived-top-x-owner-y.json")
    mismatch_bytes = json.dumps(mismatched).encode("utf-8")
    mismatch_path.write_bytes(mismatch_bytes)

    reconcile_current_linux_cleanup(**kwargs)
    scan = reconcile_current_linux_cleanup(**kwargs)

    assert mismatch_path.read_bytes() == mismatch_bytes
    assert top_level_id not in scan.authorized
    assert EXECUTION_ID not in scan.authorized
    assert unrelated_id in scan.authorized


def test_missing_canonical_execution_makes_first_inventory_incomplete(tmp_path):
    _record, _archive, kwargs, _scan, original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    malformed = _archived_execute(_observation())
    malformed.update(project_id="unknown-project", step_id="unknown-step")
    malformed.pop("execution_id")
    path = kwargs["step_store"]._path("unknown-project", "unknown-step")
    exact = json.dumps(malformed).encode("utf-8")
    path.write_bytes(exact)

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert not scan.authorized and not scan.canonical_authorized
    assert any(
        candidate.read_bytes() == exact
        for candidate in kwargs["step_store"].root.glob("archived-*.json")
    )
    assert kwargs["cleanup_delivery_store"].load(EXECUTION_ID)["status"] == "suspended"
    assert kwargs["cleanup_delivery_store"].load(EXECUTION_ID)["cleanup_event_key"] == \
        original["cleanup_event_key"]


@pytest.mark.parametrize("kind", ["execute", "decide"])
def test_isolated_malformed_identity_leaves_durable_nonrolling_admission_fence(
    tmp_path, kind,
):
    steps, decisions, linux, delivery = _stores(tmp_path)
    if kind == "execute":
        malformed = _archived_execute(_observation())
        malformed.update(
            project_id="isolated-project", step_id="isolated-step",
            execution_id="", cleanup_observation=None,
        )
        malformed.pop("instance")
        store = steps
        path = steps._path("isolated-project", "isolated-step")
    else:
        malformed = _decision_record()
        malformed.update(project_id="isolated-project", execution_id="")
        malformed.pop("project_instance")
        malformed.pop("cleanup_observation")
        store = decisions
        path = decisions._path("isolated-project")
    exact = json.dumps(malformed).encode("utf-8")
    path.write_bytes(exact)

    reconcile_current_linux_cleanup(
        step_store=steps, decision_store=decisions, linux_store=linux,
        cleanup_delivery_store=delivery,
    )
    fence = store.load(*(("isolated-project", "isolated-step") if kind == "execute" else ("isolated-project",)))
    assert fence is not None and fence["reason"] == "checkpoint_identity_isolated"
    if kind == "execute":
        projected = steps.for_step(
            SimpleNamespace(project=SimpleNamespace(
                id="isolated-project", created_at="live-project-instance",
            )),
            SimpleNamespace(id="isolated-step", created_at="live-step-instance"),
        )
    else:
        projected = decisions.for_project(SimpleNamespace(
            id="isolated-project", created_at="live-project-instance",
        ))
    assert projected is not None
    assert path.exists() and projected["reason"] == "checkpoint_identity_isolated"
    assert any(candidate.read_bytes() == exact for candidate in store.root.glob("archived-*.json"))


@pytest.mark.parametrize("kind", ["execute", "decide"])
def test_isolation_publication_failure_keeps_exact_canonical_blocking_bytes(
    tmp_path, monkeypatch, kind,
):
    steps, decisions, linux, delivery = _stores(tmp_path)
    if kind == "execute":
        malformed = _archived_execute(_observation())
        malformed.update(execution_id="", cleanup_observation=None)
        store = steps
        path = steps._path("project", "step")
    else:
        malformed = _decision_record()
        malformed.update(execution_id="")
        malformed.pop("cleanup_observation")
        store = decisions
        path = decisions._path("project")
    exact = json.dumps(malformed).encode("utf-8")
    path.write_bytes(exact)

    monkeypatch.setattr(
        store, "_save_locked",
        lambda _value: (_ for _ in ()).throw(OSError("sentinel durability failed")),
    )
    with pytest.raises(OSError, match="sentinel durability failed"):
        reconcile_current_linux_cleanup(
            step_store=steps, decision_store=decisions, linux_store=linux,
            cleanup_delivery_store=delivery,
        )

    assert path.read_bytes() == exact
    assert any(candidate.read_bytes() == exact for candidate in store.root.glob("archived-*.json"))


def test_canonical_grant_rejects_published_outbox_quarantine(tmp_path, monkeypatch):
    record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    store, key = _canonical_journal("execute", kwargs)
    store.save(record)
    scan = reconcile_current_linux_cleanup(**kwargs)
    for _ in range(3):
        if EXECUTION_ID in scan.canonical_authorized:
            break
        scan = reconcile_current_linux_cleanup(**kwargs)
    grant = scan.canonical_authorized[EXECUTION_ID]
    linux = kwargs["linux_store"]
    delivery = kwargs["cleanup_delivery_store"]
    frozen_event = store.load(*key)["cleanup_event"]
    _loaded, digest = delivery.load_with_digest(EXECUTION_ID)
    assert digest is not None

    def fail_replace(_value):
        raise OSError("crash after quarantine publication")

    monkeypatch.setattr(delivery, "_save_locked", fail_replace)
    with pytest.raises(OSError, match="crash after quarantine publication"):
        delivery.attention_if_digest(EXECUTION_ID, "fenced", digest)
    assert delivery.load(EXECUTION_ID)["reason"] == "cleanup_delivery_quarantined"

    client = _RecordingClient()
    assert run_runtime_event_task(
        client, "project", "step", store, linux_store=linux,
        cleanup_grant=grant,
    ) == "pending"
    assert not client.events
    assert store.load(*key)["cleanup_event"] == frozen_event


def test_canonical_grant_rejects_published_outbox_suspension(tmp_path):
    record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    store, key = _canonical_journal("execute", kwargs)
    store.save(record)
    scan = reconcile_current_linux_cleanup(**kwargs)
    for _ in range(3):
        if EXECUTION_ID in scan.canonical_authorized:
            break
        scan = reconcile_current_linux_cleanup(**kwargs)
    grant = scan.canonical_authorized[EXECUTION_ID]
    frozen_event = store.load(*key)["cleanup_event"]
    delivery = kwargs["cleanup_delivery_store"]
    _loaded, digest = delivery.load_with_digest(EXECUTION_ID)
    assert digest is not None
    prior_revision = delivery.authority_revision(EXECUTION_ID)
    assert prior_revision is not None

    assert delivery.suspend_if_digest(EXECUTION_ID, digest)
    assert delivery.load(EXECUTION_ID)["status"] == "suspended"
    assert delivery.authority_revision(EXECUTION_ID) > prior_revision

    client = _RecordingClient()
    assert run_runtime_event_task(
        client, "project", "step", store, linux_store=kwargs["linux_store"],
        cleanup_grant=grant,
    ) == "pending"
    assert not client.events
    assert store.load(*key)["cleanup_event"] == frozen_event


def test_exact_max_outbox_incomplete_inventory_suspends_and_reactivates(
    tmp_path, monkeypatch,
):
    from cairn.dispatcher.runtime import cleanup_delivery

    _record, archive, kwargs, initial_scan, original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    delivery = kwargs["cleanup_delivery_store"]
    path = delivery._path(EXECUTION_ID)
    exact = path.read_bytes()
    digest = hashlib.sha256(exact).hexdigest()
    monkeypatch.setattr(cleanup_delivery, "_MAX_DELIVERY_BYTES", len(exact))
    archive_bytes = archive.read_bytes()
    archive.write_text("{")

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert not scan.authorized and path.read_bytes() == exact
    assert delivery.load_suspended_bytes(EXECUTION_ID, digest) == exact
    assert delivery.load(EXECUTION_ID)["status"] == "suspended"
    assert delivery.load(EXECUTION_ID)["retry_after"] == original["retry_after"]
    assert delivery.pending() == []

    suspended_revision = delivery.authority_revision(EXECUTION_ID)
    assert suspended_revision is not None
    archive.write_bytes(archive_bytes)
    assert not reconcile_current_linux_cleanup(**kwargs).authorized
    reactivated = delivery.load(EXECUTION_ID)
    assert reactivated["status"] == "pending"
    assert reactivated["retry_after"] == original["retry_after"]
    assert delivery.authority_revision(EXECUTION_ID) > suspended_revision
    assert delivery.load_suspended_bytes(EXECUTION_ID, digest) is None

    # Authority retained before suspension cannot revive after marker removal,
    # even though canonical outbox bytes and the frozen request are unchanged.
    client = _RecordingClient()
    assert deliver_cleanup_record(
        client, delivery, EXECUTION_ID,
        capability=initial_scan.authorized[EXECUTION_ID],
    ) == "suspended"
    assert not client.events
    assert EXECUTION_ID in reconcile_current_linux_cleanup(**kwargs).authorized


def test_lone_surrogate_isolation_remains_safe_on_later_scans(tmp_path):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    steps = kwargs["step_store"]
    linux = kwargs["linux_store"]
    bad_id = "22222222-2222-4222-8222-222222222222"
    parts = list(EXECUTE_OWNER_PARTS)
    parts[1], parts[3], parts[5] = "bad-project", "bad-step", bad_id
    observation = _observation(owner_parts=parts)
    observation["attempts"][0]["attempt_id"] = "3" * 32
    owner = observation["attempts"][0]["owner_digest"]
    _write_helper(
        linux.spec("3" * 32, owner, 1),
        dict(_helper_record(owner), attempt_id="3" * 32),
    )
    malformed = _archived_execute(observation)
    malformed.update(
        project_id="bad-project", step_id="bad-step", execution_id=bad_id,
        graph_yaml="escaped-\ud800",
    )
    path = steps._path("bad-project", "bad-step")
    exact = json.dumps(dict(malformed, version=1)).encode()
    path.write_bytes(exact)

    scan = reconcile_current_linux_cleanup(**kwargs)
    assert bad_id in scan.canonical_conflicts
    companion = _archived_execute(observation)
    companion.update(
        execution_id="33333333-3333-4333-8333-333333333333",
        project_id="companion-project", step_id="companion-step",
    )
    companion["cleanup_observation"]["process_count"] = 2
    (steps.root / "archived-surrogate-companion.json").write_text(
        json.dumps(companion), encoding="utf-8",
    )
    for _ in range(2):
        scan = reconcile_current_linux_cleanup(**kwargs)
        assert bad_id in scan.canonical_conflicts
        assert bad_id in scan.canonical_preserved
        assert path.read_bytes() == exact
    assert kwargs["cleanup_delivery_store"].load(bad_id)["reason"] == \
        "cleanup_proof_import_unserializable"


def test_first_scan_surrogate_with_foreign_owner_companion_is_execution_local(tmp_path):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    steps = kwargs["step_store"]
    linux = kwargs["linux_store"]
    bad_id = "22222222-2222-4222-8222-222222222222"
    parts = list(EXECUTE_OWNER_PARTS)
    parts[1], parts[3], parts[5] = "bad-project", "bad-step", bad_id
    observation = _observation(owner_parts=parts)
    observation["attempts"][0]["attempt_id"] = "3" * 32
    owner = observation["attempts"][0]["owner_digest"]
    _write_helper(
        linux.spec("3" * 32, owner, 1),
        dict(_helper_record(owner), attempt_id="3" * 32),
    )
    malformed = _archived_execute(observation)
    malformed.update(
        project_id="bad-project", step_id="bad-step", execution_id=bad_id,
        graph_yaml="escaped-\ud800",
    )
    path = steps._path("bad-project", "bad-step")
    exact = json.dumps(dict(malformed, version=1)).encode()
    path.write_bytes(exact)

    companion = _archived_execute(observation)
    companion.update(
        execution_id="33333333-3333-4333-8333-333333333333",
        project_id="companion-project", step_id="companion-step",
    )
    (steps.root / "archived-foreign-owner.json").write_text(
        json.dumps(companion), encoding="utf-8",
    )

    scan = reconcile_current_linux_cleanup(**kwargs)

    assert path.read_bytes() == exact
    assert bad_id in scan.canonical_conflicts
    assert bad_id in scan.canonical_preserved
    assert bad_id not in scan.canonical_authorized
    assert EXECUTION_ID in scan.authorized
    assert kwargs["cleanup_delivery_store"].load(bad_id)["reason"] == \
        "cleanup_proof_import_unserializable"


@pytest.mark.skipif(os.name != "posix", reason="FIFO CAS race is POSIX-only")
@pytest.mark.parametrize("kind", ["execute", "decide"])
def test_checkpoint_digest_cas_fifo_swap_never_hangs(tmp_path, kind):
    steps, decisions, _linux, _delivery = _stores(tmp_path)
    if kind == "execute":
        store = steps
        value = _archived_execute(_observation())
        store.save(value)
        path = store._path("project", "step")
    else:
        store = decisions
        value = _decision_record()
        store.save(value)
        path = store._path("project")
    exact = path.read_bytes()
    digest = hashlib.sha256(exact).hexdigest()
    path.unlink()
    os.mkfifo(path)
    context = multiprocessing.get_context("spawn")
    output = context.Queue()
    process = context.Process(
        target=_fifo_recovery_operation,
        args=(str(store.root), kind, "cas", value, digest, output),
    )
    try:
        process.start()
        process.join(2)
        if process.is_alive():
            process.terminate()
            process.join(2)
            pytest.fail("checkpoint digest CAS blocked on a FIFO")
        assert process.exitcode == 0
        assert output.get(timeout=1) is False
    finally:
        path.unlink()


@pytest.mark.skipif(os.name != "posix", reason="FIFO load race is POSIX-only")
def test_decision_load_fifo_swap_never_hangs(tmp_path):
    decisions = DecisionRecoveryStore(tmp_path / "decisions")
    value = _decision_record()
    decisions.save(value)
    path = decisions._path("project")
    path.unlink()
    os.mkfifo(path)
    context = multiprocessing.get_context("spawn")
    output = context.Queue()
    process = context.Process(
        target=_fifo_recovery_operation,
        args=(str(decisions.root), "decide", "load", value, None, output),
    )
    try:
        process.start()
        process.join(2)
        if process.is_alive():
            process.terminate()
            process.join(2)
            pytest.fail("Decision load blocked on a FIFO")
        assert process.exitcode == 0
        assert output.get(timeout=1)["reason"] == "checkpoint_unreadable"
    finally:
        path.unlink()


@pytest.mark.parametrize("encoding", ["utf-8-sig", "utf-16", "utf-32"])
def test_bounded_decision_load_remains_strict_utf8_only(tmp_path, encoding):
    decisions = DecisionRecoveryStore(tmp_path / "decisions")
    record = _decision_record()
    decisions.save(record)
    decisions._path("project").write_bytes(
        json.dumps(record, ensure_ascii=False).encode(encoding),
    )

    loaded = decisions.load("project")

    assert loaded["status"] == "needs_attention"
    assert loaded["reason"] == "checkpoint_unreadable"


def test_post_arbitration_conflict_cas_preserves_newer_checkpoint(
    tmp_path, monkeypatch,
):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    steps = kwargs["step_store"]
    canonical = _archived_execute(_observation())
    steps.save(canonical)
    conflict = _archived_execute(_observation())
    conflict["cleanup_event_key"] = "conflicting-cleanup-key"
    (steps.root / "archived-conflict.json").write_text(
        json.dumps(conflict), encoding="utf-8",
    )
    second_store = StepRecoveryStore(steps.root)
    real_cas = steps.save_if_digest
    replacement = dict(canonical, retry_after=9876)
    raced = False

    def replace_before_conflict_cas(value, digest):
        nonlocal raced
        if value.get("cleanup_delivery_blocked") is True and not raced:
            raced = True
            second_store.save(replacement)
        return real_cas(value, digest)

    monkeypatch.setattr(steps, "save_if_digest", replace_before_conflict_cas)
    reconcile_current_linux_cleanup(**kwargs)

    assert raced
    assert steps.load("project", "step") == dict(replacement, version=1)


def test_invalid_canonical_checkpoint_publication_oserror_aborts_scan(
    tmp_path, monkeypatch,
):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    steps = kwargs["step_store"]
    bad_id = "22222222-2222-4222-8222-222222222222"
    bad = _archived_execute(_observation())
    bad.update(
        execution_id=bad_id, project_id="bad-project", step_id="bad-step",
        lease_expires_at="invalid", cleanup_delivery_blocked=True,
    )
    steps.save(bad)
    real_save = steps.save_if_digest

    def fail_bad(value, digest):
        if value.get("execution_id") == bad_id:
            raise OSError("invalid canonical publication failed")
        return real_save(value, digest)

    monkeypatch.setattr(steps, "save_if_digest", fail_bad)
    with pytest.raises(OSError, match="invalid canonical publication failed"):
        reconcile_current_linux_cleanup(**kwargs)


def test_later_durable_outbox_failure_aborts_scan_and_discards_earlier_grant(
    tmp_path, monkeypatch,
):
    _record, _archive, kwargs, _scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    second_id = "22222222-2222-4222-8222-222222222222"
    _add_complete_archive(
        kwargs, execution_id=second_id, project_id="z-project", step_id="z-step",
        attempt_id="3" * 32, tag="z-late-durability-failure",
    )
    reconcile_current_linux_cleanup(**kwargs)
    delivery = kwargs["cleanup_delivery_store"]
    real_load = delivery.load_with_digest

    def fail_second(execution_id, *, require_durable=False):
        if execution_id == second_id and require_durable:
            raise OSError("late outbox durability failure")
        return real_load(execution_id, require_durable=require_durable)

    monkeypatch.setattr(delivery, "load_with_digest", fail_second)
    with pytest.raises(OSError, match="late outbox durability failure"):
        reconcile_current_linux_cleanup(**kwargs)


@pytest.mark.parametrize("kind", ["execute", "decide"])
def test_canonical_post_and_response_cas_share_writer_boundary(
    tmp_path, monkeypatch, kind,
):
    record, store, key, linux, _delivery, grant = _seed_canonical_grant(
        tmp_path, kind,
    )
    writer_started = threading.Event()
    writer_finished = threading.Event()
    cas_entered = threading.Event()
    writer = None

    def write_newer():
        newer = store.load(*key)
        newer["retry_after" if kind == "execute" else "cleanup_retry_after"] = 77
        writer_started.set()
        store.save(newer)
        writer_finished.set()

    class Client(_RecordingClient):
        def record_runtime_event(self, *args, **kwargs):
            nonlocal writer
            writer = threading.Thread(target=write_newer, daemon=True)
            writer.start()
            assert writer_started.wait(2)
            time.sleep(0.05)
            assert not writer_finished.is_set()
            return super().record_runtime_event(*args, **kwargs)

    real_cas = store.save_if_digest

    def observe_response_cas(value, digest):
        cas_entered.set()
        assert not writer_finished.is_set()
        return real_cas(value, digest)

    monkeypatch.setattr(store, "save_if_digest", observe_response_cas)
    client = Client()
    if kind == "execute":
        assert run_runtime_event_task(
            client, "project", "step", store,
            linux_store=linux, cleanup_grant=grant,
        ) == "delivered"
    else:
        assert run_decision_receipt_recovery(
            client, store, store.load(*key), linux_store=linux,
            cleanup_grant=grant,
        ) == "continue"
    assert cas_entered.is_set() and writer_finished.wait(2)
    assert writer is not None
    writer.join(2)
    assert not writer.is_alive()
    assert store.load(*key)[
        "retry_after" if kind == "execute" else "cleanup_retry_after"
    ] == 77


def test_archive_final_inventory_check_and_post_share_namespace_boundary(
    tmp_path, monkeypatch,
):
    _record, archive, kwargs, scan, _original = _seed_archive_delivery(
        tmp_path, "execute",
    )
    capability = scan.authorized[EXECUTION_ID]
    linux = kwargs["linux_store"]
    real_load = linux.load_complete
    writer_started = threading.Event()
    writer_finished = threading.Event()
    launched = False

    def write_late():
        with kwargs["step_store"]._lock, kwargs["step_store"]._namespace_lock:
            archive.with_name("archived-late.json").write_text(
                json.dumps(_archived_execute(_observation())), encoding="utf-8",
            )
        writer_finished.set()

    def race(*args, **kw):
        nonlocal launched
        result = real_load(*args, **kw)
        if not launched:
            launched = True
            writer_started.set()
            threading.Thread(target=write_late, daemon=True).start()
            time.sleep(0.05)
            assert not writer_finished.is_set()
        return result

    monkeypatch.setattr(linux, "load_complete", race)
    client = _RecordingClient()
    assert deliver_cleanup_record(
        client, kwargs["cleanup_delivery_store"], EXECUTION_ID,
        capability=capability,
    ) == "delivered"
    assert writer_started.is_set()
    assert writer_finished.wait(2)
    assert len(client.events) == 1
