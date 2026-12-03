from __future__ import annotations

import hashlib
import json
import sys

import pytest

from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.runtime_terminal import cleanup_payload
from cairn.dispatcher.runtime.step_recovery import worker_identity
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from conftest import make_config, make_project


def _owned_windows_job_observation():
    return {
        "supervisor_id": "windows-job-object-v1",
        "process_count": 1,
        "confirmed_count": 1,
        "confirmed_empty": True,
        "pipes_drained": True,
    }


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
    # Most schema tests below exercise recovery compatibility for existing v1 files.
    record["version"] = 1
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


def test_decision_instance_rollover_cas_miss_preserves_isolation_sentinel(
    tmp_path, monkeypatch,
) -> None:
    from cairn.dispatcher.runtime.cleanup_recovery import _canonical_admission_fence

    store = DecisionRecoveryStore(tmp_path / "decisions")
    old = make_project()
    record, _identity, _content = _record(store, old)
    store.save(record)
    replacement = _canonical_admission_fence(record, "decide")
    new = old.model_copy(deep=True)
    new.project.created_at = "2027-01-01T00:00:00Z"
    real_load = store.load_with_digest
    calls = 0

    def publish_sentinel_after_validated_read(project_id):
        nonlocal calls
        calls += 1
        loaded = real_load(project_id)
        if calls == 1:
            store.save(replacement)
        return loaded

    monkeypatch.setattr(store, "load_with_digest", publish_sentinel_after_validated_read)
    projected = store.for_project(new)

    assert projected == replacement
    assert store.load(old.project.id) == replacement
    assert not list(store.root.glob("archived-*.json"))


def test_decision_cleanup_pending_event_is_durable_and_strict(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, identity, content = _record(store, project)
    observation = _owned_windows_job_observation()
    cleanup = cleanup_payload(observation)
    record.update(
        status="cleanup_event_pending",
        cleanup_observation=observation,
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=content.decode(),
        cleanup_payload=cleanup,
        cleanup_event_key="stable-cleanup-key",
        cleanup_confirmed=False,
        cleanup_event={
            "runtime_seq": 1,
            "type": "cleanup_confirmed",
            "payload": cleanup,
        },
        cleanup_post_event_status="done",
        cleanup_retry_after=0,
    )

    store.save(record)
    loaded = store.load(project.project.id)

    assert loaded is not None
    assert loaded["status"] == "cleanup_event_pending"
    assert loaded["cleanup_event_key"] == "stable-cleanup-key"
    assert loaded["cleanup_event"]["payload"] == cleanup


@pytest.mark.parametrize("race", ["current", "stale", "unreadable"])
def test_decision_recovery_save_if_digest_is_atomic_and_preserves_races(tmp_path, race) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    store.save(record)
    path = store._path(project.project.id)
    expected = hashlib.sha256(path.read_bytes()).hexdigest()
    updated = dict(record, retry_after=9)

    if race == "stale":
        replacement = dict(record, retry_after=7)
        store.save(replacement)
        before = path.read_bytes()
        assert store.save_if_digest(updated, expected) is False
        assert path.read_bytes() == before
    elif race == "unreadable":
        path.write_text("{broken", encoding="utf-8")
        before = path.read_bytes()
        assert store.save_if_digest(updated, expected) is False
        assert path.read_bytes() == before
    else:
        assert store.save_if_digest(updated, expected) is True
        assert store.load(project.project.id)["retry_after"] == 9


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


def test_decision_recovery_rejects_duplicate_json_members_without_rewriting(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    store.save(record)
    path = store._path(project.project.id)
    ambiguous = path.read_text(encoding="utf-8").replace(
        '"project_id"', '"project_id":"other","project_id"', 1,
    )
    path.write_text(ambiguous, encoding="utf-8")
    before = path.read_bytes()

    loaded = store.load(project.project.id)

    assert loaded["reason"] == "checkpoint_unreadable"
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


@pytest.mark.parametrize("failure", ["null", "digest", "instance"])
def test_legacy_snapshot_pending_invalid_checkpoint_fails_closed_unchanged(
    tmp_path, failure,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, identity, content = _record(store, project)
    record.update(
        status="snapshot_pending",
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
    if failure == "null":
        record["snapshot_json"] = None
    elif failure == "digest":
        record["snapshot_json"] += " "
    else:
        record["project_instance"] = ["2027-01-01T00:00:00Z"]
    path = store._path(project.project.id)
    path.write_text(json.dumps(record, separators=(",", ":")), encoding="utf-8")
    before = path.read_bytes()

    loaded = store.load(project.project.id)

    assert loaded == {
        "version": 1,
        "project_id": project.project.id,
        "status": "needs_attention",
        "reason": "checkpoint_unreadable",
    }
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
        plan_delta=_plan_delta(identity),
    )
    store.save(record)
    invalid = json.loads(json.dumps(record))
    invalid["plan_delta"]["basis"]["planning_revision"] += 1
    path = store._path(project.project.id)
    path.write_text(json.dumps(invalid, separators=(",", ":")), encoding="utf-8")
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
    record, identity, _content = _record(store, project)
    store.save(record)
    invalid = {**record, "plan_delta": _plan_delta(identity)}

    with pytest.raises(ValueError):
        store.save(invalid)


_CONTEXT_POLICY = "rabbit:decision-context:full-v1"
_CONTEXT_SHA256 = "a" * 64


class _StringSubclass(str):
    pass


class _EncodeHostileString(str):
    def encode(self, *_args, **_kwargs):
        raise AssertionError("str subclass encode must not run")


class _ComparisonHostileString(str):
    def __eq__(self, _other):
        raise AssertionError("str subclass comparison must not run")

    def __ne__(self, _other):
        raise AssertionError("str subclass comparison must not run")


class _IterationHostileString(str):
    def __iter__(self):
        raise AssertionError("str subclass iteration must not run")


class _IdentityHostileString(str):
    def __bool__(self):
        raise AssertionError("str subclass truth testing must not run")

    def __eq__(self, _other):
        raise AssertionError("str subclass comparison must not run")

    def __ne__(self, _other):
        raise AssertionError("str subclass comparison must not run")

    def encode(self, *_args, **_kwargs):
        raise AssertionError("str subclass encoding must not run")


class _DivergentProjectInstanceList(list):
    def __iter__(self):
        return iter(("different-project-instance",))


class _HostileVersionKey(str):
    __hash__ = str.__hash__

    def __eq__(self, other):
        return str.__eq__(self, other)


class _HookCountingKey(str):
    hook_calls = 0

    def __hash__(self):
        type(self).hook_calls += 1
        return str.__hash__(self)

    def __eq__(self, other):
        type(self).hook_calls += 1
        return str.__eq__(self, other)


class _ClassPropertyHostileKey:
    hook_calls = 0

    @property
    def __class__(self):
        _ClassPropertyHostileKey.hook_calls += 1
        return str


class _ScalarSpoofingType(type):
    def __hash__(cls):
        return hash(str)

    def __eq__(cls, other):
        return other is str


class _ScalarSpoofingList(list, metaclass=_ScalarSpoofingType):
    def __init__(self, value, divergent):
        super().__init__(value)
        self.divergent = divergent

    def __iter__(self):
        return iter((self.divergent,))


class _HostileDict(dict):
    def get(self, *_args, **_kwargs):
        raise AssertionError("dict subclass get must not run")

    def items(self):
        raise AssertionError("dict subclass items must not run")

    def keys(self):
        raise AssertionError("dict subclass keys must not run")

    def __iter__(self):
        raise AssertionError("dict subclass iteration must not run")

    def __getitem__(self, _key):
        raise AssertionError("dict subclass item access must not run")


class _UnpackVersionSwitchingDict(dict):
    def __iter__(self):
        return dict.__iter__(self)

    def __getitem__(self, key):
        if key == "version":
            return 2
        if key == "status":
            return "claim_pending"
        return dict.__getitem__(self, key)


class _HostileList(list):
    def __iter__(self):
        raise AssertionError("list subclass iteration must not run")

    def __len__(self):
        raise AssertionError("list subclass length must not run")

    def __getitem__(self, _key):
        raise AssertionError("list subclass item access must not run")


class _HostileInt(int):
    def __eq__(self, _other):
        raise AssertionError("int subclass comparison must not run")

    def __lt__(self, _other):
        raise AssertionError("int subclass comparison must not run")


class _HostileFloat(float):
    def __eq__(self, _other):
        raise AssertionError("float subclass comparison must not run")

    def __lt__(self, _other):
        raise AssertionError("float subclass comparison must not run")


_IDENTITY_STRING_FIELDS = (
    "project_id",
    "project_instance",
    "execution_id",
    "lease_expires_at",
    "snapshot_sha256",
)


def _plan_delta(identity: DecisionIdentity) -> dict:
    return {
        "basis": identity.basis(),
        "no_op": {
            "kind": "terminal_limitation",
            "code": "blocked",
            "description": "bounded",
        },
    }


def test_post_replace_sync_failure_is_not_a_confirmed_trace_seal(
    tmp_path,
    monkeypatch,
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
    store.save(record)
    assert not store.confirmed_non_runnable(project.project.id, identity)

    record.update(status="commit_pending", plan_delta=_plan_delta(identity))
    with monkeypatch.context() as context:
        context.setattr(
            store,
            "_fsync_directory",
            lambda: (_ for _ in ()).throw(OSError("directory sync failed")),
        )
        with pytest.raises(OSError, match="directory sync failed"):
            store.save(record)

    assert store.load(project.project.id)["status"] == "commit_pending"
    assert not store.confirmed_non_runnable(project.project.id, identity)
    store.save(record)
    assert store.confirmed_non_runnable(project.project.id, identity)


def _v2_record(
    store: DecisionRecoveryStore,
    project,
    status: str,
    *,
    snapshot: bool = False,
    pinned: bool = False,
    authority_context: str | None = None,
    plan_delta: bool = False,
) -> dict:
    record, identity, content = _record(store, project)
    record.update(
        version=2,
        status=status,
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
    )
    if snapshot:
        record["snapshot_json"] = content.decode()
    if pinned:
        record.update(
            context_policy=_CONTEXT_POLICY,
            context_sha256=_CONTEXT_SHA256,
        )
    if authority_context is not None:
        record.update(
            authority_mode="state_recheck",
            authority_context=authority_context,
        )
    if status == "release_pending" or authority_context == "release_pending":
        record["release_outcome"] = "snapshot_rejected"
    if plan_delta:
        record["plan_delta"] = _plan_delta(identity)
    return record


def test_cleanup_pending_preserves_unresolved_plan_without_replaying_it(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store,
        project,
        "needs_attention",
        snapshot=True,
        pinned=True,
        plan_delta=True,
    )
    observation = _owned_windows_job_observation()
    cleanup = cleanup_payload(observation)
    record.update(
        status="cleanup_event_pending",
        cleanup_observation=observation,
        cleanup_payload=cleanup,
        cleanup_confirmed=False,
        cleanup_event={
            "runtime_seq": 1,
            "type": "cleanup_confirmed",
            "payload": cleanup,
        },
        cleanup_post_event_status="needs_attention",
        cleanup_retry_after=0,
    )

    store.save(record)
    loaded = store.load(project.project.id)

    assert loaded is not None
    assert loaded["status"] == "cleanup_event_pending"
    assert loaded["cleanup_post_event_status"] == "needs_attention"
    assert loaded["plan_delta"] == record["plan_delta"]


def _deep_v2_json_with_validation_recursion(record: dict) -> tuple[str, dict]:
    shallow = {key: value for key, value in record.items() if key != "reason"}
    prefix = json.dumps(shallow, separators=(",", ":"))[:-1]
    recursion_limit = sys.getrecursionlimit()
    for depth in range(max(1, recursion_limit // 2), recursion_limit * 2 + 1):
        serialized = (
            prefix
            + ',"reason":'
            + "[" * depth
            + "null"
            + "]" * depth
            + "}"
        )
        try:
            decoded = json.loads(serialized)
        except RecursionError:
            break
        try:
            DecisionRecoveryStore._validate_v2_plain_json_tree(decoded, 2)
        except RecursionError:
            return serialized, decoded
    pytest.fail(
        "supported interpreter has no probed depth where JSON decode succeeds "
        "before v2 tree validation recurses",
    )


@pytest.mark.parametrize(
    "case",
    [
        "status",
        "authority_context",
        "top_level_dict",
        "nested_plan_delta_dict",
        "nested_mapping_key",
        "list",
        "string_scalar",
        "integer_scalar",
        "float_scalar",
        "non_finite_float",
    ],
)
def test_decision_recovery_v2_rejects_non_plain_json_tree_before_use_and_preserves_file(
    tmp_path, case,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    if case == "authority_context":
        record = _v2_record(
            store,
            project,
            "authority_pending",
            authority_context="release_pending",
        )
    elif case in {"nested_plan_delta_dict", "nested_mapping_key"}:
        record = _v2_record(
            store,
            project,
            "commit_pending",
            snapshot=True,
            pinned=True,
            plan_delta=True,
        )
    else:
        record = _v2_record(store, project, "release_pending")
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = {**record}

    if case == "status":
        invalid["status"] = _ComparisonHostileString(record["status"])
    elif case == "authority_context":
        invalid["authority_context"] = _ComparisonHostileString(
            record["authority_context"],
        )
    elif case == "top_level_dict":
        invalid = _HostileDict(invalid)
    elif case == "nested_plan_delta_dict":
        invalid["plan_delta"] = _HostileDict(record["plan_delta"])
    elif case == "nested_mapping_key":
        invalid["plan_delta"] = {
            _StringSubclass(key): item for key, item in record["plan_delta"].items()
        }
    elif case == "list":
        invalid["project_instance"] = _HostileList(record["project_instance"])
    elif case == "string_scalar":
        invalid["reason"] = _IdentityHostileString(record["reason"])
    elif case == "integer_scalar":
        invalid["claim_attempts"] = _HostileInt(record["claim_attempts"])
    elif case == "float_scalar":
        invalid["retry_after"] = _HostileFloat(record["retry_after"])
    else:
        invalid["retry_after"] = float("inf")

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


def test_decision_recovery_rejects_version_key_subclass_and_preserves_file(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "release_pending")
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = {**record}
    version = invalid.pop("version")
    invalid[_HostileVersionKey("version")] = version

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


def test_decision_recovery_v2_rejects_non_string_key_without_class_hook(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "release_pending")
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    _ClassPropertyHostileKey.hook_calls = 0
    invalid = {**record, _ClassPropertyHostileKey(): "value"}

    with pytest.raises(ValueError):
        store.save(invalid)

    assert _ClassPropertyHostileKey.hook_calls == 0
    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


def test_decision_recovery_v2_rejects_top_level_key_subclass_before_copy(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "release_pending")
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = {**record, _HookCountingKey("hostile"): "value"}

    with pytest.raises(ValueError):
        _HookCountingKey.hook_calls = 0
        store.save(invalid)

    assert _HookCountingKey.hook_calls == 0
    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


def test_decision_recovery_save_base_copies_dict_subclass_and_preserves_file(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = _UnpackVersionSwitchingDict(record)
    dict.__setitem__(invalid, "status", "invalid")
    assert store._raw_checkpoint_version(invalid) == 1
    unpacked = {**invalid}
    assert unpacked["version"] == 2
    assert unpacked["status"] == "claim_pending"

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


@pytest.mark.parametrize(
    "divergent",
    [
        pytest.param(float("inf"), id="infinity"),
        pytest.param("different-project-instance", id="divergent-instance"),
    ],
)
def test_decision_recovery_v2_rejects_scalar_spoofing_list_and_preserves_file(
    tmp_path, divergent,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "release_pending")
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = {
        **record,
        "project_instance": _ScalarSpoofingList(
            record["project_instance"], divergent,
        ),
    }

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


@pytest.mark.parametrize(
    ("status", "snapshot", "pinned"),
    [
        pytest.param("release_pending", False, False, id="snapshot-free"),
        pytest.param("running", True, True, id="snapshot-bearing"),
    ],
)
def test_decision_recovery_v2_plain_json_tree_records_round_trip(
    tmp_path, status, snapshot, pinned,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store, project, status, snapshot=snapshot, pinned=pinned,
    )

    store.save(record)

    assert store.load(project.project.id) == record


def test_decision_recovery_v2_validation_recursion_fails_closed_without_rewriting(
    tmp_path, monkeypatch,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "release_pending")
    store.save(record)
    path = store._path(project.project.id)
    valid_bytes = path.read_bytes()
    serialized, decoded = _deep_v2_json_with_validation_recursion(record)

    with pytest.raises(RecursionError):
        store.save(decoded)
    assert path.read_bytes() == valid_bytes

    path.write_text(serialized, encoding="utf-8")
    before = path.read_bytes()
    validation_recursed = False
    validate_tree = DecisionRecoveryStore._validate_v2_plain_json_tree

    def observe_validation_recursion(value: object, version: int) -> None:
        nonlocal validation_recursed
        try:
            validate_tree(value, version)
        except RecursionError:
            validation_recursed = True
            raise

    monkeypatch.setattr(
        DecisionRecoveryStore,
        "_validate_v2_plain_json_tree",
        staticmethod(observe_validation_recursion),
    )

    loaded = store.load(project.project.id)

    assert validation_recursed
    assert loaded == {
        "version": 1,
        "project_id": project.project.id,
        "status": "needs_attention",
        "reason": "checkpoint_unreadable",
    }
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    "field",
    ["execution_id", "lease_expires_at", "snapshot_sha256"],
)
def test_decision_recovery_v2_snapshot_rejects_string_subclass_identity_field(
    tmp_path, field,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "snapshot_pending", snapshot=True)
    record[field] = _StringSubclass(record[field])

    with pytest.raises(ValueError):
        store.save(record)


@pytest.mark.parametrize(
    ("status", "snapshot", "pinned"),
    [
        pytest.param("release_pending", False, False, id="snapshot-free-release"),
        pytest.param("running", True, True, id="snapshot-bearing-pinned"),
    ],
)
@pytest.mark.parametrize("field", _IDENTITY_STRING_FIELDS)
def test_decision_recovery_v2_rejects_hostile_identity_string_before_use_and_preserves_file(
    tmp_path, status, snapshot, pinned, field,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store, project, status, snapshot=snapshot, pinned=pinned,
    )
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = {**record}
    if field == "project_instance":
        invalid[field] = [_IdentityHostileString(record[field][0])]
    else:
        invalid[field] = _IdentityHostileString(record[field])

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


@pytest.mark.parametrize("status", ["claim_pending", "needs_attention"])
@pytest.mark.parametrize(
    "field",
    ["execution_id", "lease_expires_at", "snapshot_sha256"],
)
def test_decision_recovery_v2_preidentity_rejects_hostile_supplied_identity_string(
    tmp_path, status, field,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    record.update(version=2, status=status)
    if status == "needs_attention":
        record["execution_id"] = None
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = {**record, field: _IdentityHostileString("hostile")}

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


def test_decision_recovery_v2_rejects_divergent_project_instance_list_subclass(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    record["version"] = 2
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    project_instance = _DivergentProjectInstanceList(record["project_instance"])
    assert project_instance[0] != next(iter(project_instance))
    invalid = {**record, "project_instance": project_instance}

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


def test_decision_recovery_v1_snapshot_accepts_string_subclass_fields(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, identity, content = _record(store, project)
    record.update(
        status="running",
        execution_id=_StringSubclass(identity.execution_id),
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=_StringSubclass(identity.lease_expires_at),
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=_StringSubclass(identity.snapshot_sha256),
        snapshot_json=_StringSubclass(content.decode()),
    )

    store.save(record)

    assert store.load(project.project.id)["status"] == "running"


@pytest.mark.parametrize(
    ("field", "hostile_type"),
    [
        pytest.param("snapshot_json", _EncodeHostileString, id="snapshot-encode"),
        pytest.param("context_policy", _ComparisonHostileString, id="policy-comparison"),
        pytest.param("context_sha256", _IterationHostileString, id="digest-iteration"),
    ],
)
def test_decision_recovery_v2_rejects_hostile_string_subclass_before_use(
    tmp_path, field, hostile_type,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store, project, "release_pending", snapshot=True, pinned=True,
    )
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = {**record, field: hostile_type(record[field])}

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before
    assert store.load(project.project.id) == record


def test_decision_recovery_save_preserves_explicit_versions_and_new_record_is_v2(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    v1, _identity, _content = _record(store, project)
    assert v1["version"] == 1
    store.save(v1)
    assert store.load(project.project.id)["version"] == 1

    config = make_config()
    v2 = store.new_record(
        project.project,
        config.workers[0],
        "initial",
        worker_identity(config.workers[0]),
    )
    assert v2["version"] == 2
    store.save(v2)
    assert store.load(project.project.id)["version"] == 2


@pytest.mark.parametrize(
    "mutation",
    [
        pytest.param(lambda value: value.pop("version"), id="missing"),
        pytest.param(lambda value: value.update(version=None), id="null"),
        pytest.param(lambda value: value.update(version=True), id="boolean"),
        pytest.param(lambda value: value.update(version=3), id="unsupported"),
    ],
)
def test_decision_recovery_save_rejects_missing_or_invalid_version(
    tmp_path, mutation,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    store.save(record)
    invalid = {**record}
    mutation(invalid)

    with pytest.raises(ValueError):
        store.save(invalid)


@pytest.mark.parametrize(
    ("status", "snapshot_mode", "authority_context", "plan_delta"),
    [
        ("snapshot_pending", "none", None, False),
        ("snapshot_pending", "snapshot", None, False),
        ("running", "pinned", None, False),
        ("commit_pending", "pinned", None, True),
        ("authority_pending", "none", "snapshot_pending", False),
        ("authority_pending", "snapshot", "snapshot_pending", False),
        ("authority_pending", "pinned", "running", False),
        ("authority_pending", "none", "release_pending", False),
        ("authority_pending", "snapshot", "release_pending", False),
        ("authority_pending", "pinned", "release_pending", False),
        ("needs_attention", "none", None, False),
        ("needs_attention", "snapshot", None, False),
        ("needs_attention", "pinned", None, False),
        ("needs_attention", "pinned", None, True),
        ("release_pending", "none", None, False),
        ("release_pending", "snapshot", None, False),
        ("release_pending", "pinned", None, False),
        ("done", "none", None, False),
        ("done", "snapshot", None, False),
        ("done", "pinned", None, False),
    ],
)
def test_decision_recovery_v2_accepts_strict_state_matrix(
    tmp_path, status, snapshot_mode, authority_context, plan_delta,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store,
        project,
        status,
        snapshot=snapshot_mode != "none",
        pinned=snapshot_mode == "pinned",
        authority_context=authority_context,
        plan_delta=plan_delta,
    )

    store.save(record)

    assert store.load(project.project.id) == record


def test_decision_recovery_v2_snapshot_free_preclaim_attention_remains_valid(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    record.update(version=2, status="needs_attention")

    store.save(record)

    assert store.load(project.project.id) == record


@pytest.mark.parametrize(
    "field",
    [
        "execution_id",
        "project_epoch",
        "generation",
        "lease_expires_at",
        "knowledge_revision",
        "planning_revision",
        "event_seq",
        "snapshot_sha256",
    ],
)
def test_decision_recovery_v2_pinned_attention_rejects_missing_identity_field(
    tmp_path, field,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store, project, "needs_attention", snapshot=True, pinned=True, plan_delta=True,
    )
    invalid = json.loads(json.dumps(record))
    invalid.pop(field)

    with pytest.raises(ValueError):
        store.save(invalid)


@pytest.mark.parametrize(
    ("field", "malformed"),
    [
        pytest.param("execution_id", None, id="null-execution-id"),
        pytest.param("project_epoch", False, id="boolean-project-epoch"),
        pytest.param("generation", False, id="boolean-generation"),
        pytest.param("lease_expires_at", "invalid", id="malformed-lease-expiry"),
        pytest.param("knowledge_revision", False, id="boolean-knowledge-revision"),
        pytest.param("planning_revision", False, id="boolean-planning-revision"),
        pytest.param("event_seq", False, id="boolean-event-sequence"),
        pytest.param("snapshot_sha256", "invalid", id="malformed-snapshot-digest"),
    ],
)
def test_decision_recovery_v2_pinned_attention_rejects_malformed_identity_field(
    tmp_path, field, malformed,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store, project, "needs_attention", snapshot=True, pinned=True, plan_delta=True,
    )
    invalid = json.loads(json.dumps(record))
    invalid[field] = malformed

    with pytest.raises(ValueError):
        store.save(invalid)


def test_decision_recovery_v2_pinned_attention_rejects_invalid_identity_on_save(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store, project, "needs_attention", snapshot=True, pinned=True, plan_delta=True,
    )
    store.save(record)
    path = store._path(project.project.id)
    before = path.read_bytes()
    invalid = json.loads(json.dumps(record))
    invalid.update(execution_id=None, project_epoch=False)

    with pytest.raises(ValueError):
        store.save(invalid)

    assert path.read_bytes() == before


def test_decision_recovery_v2_pinned_attention_corrupt_identity_load_fails_closed(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store, project, "needs_attention", snapshot=True, pinned=True, plan_delta=True,
    )
    store.save(record)
    invalid = json.loads(json.dumps(record))
    invalid.update(execution_id=None, project_epoch=False)
    path = store._path(project.project.id)
    path.write_text(json.dumps(invalid, separators=(",", ":")), encoding="utf-8")
    before = path.read_bytes()

    loaded = store.load(project.project.id)

    assert loaded["status"] == "needs_attention"
    assert loaded["reason"] == "checkpoint_unreadable"
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    "mutation",
    [
        pytest.param(
            lambda value, content: value.update(snapshot_json=content.decode()),
            id="snapshot",
        ),
        pytest.param(
            lambda value, _content: value.update(
                context_policy=_CONTEXT_POLICY,
                context_sha256=_CONTEXT_SHA256,
            ),
            id="context-pair",
        ),
    ],
)
def test_decision_recovery_v2_claim_pending_has_no_snapshot_or_context_pair(
    tmp_path, mutation,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "claim_pending")
    store.save(record)
    invalid = {**record}
    content = project.model_dump_json(by_alias=True).encode()
    mutation(invalid, content)

    with pytest.raises(ValueError):
        store.save(invalid)


@pytest.mark.parametrize(
    ("status", "authority_context", "plan_delta"),
    [
        ("running", None, False),
        ("commit_pending", None, True),
        ("authority_pending", "running", False),
        ("needs_attention", None, True),
    ],
)
def test_decision_recovery_v2_pinned_states_require_context_pair(
    tmp_path, status, authority_context, plan_delta,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store,
        project,
        status,
        snapshot=True,
        pinned=True,
        authority_context=authority_context,
        plan_delta=plan_delta,
    )
    store.save(record)
    invalid = {**record}
    invalid.pop("context_policy")
    invalid.pop("context_sha256")

    with pytest.raises(ValueError):
        store.save(invalid)


def test_decision_recovery_v2_loads_selected_v3_context_pair(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "running", snapshot=True)
    record.update(
        context_policy="rabbit:decision-context:selected-v3",
        context_sha256="a7b924c610b3f09edacb5adca6d6c33c6510470ea5f9739c832360061bd83e55",
    )
    store._path(project.project.id).write_text(json.dumps(record), encoding="utf-8")

    assert store.load(project.project.id) == record


@pytest.mark.parametrize(
    "mutation",
    [
        pytest.param(lambda value: value.pop("context_sha256"), id="policy-only"),
        pytest.param(lambda value: value.pop("context_policy"), id="digest-only"),
        pytest.param(
            lambda value: value.update(context_policy="rabbit:decision-context:other"),
            id="unknown-policy",
        ),
        pytest.param(
            lambda value: value.update(context_sha256="A" * 64),
            id="uppercase-digest",
        ),
        pytest.param(
            lambda value: value.update(context_sha256="a" * 63),
            id="short-digest",
        ),
        pytest.param(
            lambda value: value.update(context_sha256=7),
            id="non-string-digest",
        ),
    ],
)
def test_decision_recovery_v2_rejects_half_or_malformed_context_pair(
    tmp_path, mutation,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store, project, "release_pending", snapshot=True, pinned=True,
    )
    store.save(record)
    invalid = {**record}
    mutation(invalid)

    with pytest.raises(ValueError):
        store.save(invalid)


def test_decision_recovery_v2_pair_requires_snapshot_and_snapshot_pending_is_unpinned(
    tmp_path,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    pinned = _v2_record(
        store, project, "release_pending", snapshot=True, pinned=True,
    )
    store.save(pinned)
    pair_without_snapshot = {**pinned}
    pair_without_snapshot.pop("snapshot_json")
    with pytest.raises(ValueError):
        store.save(pair_without_snapshot)

    snapshot_pending = _v2_record(
        store, project, "snapshot_pending", snapshot=True,
    )
    store.save(snapshot_pending)
    pinned_snapshot_pending = {
        **snapshot_pending,
        "context_policy": _CONTEXT_POLICY,
        "context_sha256": _CONTEXT_SHA256,
    }
    with pytest.raises(ValueError):
        store.save(pinned_snapshot_pending)


@pytest.mark.parametrize("failure", ["digest", "schema", "project_id", "created_at", "epoch"])
def test_decision_recovery_v2_rejects_invalid_or_identity_mismatched_snapshot(
    tmp_path, failure,
) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(store, project, "snapshot_pending", snapshot=True)
    store.save(record)
    invalid = {**record}
    if failure == "digest":
        invalid["snapshot_json"] += " "
    elif failure == "schema":
        invalid["snapshot_json"] = "{}"
        invalid["snapshot_sha256"] = hashlib.sha256(b"{}").hexdigest()
    else:
        snapshot = project.model_copy(deep=True)
        if failure == "project_id":
            snapshot.project.id = "different-project"
        elif failure == "created_at":
            snapshot.project.created_at = "2027-01-01T00:00:00Z"
        else:
            snapshot.project.project_epoch += 1
        content = snapshot.model_dump_json(by_alias=True).encode()
        invalid["snapshot_json"] = content.decode()
        invalid["snapshot_sha256"] = hashlib.sha256(content).hexdigest()

    with pytest.raises(ValueError):
        store.save(invalid)


def test_decision_recovery_v1_rejects_v2_context_fields(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    store.save(record)
    invalid = {
        **record,
        "context_policy": _CONTEXT_POLICY,
        "context_sha256": _CONTEXT_SHA256,
    }

    with pytest.raises(ValueError):
        store.save(invalid)


def test_decision_recovery_unknown_version_fails_closed_without_rewriting(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record, _identity, _content = _record(store, project)
    store.save(record)
    invalid = {**record, "version": 3}
    with pytest.raises(ValueError):
        store.save(invalid)

    path = store._path(project.project.id)
    path.write_text(json.dumps(invalid, separators=(",", ":")), encoding="utf-8")
    before = path.read_bytes()
    assert store.load(project.project.id)["reason"] == "checkpoint_unreadable"
    assert path.read_bytes() == before


def test_decision_recovery_v2_plan_delta_basis_remains_exact(tmp_path) -> None:
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project()
    record = _v2_record(
        store,
        project,
        "commit_pending",
        snapshot=True,
        pinned=True,
        plan_delta=True,
    )
    store.save(record)
    invalid = json.loads(json.dumps(record))
    invalid["plan_delta"]["basis"]["event_seq"] += 1

    with pytest.raises(ValueError):
        store.save(invalid)
