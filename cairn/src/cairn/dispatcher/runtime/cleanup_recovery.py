from __future__ import annotations

import copy
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, field
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import threading
import uuid

from pydantic import TypeAdapter

from cairn.dispatcher.protocol.client import CairnClient, DecisionIdentity, ExecuteIdentity
from cairn.dispatcher.runtime.fs import (
    decode_recovery_json,
    fsync_directory_if_supported,
    read_bounded_regular_file,
)
from cairn.dispatcher.runtime.runtime_terminal import (
    DISPATCHER_LOCAL_REAP_SUPERVISOR,
    LINUX_CLEANUP_SUPERVISOR,
    TRUSTED_CLEANUP_SUPERVISORS,
    WINDOWS_JOB_CLEANUP_SUPERVISOR,
    cleanup_payload,
    recompute_cleanup_owner_digest,
    reconcile_linux_cleanup_observation,
    validate_cleanup_observation,
)
from cairn.server.models import RuntimeLifecycleEventRequest

LOG = logging.getLogger(__name__)
_RUNTIME_EVENT_ADAPTER = TypeAdapter(RuntimeLifecycleEventRequest)
_MAX_JOURNAL_BYTES = 32 * 1024 * 1024  # Includes the serialized Decision snapshot.
_MAX_IJSON_INTEGER = 2**53 - 1
_JOURNAL_ERRORS = (ValueError, TypeError, OverflowError, RecursionError)
_FROZEN_DELIVERY_FIELDS = (
    "execution_id", "project_id", "kind", "step_id", "project_epoch", "generation",
    "lease_expires_at", "knowledge_revision", "planning_revision", "event_seq",
    "snapshot_sha256", "attempt_ids", "authority_sha256", "sources_sha256",
    "cleanup_event_key", "cleanup_event",
)


@dataclass(slots=True)
class CleanupScan:
    changed: int = 0
    authorized: dict[str, ArchiveCleanupCapability] = field(default_factory=dict)
    canonical_authorized: dict[str, CanonicalCleanupGrant] = field(default_factory=dict)
    canonical_conflicts: set[str] = field(default_factory=set)
    canonical_arbitrated: set[str] = field(default_factory=set)
    canonical_preserved: set[str] = field(default_factory=set)


def _sha(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _is_archive(path: Path) -> bool:
    return path.name.startswith("archived-")


def _read_journal(path: Path, *, kind: str | None = None) -> tuple[object, str]:
    encoded = read_bounded_regular_file(path, minimum=2, maximum=_MAX_JOURNAL_BYTES)
    raw = decode_recovery_json(
        encoded,
        allow_legacy_execute_codec=kind == "execute",
        reject_nonfinite=_is_archive(path),
    )
    return raw, hashlib.sha256(encoded).hexdigest()


def _recovery_json_paths(root: Path) -> list[Path]:
    return sorted(path for path in root.iterdir() if path.name.endswith(".json"))


def _strict_identifier(value: object) -> bool:
    if not isinstance(value, str) or not value or len(value) > 256:
        return False
    try:
        encoded = value.encode("utf-8", errors="strict")
    except UnicodeEncodeError:
        return False
    return len(encoded) <= 1024


def _strict_execution_id(value: object) -> bool:
    if not _strict_identifier(value):
        return False
    try:
        parsed = uuid.UUID(value)
    except (AttributeError, ValueError):
        return False
    return str(parsed) == value


def _inventory_is_current(
    roots: tuple[tuple[str, Path], ...],
    inventory: tuple[tuple[str, Path, str], ...],
) -> bool:
    paths = tuple(
        (kind, path)
        for kind, root in roots
        for path in _recovery_json_paths(root)
    )
    if paths != tuple((kind, path) for kind, path, _digest in inventory):
        return False
    for kind, path, expected_digest in inventory:
        _raw, digest = _read_journal(path, kind=kind)
        if digest != expected_digest:
            return False
    return True


def _canonical_path_occupied(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        pass  # An inaccessible path cannot establish absence.
    return True


def _open_send_boundary(stores: tuple[object, ...]) -> ExitStack:
    """Lock every cooperating namespace in one stable writer-compatible order."""
    unique = {str(store.root): store for store in stores}
    stack = ExitStack()
    try:
        for _root, store in sorted(unique.items()):
            stack.enter_context(store._lock)
            stack.enter_context(store._namespace_lock)
        return stack
    except BaseException:
        stack.close()
        raise


@dataclass(slots=True)
class CanonicalCleanupGrant:
    """Atomic one-use permission for one exact canonical Linux cleanup POST."""

    execution_id: str
    project_id: str
    step_id: str | None
    kind: str
    due_at: float
    canonical_path: Path
    canonical_digest: str
    frozen_sha256: str
    journal_roots: tuple[tuple[str, Path], ...]
    journal_inventory: tuple[tuple[str, Path, str], ...]
    journal_stores: tuple[object, ...]
    outbox_path: Path
    outbox_digest: str | None
    outbox_status: str | None
    authority_revision: int
    store: object
    linux_store: object
    delivery_store: object
    _consumed: bool = field(default=False, init=False, repr=False)
    _send_boundary: ExitStack | None = field(default=None, init=False, repr=False)
    _consume_lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False,
    )

    def reserve(self) -> bool:
        with self._consume_lock:
            if self._consumed:
                return False
            self._consumed = True
            return True

    def _begin_send_boundary(self) -> None:
        if self._send_boundary is None:
            self._send_boundary = _open_send_boundary(
                (*self.journal_stores, self.delivery_store),
            )

    def release_send_boundary(self) -> None:
        boundary, self._send_boundary = self._send_boundary, None
        if boundary is not None:
            boundary.close()

    def revalidate(self, record: dict) -> bool:
        self._begin_send_boundary()
        try:
            valid = self._revalidate(record)
        except BaseException:
            self.release_send_boundary()
            raise
        if not valid:
            self.release_send_boundary()
        return valid

    def consume(self, record: dict) -> bool:
        return self.reserve() and self.revalidate(record)

    def save_if_current(self, record: dict) -> bool:
        try:
            self._begin_send_boundary()
            key = (
                (self.project_id, self.step_id)
                if self.kind == "execute"
                else (self.project_id,)
            )
            current = self.store.load(*key)
            if type(current) is not dict or not self._revalidate(current):
                return False
            return bool(self.store.save_if_digest(record, self.canonical_digest))
        except (OSError, UnicodeError, KeyError, AttributeError, *_JOURNAL_ERRORS):
            return False
        finally:
            self.release_send_boundary()

    def _revalidate(self, record: dict) -> bool:
        try:
            if record.get("execution_id") != self.execution_id:
                return False
            key = (
                (record["project_id"], record["step_id"])
                if self.kind == "execute"
                else (record["project_id"],)
            )
            if self.store._path(*key) != self.canonical_path:
                return False
            raw, digest = _read_journal(self.canonical_path, kind=self.kind)
            if type(raw) is not dict or digest != self.canonical_digest:
                return False
            loaded = self.store.load(*key)
            if type(loaded) is not dict or loaded != raw or loaded != record:
                return False
            frozen = {
                "execution_id": loaded.get("execution_id"),
                "project_id": loaded.get("project_id"),
                "step_id": loaded.get("step_id") if self.kind == "execute" else None,
                "project_epoch": loaded.get("project_epoch"),
                "generation": loaded.get("generation"),
                "cleanup_event_key": loaded.get("cleanup_event_key"),
                "cleanup_event": loaded.get("cleanup_event"),
                "cleanup_confirmed": loaded.get("cleanup_confirmed"),
            }
            if _sha(frozen) != self.frozen_sha256:
                return False
            if not _inventory_is_current(self.journal_roots, self.journal_inventory):
                return False
            current_outbox, current_outbox_digest, authority_revision = \
                self.delivery_store.load_authority_state(self.execution_id)
            payload = loaded.get("cleanup_event", {}).get("payload")
            return (
                authority_revision == self.authority_revision
                and current_outbox_digest == self.outbox_digest
                and (current_outbox.get("status") if current_outbox is not None else None)
                == self.outbox_status
                and self.outbox_status in {None, "pending"}
                and (self.outbox_digest is not None or current_outbox is None)
                and loaded.get("status") == "cleanup_event_pending"
                and loaded.get("cleanup_confirmed") is not True
                and cleanup_event_matches(loaded, self.kind, loaded.get("cleanup_event"))
                and (self.kind != "execute" or has_execute_terminal_predecessor(loaded))
                and verified_cleanup_payload(
                    loaded, self.kind, self.linux_store, payload,
                ) is not None
            )
        except (OSError, UnicodeError, KeyError, AttributeError, *_JOURNAL_ERRORS):
            return False


@dataclass(slots=True)
class ArchiveCleanupCapability:
    """Atomic one-use permission created only by a complete later scan."""

    execution_id: str
    frozen_sha256: str
    journal_roots: tuple[tuple[str, Path], ...]
    journal_inventory: tuple[tuple[str, Path, str], ...]
    journal_stores: tuple[object, ...]
    canonical_path: Path
    outbox_path: Path
    outbox_digest: str
    outbox_status: str
    authority_revision: int
    observation: dict
    linux_store: object
    delivery_store: object
    _consumed: bool = field(default=False, init=False, repr=False)
    _send_boundary: ExitStack | None = field(default=None, init=False, repr=False)
    _consume_lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False,
    )

    def reserve(self) -> bool:
        with self._consume_lock:
            if self._consumed:
                return False
            self._consumed = True
            return True

    def _begin_send_boundary(self) -> None:
        if self._send_boundary is None:
            self._send_boundary = _open_send_boundary(
                (*self.journal_stores, self.delivery_store),
            )

    def release_send_boundary(self) -> None:
        boundary, self._send_boundary = self._send_boundary, None
        if boundary is not None:
            boundary.close()

    def revalidate(self, record: dict) -> bool:
        self._begin_send_boundary()
        try:
            valid = self._revalidate(record)
        except BaseException:
            self.release_send_boundary()
            raise
        if not valid:
            self.release_send_boundary()
        return valid

    def consume(self, record: dict) -> bool:
        return self.reserve() and self.revalidate(record)

    def _revalidate(self, record: dict) -> bool:
        try:
            if record.get("execution_id") != self.execution_id:
                return False
            if _sha({field: record[field] for field in _FROZEN_DELIVERY_FIELDS}) != self.frozen_sha256:
                return False
            if not _inventory_is_current(self.journal_roots, self.journal_inventory):
                return False
            current, digest, authority_revision = \
                self.delivery_store.load_authority_state(self.execution_id)
            if (
                digest != self.outbox_digest
                or current != record
                or current.get("status") != self.outbox_status
                or self.outbox_status != "pending"
                or authority_revision != self.authority_revision
            ):
                return False
            payload = cleanup_payload(self.observation)
            return (is_linux_cleanup_payload(payload)
                    and _cleanup_event_matches_payload(record["cleanup_event"], record["kind"], payload)
                    and _all_linux_complete_records_present(self.observation, self.linux_store)
                    and not _canonical_path_occupied(self.canonical_path))
        except (OSError, UnicodeError, KeyError, *_JOURNAL_ERRORS):
            return False


def reconcile_dispatcher_local_cleanup(
    *, client: CairnClient, step_store, decision_store,
    active_execution_ids: frozenset[str], shutting_down: Callable[[], bool],
) -> None:
    """Resolve terminal local executions without modifying any runnable journal."""
    candidates = {
        candidate.execution_id: candidate
        for candidate in client.list_dispatcher_local_reap_candidates()
        if candidate.execution_id not in active_execution_ids
    }
    if not candidates:
        return
    evidence: dict[str, tuple[dict, str]] = {}
    deferred: set[str] = set()
    for kind, store in (("execute", step_store), ("decide", decision_store)):
        for path in _recovery_json_paths(store.root):
            try:
                raw, _digest = _read_journal(path, kind=kind)
                if type(raw) is not dict or not _strict_execution_id(raw.get("execution_id")):
                    continue
                execution_id = raw["execution_id"]
                candidate = candidates.get(execution_id)
                if candidate is None:
                    continue
                if (kind, raw.get("project_id"), raw.get("project_epoch"), raw.get("generation")) != (
                    candidate.kind, candidate.project_id, candidate.project_epoch, candidate.generation,
                ):
                    deferred.add(execution_id)
                    continue
                archived = _is_archive(path)
                if not archived:
                    journal_key = (
                        (raw["project_id"], raw["step_id"]) if kind == "execute" else (raw["project_id"],)
                    )
                    if path != store._path(*journal_key) or raw.get("status") in {
                        "runtime_event_pending", "cleanup_event_pending", "commit_pending",
                        "release_pending", "authority_pending",
                    }:
                        # The original sender owns an in-flight runtime sequence/key.
                        deferred.add(execution_id)
                        continue
                if raw.get("cleanup_delivery_blocked") or raw.get("cleanup_confirmed"):
                    deferred.add(execution_id)
                    continue
                observation = raw.get("cleanup_observation")
                attempts = observation.get("attempts") if type(observation) is dict else None
                if type(attempts) is list and any(
                    type(attempt) is dict and attempt.get("state") == "pending" for attempt in attempts
                ):
                    # An aggregate server exit only observes the attempt that produced it.
                    deferred.add(execution_id)
                    continue
                payload = _ledger_cleanup_payload(observation)
                if payload is None:
                    continue
                event = raw.get("cleanup_event")
                if (
                    not archived and kind == "execute" and candidate.runtime_seq == 1
                    and not candidate.exit_observed
                ):
                    # The canonical Execute recovery lane still owns sequence 1.
                    # It can recover runtime_terminal using the direct-reap proof.
                    deferred.add(execution_id)
                    continue
                key = raw.get("cleanup_event_key")
                if (
                    payload["supervisor_id"] != DISPATCHER_LOCAL_REAP_SUPERVISOR
                    or (event is not None and (
                        type(event) is not dict or event.get("runtime_seq") != candidate.runtime_seq
                    ))
                    or not _delivery_identity_is_valid(raw, kind)
                    or type(key) is not str or not 0 < len(key) <= 128
                    or not verified_cleanup_payload(raw, kind, None, payload)
                    or (execution_id in evidence and evidence[execution_id] != (payload, key))
                ):
                    deferred.add(execution_id)
                    continue
                evidence[execution_id] = (payload, key)
            except (KeyError, OSError, UnicodeError, *_JOURNAL_ERRORS):
                continue
    for execution_id, candidate in candidates.items():
        if shutting_down():
            break
        if execution_id in deferred or (not candidate.exit_observed and execution_id not in evidence):
            continue
        payload, key = evidence.get(execution_id, ({
            "supervisor_id": DISPATCHER_LOCAL_REAP_SUPERVISOR,
            "processes_remaining": 0,
            "reaped": True,
            "pipes_drained": False,
            "note": TRUSTED_CLEANUP_SUPERVISORS[DISPATCHER_LOCAL_REAP_SUPERVISOR],
        }, f"{DISPATCHER_LOCAL_REAP_SUPERVISOR}:{execution_id}"))
        result = client.record_runtime_event(
            candidate.project_id,
            ExecuteIdentity(execution_id, candidate.project_epoch, candidate.generation,
                            candidate.lease_expires_at or ""),
            candidate.runtime_seq, "cleanup_confirmed", payload, key, single_attempt=True,
        )
        if not result.ok:
            LOG.warning("Dispatcher local reap delivery deferred execution=%s status=%s",
                        execution_id, result.status_code)


def reconcile_current_linux_cleanup(
    *,
    step_store,
    decision_store,
    linux_store,
    cleanup_delivery_store=None,
    active_execution_ids: frozenset[str] = frozenset(),
) -> CleanupScan:
    """Import exact helper evidence without ever making an archive runnable."""
    scan = CleanupScan()
    if cleanup_delivery_store is not None:
        # Compare raw journal histories before promoting pending attempts from helper evidence.
        _materialize_delivery_records(
            step_store=step_store,
            decision_store=decision_store,
            linux_store=linux_store,
            delivery_store=cleanup_delivery_store,
            active_execution_ids=active_execution_ids,
            scan=scan,
        )
    for kind, store in (("execute", step_store), ("decide", decision_store)):
        scan.changed += _reconcile_current_store(
            store, linux_store, delivery_store=cleanup_delivery_store,
            kind=kind, active_execution_ids=active_execution_ids,
            canonical_conflicts=scan.canonical_conflicts,
            canonical_arbitrated=scan.canonical_arbitrated,
            canonical_preserved=scan.canonical_preserved,
        )
    return scan


def _reconcile_current_store(
    store, linux_store, *, delivery_store, kind: str,
    active_execution_ids: frozenset[str], canonical_conflicts: set[str],
    canonical_arbitrated: set[str], canonical_preserved: set[str],
) -> int:
    count = 0
    root: Path = store.root
    for path in sorted(root.glob("*.json")):
        if path.name.startswith("archived-"):
            continue
        try:
            raw, digest = _read_journal(path, kind=kind)
        except (OSError, *_JOURNAL_ERRORS):
            continue
        if type(raw) is not dict:
            continue
        execution_id = raw.get("execution_id")
        if not _strict_execution_id(execution_id) or execution_id in active_execution_ids:
            continue
        project_id = raw.get("project_id")
        step_id = raw.get("step_id")
        if not _strict_identifier(project_id) or (
            kind == "execute" and not _strict_identifier(step_id)
        ):
            continue
        key = (project_id, step_id) if kind == "execute" else (project_id,)
        try:
            canonical_path = store._path(*key)
        except (UnicodeError, ValueError, TypeError):
            continue
        if path != canonical_path:
            continue
        record = store.load(*key)
        if (
            not isinstance(record, dict)
            or record != raw
            or record.get("execution_id") != execution_id
        ):
            continue
        if execution_id in canonical_preserved:
            continue
        if execution_id in canonical_conflicts:
            if record.get("cleanup_delivery_blocked") is not True:
                try:
                    changed = store.save_if_digest(
                        dict(record, cleanup_delivery_blocked=True), digest,
                    )
                except (UnicodeError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
                    # Never retry unencodable source bytes through another writer.
                    # The execution-local disposition is independently bounded;
                    # publication OSError remains fatal to the scan.
                    canonical_preserved.add(execution_id)
                    changed = bool(delivery_store) and _delivery_attention(
                        delivery_store, execution_id,
                        "cleanup_proof_import_unserializable",
                    )
                count += int(changed)
            continue
        if execution_id in canonical_arbitrated:
            # The scan either persisted its approved candidate or deferred this
            # execution.  Never perform a second evidence-importing read here.
            continue
        observation = record.get("cleanup_observation")
        if type(observation) is not dict or observation.get("version") != 2:
            continue
        if (record.get("cleanup_event") is not None or record.get("cleanup_delivery_blocked") is True
                or not _observation_owner_bound(record, kind, observation)):
            continue
        imported = reconcile_linux_cleanup_observation(observation, linux_store)
        payload = verified_cleanup_payload(record, kind, linux_store, cleanup_payload(observation))
        if imported and (record.get("cleanup_payload") is None or payload is not None):
            record["cleanup_payload"] = payload
        if (
            kind == "execute" and is_linux_cleanup_payload(payload)
            and has_execute_terminal_predecessor(record)
            and record.get("cleanup_confirmed") is not True
            and isinstance(record.get("cleanup_event_key"), str)
            and bool(record["cleanup_event_key"])
            and record.get("status") in {"done", "needs_attention"}
        ):
            record.update(
                status="cleanup_event_pending",
                cleanup_payload=payload,
                cleanup_event={"runtime_seq": 2, "type": "cleanup_confirmed", "payload": payload},
                cleanup_post_event_status=record["status"],
                retry_after=0,
            )
        elif not imported:
            continue
        try:
            changed = store.save_if_digest(record, digest)
        except (UnicodeError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
            canonical_preserved.add(execution_id)
            changed = bool(delivery_store) and _delivery_attention(
                delivery_store, execution_id,
                "cleanup_proof_import_unserializable",
            )
        count += int(changed)
    return count


def _delivery_attention(delivery_store, execution_id: str, reason: str) -> bool:
    existing, digest = delivery_store.load_with_digest(execution_id)
    if existing is None:
        return delivery_store.save_if_absent({
            "version": 1,
            "execution_id": execution_id,
            "status": "needs_attention",
            "reason": reason,
        })
    if (
        digest is None
        or existing.get("reason") == "cleanup_delivery_unreadable"
        or existing.get("status") == "delivered"
    ):
        return False
    if "cleanup_event" in existing:
        preserved = dict(existing)
        preserved.update(
            status="needs_attention", reason=reason, retry_after=0,
            suspension_reason=None,
        )
        try:
            return delivery_store.save_if_digest(preserved, digest)
        except (UnicodeError, ValueError):
            # A full-size pending outbox may have no room for an attention
            # reason. Retain its exact frozen bytes durably before replacing the
            # canonical path with the bounded execution fence.
            return delivery_store.attention_if_digest(
                execution_id, reason, digest,
            )
    return delivery_store.save_if_digest({
        "version": 1,
        "execution_id": execution_id,
        "status": "needs_attention",
        "reason": reason,
    }, digest)


def _owner_parts_execution_id(
    parts: object, owner_digest: object, kind: str,
) -> str | None:
    """Classify an owner-bound execution without trusting its journal header."""
    if type(parts) is not list or recompute_cleanup_owner_digest(parts) != owner_digest:
        return None
    try:
        if kind == "decide":
            instance = parts[2]
            if (
                len(parts) != 8
                or parts[0] != "decide"
                or not _strict_identifier(parts[1])
                or type(instance) is not list
                or len(instance) != 1
                or not _strict_identifier(instance[0])
                or not _strict_execution_id(parts[3])
                or type(parts[4]) is not int
                or not 0 <= parts[4] <= _MAX_IJSON_INTEGER
                or type(parts[5]) is not int
                or not 1 <= parts[5] <= _MAX_IJSON_INTEGER
                or type(parts[6]) is not str
                or len(parts[6]) != 64
                or any(character not in "0123456789abcdef" for character in parts[6])
                or parts[7] != "decide"
            ):
                return None
            return parts[3]
        if (
            len(parts) not in (9, 10)
            or parts[0] != "execute"
            or not all(_strict_identifier(parts[index]) for index in (1, 2, 3, 4))
            or not _strict_execution_id(parts[5])
            or type(parts[6]) is not int
            or not 0 <= parts[6] <= _MAX_IJSON_INTEGER
            or type(parts[7]) is not int
            or not 1 <= parts[7] <= _MAX_IJSON_INTEGER
        ):
            return None
        if len(parts) == 9:
            if parts[8] not in ("pi_sdk", "execute", "execute_conclude"):
                return None
        elif parts[8] != "execute_conclude_format" \
                or type(parts[9]) is not int or parts[9] < 0:
            return None
        return parts[5]
    except (IndexError, TypeError):
        return None


def _standalone_attempt_owner_execution_id(
    attempt: object, kind: str,
) -> str | None:
    """Extract owner evidence only from one independently valid v2 attempt."""
    if type(attempt) is not dict:
        return None
    state = attempt.get("state")
    synthetic = {
        "version": 2,
        "attempts": [attempt],
        "process_count": 1,
        "confirmed_count": int(state == "complete"),
        "confirmed_empty": state == "complete",
        "pipes_drained": attempt.get("pipes_drained") is True,
        "supervisor_id": attempt.get("supervisor_id") if state == "complete" else None,
    }
    try:
        validate_cleanup_observation(synthetic)
        return _owner_parts_execution_id(
            attempt.get("owner_parts"), attempt.get("owner_digest"), kind,
        )
    except (AttributeError, TypeError, ValueError, RecursionError):
        return None


def _cleanup_owner_execution_ids(raw: dict, kind: str) -> set[str]:
    observation = raw.get("cleanup_observation")
    if type(observation) is not dict or observation.get("version") != 2:
        return set()
    attempts = observation.get("attempts")
    if type(attempts) is not list or not attempts:
        return set()
    execution_ids: set[str] = set()
    for attempt in attempts:
        execution_id = _standalone_attempt_owner_execution_id(attempt, kind)
        if execution_id is not None:
            execution_ids.add(execution_id)
    return execution_ids


def _attempt_owner_bound(raw: dict, kind: str, attempt: dict) -> bool:
    parts = attempt.get("owner_parts")
    if type(parts) is not list or recompute_cleanup_owner_digest(parts) != attempt.get("owner_digest"):
        return False
    try:
        epoch, generation = raw["project_epoch"], raw["generation"]
        if type(epoch) is not int or type(generation) is not int:
            return False
        if kind == "decide":
            instance = raw["project_instance"]
            return (
                type(instance) is list and len(instance) == 1
                and type(instance[0]) is str and bool(instance[0])
                and len(parts) == 8 and type(parts[4]) is int and type(parts[5]) is int
                and parts == ["decide", raw["project_id"], instance, raw["execution_id"],
                              epoch, generation, raw["snapshot_sha256"], "decide"]
            )
        instance = raw["instance"]
        if (type(instance) is not list or len(instance) != 2
                or not all(type(item) is str and item for item in instance)
                or len(parts) not in (9, 10)
                or type(parts[6]) is not int or type(parts[7]) is not int
                or parts[:8] != ["execute", raw["project_id"], instance[0], raw["step_id"],
                                 instance[1], raw["execution_id"], epoch, generation]):
            return False
        if len(parts) == 9:
            return parts[8] in ("pi_sdk", "execute", "execute_conclude")
        return parts[8] == "execute_conclude_format" and type(parts[9]) is int and parts[9] >= 0
    except (KeyError, IndexError):
        return False


def is_linux_cleanup_payload(payload: object) -> bool:
    return type(payload) is dict and payload.get("supervisor_id") == LINUX_CLEANUP_SUPERVISOR


def _cleanup_event_matches_payload(event: object, kind: str, payload: dict) -> bool:
    expected = {"runtime_seq": 2 if kind == "execute" else 1,
                "type": "cleanup_confirmed", "payload": payload}
    try:
        # Check the raw body before Pydantic can normalize labels or notes.
        return (_sha(event) == _sha(expected)
                and _RUNTIME_EVENT_ADAPTER.validate_python(event, strict=True).model_dump(mode="json") == expected)
    except _JOURNAL_ERRORS:
        return False


def _ledger_cleanup_payload(observation: object) -> dict | None:
    try:
        validate_cleanup_observation(observation)
    except _JOURNAL_ERRORS:
        return None
    return cleanup_payload(observation)


def _cleanup_owner_matches(record: dict, kind: str, observation: dict, payload: dict) -> bool:
    return payload["supervisor_id"] not in (
        LINUX_CLEANUP_SUPERVISOR, DISPATCHER_LOCAL_REAP_SUPERVISOR,
    ) or _observation_owner_bound(record, kind, observation)


def cleanup_event_matches(record: dict, kind: str, event: object) -> bool:
    """Check the exact frozen body and owner binding, without trusting Linux proof on disk yet."""
    observation = record.get("cleanup_observation")
    payload = _ledger_cleanup_payload(observation)
    return (
        payload is not None
        and _sha(record.get("cleanup_payload")) == _sha(payload)
        and _cleanup_event_matches_payload(event, kind, payload)
        and _cleanup_owner_matches(record, kind, observation, payload)
        and (not is_linux_cleanup_payload(payload) or kind != "execute" or has_execute_terminal_predecessor(record))
    )


def verified_cleanup_payload(record: dict, kind: str, linux_store, payload: dict | None) -> dict | None:
    observation = record.get("cleanup_observation")
    derived = _ledger_cleanup_payload(observation)
    cached = record.get("cleanup_payload")
    if (
        derived is None or record.get("cleanup_delivery_blocked") is True
        or _sha(payload) != _sha(derived)
        or (cached is not None and _sha(cached) != _sha(derived))
        or not _cleanup_owner_matches(record, kind, observation, derived)
    ):
        return None
    event = record.get("cleanup_event")
    if event is not None and not cleanup_event_matches(record, kind, event):
        return None
    if is_linux_cleanup_payload(derived) and (
        linux_store is None or not _all_linux_complete_records_present(observation, linux_store)
    ):
        return None
    return derived


def _observation_owner_bound(raw: dict, kind: str, observation: dict) -> bool:
    attempts = observation.get("attempts") if type(observation) is dict else None
    return type(attempts) is list and bool(attempts) and all(
        type(attempt) is dict and _attempt_owner_bound(raw, kind, attempt)
        for attempt in attempts
    )


def _all_linux_complete_records_present(observation: dict, linux_store) -> bool:
    attempts = observation.get("attempts")
    if type(attempts) is not list:
        return False
    for attempt in attempts:
        if attempt.get("state") != "complete":
            return False
        if attempt.get("supervisor_id") == WINDOWS_JOB_CLEANUP_SUPERVISOR:
            continue
        if attempt.get("supervisor_id") != LINUX_CLEANUP_SUPERVISOR or linux_store.load_complete(
            attempt["attempt_id"], attempt["owner_digest"],
            evidence_sha256=attempt["evidence_sha256"],
        ) is None:
            return False
    return bool(attempts)


def has_execute_terminal_predecessor(raw: dict, *, journal_seq: int = 1) -> bool:
    try:
        event = _RUNTIME_EVENT_ADAPTER.validate_python(raw.get("runtime_event"), strict=True)
    except _JOURNAL_ERRORS:
        return False
    return (
        raw.get("runtime_terminal_recorded") is True
        and type(raw.get("runtime_seq")) is int and raw["runtime_seq"] == journal_seq
        and event.type == "runtime_terminal" and event.runtime_seq == 1
        and isinstance(raw.get("runtime_terminal_key"), str)
        and 0 < len(raw["runtime_terminal_key"]) <= 128
    )


def _archive_is_classifiable(raw: object, kind: str) -> bool:
    if type(raw) is not dict or not _strict_identifier(raw.get("project_id")):
        return False
    if kind == "execute" and not _strict_identifier(raw.get("step_id")):
        return False
    execution_id = raw.get("execution_id")
    if _strict_execution_id(execution_id):
        return True
    # A malformed execution identity can never collide with canonical UUID
    # authority. Isolate its exact bytes instead of degrading unrelated scans.
    if "execution_id" in raw:
        return True
    # Pre-claim journals can be archived without an execution or cleanup evidence.
    return (raw.get("status") in ("claim_pending", "needs_attention")
            and raw.get("cleanup_observation") is None and raw.get("cleanup_payload") is None
            and raw.get("cleanup_event") is None and raw.get("cleanup_confirmed", False) is False)


def _is_preclaim_without_execution(raw: dict) -> bool:
    return (
        raw.get("execution_id") is None
        and raw.get("status") in ("claim_pending", "needs_attention")
        and raw.get("cleanup_observation") is None
        and raw.get("cleanup_payload") is None
        and raw.get("cleanup_event") is None
        and raw.get("cleanup_confirmed", False) is False
    )


def _canonical_admission_fence(raw: dict, kind: str) -> dict:
    """Build a non-runnable canonical sentinel after preserving malformed bytes."""
    if kind == "execute":
        instance = raw.get("instance")
        if type(instance) is not list or len(instance) != 2 or not all(
            _strict_identifier(item) for item in instance
        ):
            instance = ["malformed-project-instance", "malformed-step-instance"]
        return {
            "version": 1,
            "project_id": raw["project_id"],
            "step_id": raw["step_id"],
            "instance": instance,
            "status": "needs_attention",
            "reason": "checkpoint_identity_isolated",
            "worker": raw.get("worker") if _strict_identifier(raw.get("worker")) else "isolated",
            "worker_identity": raw.get("worker_identity") if _strict_identifier(raw.get("worker_identity")) else "isolated",
            "submission_key": raw.get("submission_key") if _strict_identifier(raw.get("submission_key")) else uuid.uuid4().hex,
            "release_key": raw.get("release_key") if _strict_identifier(raw.get("release_key")) else uuid.uuid4().hex,
            "commit_key": raw.get("commit_key") if _strict_identifier(raw.get("commit_key")) else uuid.uuid4().hex,
            "runtime_terminal_key": raw.get("runtime_terminal_key") if _strict_identifier(raw.get("runtime_terminal_key")) else uuid.uuid4().hex,
            "claim_attempts": 0,
            "summary_attempts": 0,
            "commit_attempts": 0,
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "cleanup_confirmed": False,
            "retry_after": 0,
            "created_at": 0,
            "execution_id": None,
        }
    instance = raw.get("project_instance")
    if type(instance) is not list or len(instance) != 1 or not _strict_identifier(instance[0]):
        instance = ["malformed-project-instance"]
    return {
        "version": 2,
        "project_id": raw["project_id"],
        "project_instance": instance,
        "status": "needs_attention",
        "reason": "checkpoint_identity_isolated",
        "worker": raw.get("worker") if _strict_identifier(raw.get("worker")) else "isolated",
        "worker_identity": raw.get("worker_identity") if _strict_identifier(raw.get("worker_identity")) else "isolated",
        "trigger": raw.get("trigger") if _strict_identifier(raw.get("trigger")) else "isolated",
        "claim_key": uuid.uuid4().hex,
        "commit_key": uuid.uuid4().hex,
        "release_key": uuid.uuid4().hex,
        "claim_attempts": 0,
        "commit_attempts": 0,
        "release_attempts": 0,
        "failure_accounted": False,
        "cleanup_event_key": uuid.uuid4().hex,
        "cleanup_confirmed": False,
        "cleanup_retry_after": 0,
        "cleanup_delivery_blocked": True,
        "retry_after": 0,
        "created_at": 0,
    }


def _isolate_invalid_canonical(
    store, path: Path, digest: str, *, raw: dict, kind: str,
) -> tuple[Path, str] | None:
    """Archive exact malformed bytes and durably fence their canonical key."""
    with store._lock, store._namespace_lock:
        encoded = read_bounded_regular_file(
            path, minimum=2, maximum=_MAX_JOURNAL_BYTES,
        )
        if hashlib.sha256(encoded).hexdigest() != digest:
            return None
        isolated = store.root / f"archived-{uuid.uuid4().hex}.json"
        # Preserve the exact source under a second durable name while the
        # canonical admission block remains in place. Only then atomically
        # replace the canonical bytes with the non-runnable sentinel.
        os.link(path, isolated)
        fsync_directory_if_supported(store.root)
        if read_bounded_regular_file(
            isolated, minimum=2, maximum=_MAX_JOURNAL_BYTES,
        ) != encoded:
            raise ValueError("isolated checkpoint bytes changed")
        store._save_locked(_canonical_admission_fence(raw, kind))
        _fence, fence_digest = _read_journal(path, kind=kind)
        return isolated, fence_digest


def _delivery_identity_is_valid(raw: dict, kind: str) -> bool:
    project_id = raw.get("project_id")
    step_id = raw.get("step_id")
    if not _strict_identifier(project_id) or (
        kind == "execute" and not _strict_identifier(step_id)
    ):
        return False
    instance = raw.get("instance") if kind == "execute" else raw.get("project_instance")
    if (
        type(instance) is not list
        or len(instance) != (2 if kind == "execute" else 1)
        or not all(_strict_identifier(item) for item in instance)
    ):
        return False
    execution_id = raw.get("execution_id")
    lease = raw.get("lease_expires_at")
    epoch = raw.get("project_epoch")
    generation = raw.get("generation")
    if (
        not _strict_execution_id(execution_id)
        or type(lease) is not str or len(lease) != 20
        or type(epoch) is not int or not 0 <= epoch <= _MAX_IJSON_INTEGER
        or type(generation) is not int or not 1 <= generation <= _MAX_IJSON_INTEGER
    ):
        return False
    headers = {
        "X-Rabbit-Execution-Id": execution_id,
        "X-Rabbit-Project-Epoch": str(epoch),
        "X-Rabbit-Generation": str(generation),
        "X-Rabbit-Lease-Expires-At": lease,
    }
    try:
        if kind == "execute":
            ExecuteIdentity.from_headers(headers)
        else:
            headers.update({
                "X-Rabbit-Knowledge-Revision": str(raw.get("knowledge_revision")),
                "X-Rabbit-Planning-Revision": str(raw.get("planning_revision")),
                "X-Rabbit-Event-Seq": str(raw.get("event_seq")),
                "X-Rabbit-Snapshot-SHA256": raw.get("snapshot_sha256"),
            })
            DecisionIdentity.from_headers(headers)
    except (TypeError, ValueError):
        return False
    return True


def _has_cleanup_delivery_state(raw: dict) -> bool:
    # A key is reserved at claim, before there has been any process attempt.
    return (raw.get("status") == "cleanup_event_pending"
            or raw.get("cleanup_confirmed", False) is not False
            or raw.get("cleanup_delivery_blocked", False) is not False
            or raw.get("cleanup_retry_after", 0) != 0
            or "cleanup_event" in raw or "cleanup_post_event_status" in raw
            or raw.get("cleanup_payload") is not None or raw.get("last_cleanup_event_status") is not None)


def has_cleanup_evidence(raw: dict) -> bool:
    return raw.get("cleanup_observation") is not None or _has_cleanup_delivery_state(raw)


def _confirmed_archive_matches(raw: dict, kind: str, event: dict) -> bool:
    status_code = raw.get("last_cleanup_event_status")
    payload = event["payload"]
    if (raw.get("cleanup_confirmed") is not True
            or raw.get("status") not in ("done", "needs_attention")
            or type(status_code) is not int or not 200 <= status_code < 300
            or not raw.get("cleanup_event_key")
            or _sha(raw.get("cleanup_payload")) != _sha(payload)
            or cleanup_payload(raw["cleanup_observation"]) != payload):
        return False
    if kind == "decide":
        return "cleanup_event" not in raw and "cleanup_post_event_status" not in raw
    return (raw.get("cleanup_post_event_status") == raw["status"]
            and _cleanup_event_matches_payload(raw.get("cleanup_event"), kind, payload)
            and has_execute_terminal_predecessor(raw, journal_seq=2))


def _canonical_authority_conflict(
    group: dict[str, object], existing: dict | None, linux_store,
) -> str | None:
    """Compare every same-execution authority before a canonical sender can run."""
    records = group["records"]
    attempts_by_id = group["attempts"]
    kind = group["kind"]
    assert isinstance(records, list) and isinstance(attempts_by_id, dict)
    raws = [item["raw"] for item in records]
    raw_keys = [raw["cleanup_event_key"] for raw in raws if "cleanup_event_key" in raw]
    if (any(type(key) is not str or not key or len(key) > 128 for key in raw_keys)
            or len(set(raw_keys)) > 1):
        return "cleanup_event_key_conflict"
    frozen_events = [raw["cleanup_event"] for raw in raws if "cleanup_event" in raw]
    if frozen_events and any(_sha(event) != _sha(frozen_events[0]) for event in frozen_events[1:]):
        return "cleanup_event_body_conflict"
    canonical = next((item["raw"] for item in records if not _is_archive(item["path"])), None)
    canonical_key = canonical.get("cleanup_event_key") if canonical is not None else None
    if raw_keys and canonical is not None and canonical_key != raw_keys[0]:
        return "cleanup_event_key_conflict"
    if existing is not None:
        if existing.get("reason") == "cleanup_delivery_unreadable" or "cleanup_event" not in existing:
            return "cleanup_outbox_unreadable"
        if existing.get("status") == "needs_attention":
            return "cleanup_outbox_disposition_conflict"
        if canonical_key != existing.get("cleanup_event_key"):
            return "cleanup_event_key_conflict"
        if frozen_events and _sha(existing.get("cleanup_event")) != _sha(frozen_events[0]):
            return "cleanup_event_body_conflict"
        if existing.get("status") == "delivered" and canonical is not None \
                and canonical.get("cleanup_confirmed") is not True:
            return "cleanup_confirmed_phase_conflict"

    attempts = [attempts_by_id[key] for key in sorted(attempts_by_id)]
    supervisors = {item["supervisor_id"] for item in attempts if item["state"] == "complete"}
    observation = {
        "version": 2,
        "attempts": attempts,
        "process_count": len(attempts),
        "confirmed_count": sum(item["state"] == "complete" for item in attempts),
        "confirmed_empty": all(
            item["state"] == "complete" and item["processes_remaining"] == 0
            and item["reaped"] is True for item in attempts
        ),
        "pipes_drained": all(item["pipes_drained"] is True for item in attempts),
        "supervisor_id": next(iter(supervisors)) if len(supervisors) == 1 else None,
    }
    try:
        validate_cleanup_observation(observation)
    except _JOURNAL_ERRORS:
        return "cleanup_merged_evidence_contradictory"
    payload = cleanup_payload(observation)
    if canonical is None:
        if payload is None:
            candidate_observation = copy.deepcopy(observation)
            reconcile_linux_cleanup_observation(candidate_observation, linux_store)
            payload = cleanup_payload(candidate_observation)
            if payload is None:
                return None
            observation = candidate_observation
    else:
        # Arbitrate the exact request that the canonical sender can freeze.  The
        # helper is read once into this copy, and this exact candidate is the one
        # persisted below; a second proof read cannot change the outgoing body.
        candidate = copy.deepcopy(canonical)
        candidate_observation = candidate.get("cleanup_observation")
        if type(candidate_observation) is not dict or candidate_observation.get("version") != 2:
            return "cleanup_observation_contradictory"
        evidence_changed = reconcile_linux_cleanup_observation(
            candidate_observation, linux_store,
        )
        candidate_payload = cleanup_payload(candidate_observation)
        if candidate_payload is None or not is_linux_cleanup_payload(candidate_payload):
            # This scanner must never turn Windows-v2 evidence into a Linux
            # cleanup scheduler grant. The platform-specific sender owns it.
            return None
        if (not _all_linux_complete_records_present(candidate_observation, linux_store)
                or payload is not None and _sha(candidate_payload) != _sha(payload)):
            return "cleanup_event_body_conflict"
        payload = candidate_payload
        observation = candidate_observation
        cached = candidate.get("cleanup_payload")
        if cached is not None and _sha(cached) != _sha(candidate_payload):
            return "cleanup_event_body_conflict"
        candidate["cleanup_payload"] = candidate_payload
        if evidence_changed:
            # Evidence persistence is not send permission.  Preserve the exact
            # domain phase and require a later complete scan for a grant.
            group["canonical_candidate"] = candidate
            group["canonical_evidence_changed"] = True
            return None
        candidate_event = {
            "runtime_seq": 2 if kind == "execute" else 1,
            "type": "cleanup_confirmed",
            "payload": candidate_payload,
        }
        if candidate.get("cleanup_event") is not None \
                and _sha(candidate["cleanup_event"]) != _sha(candidate_event):
            return "cleanup_event_body_conflict"
        if (
            candidate.get("cleanup_confirmed") is not True
            and candidate.get("status") in {"done", "needs_attention"}
            and (kind != "execute" or has_execute_terminal_predecessor(candidate))
            and isinstance(candidate.get("cleanup_event_key"), str)
            and candidate["cleanup_event_key"]
        ):
            post_status = candidate["status"]
            candidate.update(
                status="cleanup_event_pending",
                cleanup_event=candidate_event,
                cleanup_post_event_status=post_status,
                retry_after=0,
            )
            if kind == "decide":
                candidate["cleanup_retry_after"] = 0
        if kind != "execute" or has_execute_terminal_predecessor(candidate):
            group["canonical_candidate"] = candidate
        else:
            # The exact candidate is not sendable until its own predecessor is
            # durable.  A later scan may arbitrate newly available proof.
            return None
    event = {
        "runtime_seq": 2 if kind == "execute" else 1,
        "type": "cleanup_confirmed",
        "payload": payload,
    }
    if any(
        _sha(raw["cleanup_event"]) != _sha(event) or not raw.get("cleanup_event_key")
        for raw in raws if "cleanup_event" in raw
    ):
        return "cleanup_event_body_conflict"
    resolved = [raw for raw in raws if raw.get("cleanup_confirmed") is True]
    if any(not _confirmed_archive_matches(raw, str(kind), event) for raw in resolved):
        return "cleanup_resolved_receipt_conflict"
    if canonical is not None and canonical.get("cleanup_confirmed") is not True and resolved:
        return "cleanup_confirmed_phase_conflict"

    first = records[0]
    metadata = first["metadata"]
    if kind == "execute":
        terminal = [raw for raw in raws if raw.get("runtime_terminal_recorded") is True]
        if (terminal and (
                not all(has_execute_terminal_predecessor(
                    raw, journal_seq=2 if raw.get("cleanup_confirmed") is True else 1,
                ) for raw in terminal)
                or any(raw["runtime_event"] != terminal[0]["runtime_event"]
                       or raw["runtime_terminal_key"] != terminal[0]["runtime_terminal_key"]
                       for raw in terminal))):
            return "cleanup_terminal_authority_conflict"
        normalized_observation = copy.deepcopy(observation)
        normalized_observation["attempts"] = sorted(
            normalized_observation["attempts"], key=lambda item: item["attempt_id"],
        )
        authority_sha256 = _sha(
            [normalized_observation, terminal[0]["runtime_event"], terminal[0]["runtime_terminal_key"]],
        ) if terminal else _sha(normalized_observation)
    else:
        normalized_observation = copy.deepcopy(observation)
        normalized_observation["attempts"] = sorted(
            normalized_observation["attempts"], key=lambda item: item["attempt_id"],
        )
        authority_sha256 = _sha(normalized_observation)
    if existing is None or "cleanup_event" not in existing:
        return None
    expected = {
        "execution_id": raws[0]["execution_id"],
        "project_id": metadata[0],
        "kind": kind,
        "step_id": metadata[1],
        "project_epoch": metadata[2],
        "generation": metadata[3],
        "lease_expires_at": metadata[4],
        "knowledge_revision": metadata[5],
        "planning_revision": metadata[6],
        "event_seq": metadata[7],
        "snapshot_sha256": metadata[8],
        "attempt_ids": sorted(attempts_by_id),
        "authority_sha256": authority_sha256,
        "cleanup_event": event,
    }
    if any(existing.get(field) != value for field, value in expected.items()):
        return "cleanup_frozen_authority_changed"
    return None


def _materialize_delivery_records(
    *, step_store, decision_store, linux_store, delivery_store, active_execution_ids, scan: CleanupScan,
) -> None:
    groups: dict[str, dict[str, object]] = {}
    global_attempt_owner: dict[str, str] = {}
    canonical_execution_ids: set[str] = set()
    misplaced_execution_ids: set[str] = set()
    blocked_execution_ids: set[str] = set()
    invalid_canonical_records: list[tuple[str, object, dict, str]] = []
    execution_kinds: dict[str, set[str]] = {}
    stores = (("execute", step_store), ("decide", decision_store))
    journal_roots = tuple((kind, store.root) for kind, store in stores)
    journal_stores = tuple(store for _kind, store in stores)
    paths = []
    complete_scan = True
    for kind, store in stores:
        try:
            paths.extend((kind, path, store) for path in _recovery_json_paths(store.root))
        except OSError:
            complete_scan = False
    inventory: list[tuple[str, Path, str]] = []
    for kind, path, store in paths:
        archived = _is_archive(path)
        try:
            raw, digest = _read_journal(path, kind=kind)
        except (OSError, UnicodeError, *_JOURNAL_ERRORS):
            complete_scan = False
            continue
        inventory.append((kind, path, digest))
        if type(raw) is not dict:
            complete_scan = False
            continue
        execution_id = raw.get("execution_id")
        valid_execution_id = _strict_execution_id(execution_id)
        cleanup_evidence = has_cleanup_evidence(raw)
        owner_execution_ids = (
            _cleanup_owner_execution_ids(raw, kind) if cleanup_evidence else set()
        )
        if valid_execution_id:
            # Digest-valid recognized owners are independently trustworthy even
            # when the source later fails observation or cached-body validation.
            blocked_execution_ids.update(owner_execution_ids - {execution_id})
        elif cleanup_evidence:
            blocked_execution_ids.update(owner_execution_ids)
        if archived:
            classifiable_archive = _archive_is_classifiable(raw, kind)
            inspected_malformed_identity = (
                not valid_execution_id
                and cleanup_evidence
                and _strict_identifier(raw.get("project_id"))
                and (kind != "execute" or _strict_identifier(raw.get("step_id")))
            )
            if not classifiable_archive and not inspected_malformed_identity:
                complete_scan = False
                blocked_execution_ids.update(owner_execution_ids)
                if valid_execution_id:
                    blocked_execution_ids.add(execution_id)
                continue
        else:
            project_id = raw.get("project_id")
            step_id = raw.get("step_id")
            key = (
                (project_id, step_id) if kind == "execute" else (project_id,)
            )
            valid_key = all(_strict_identifier(item) for item in key)
            try:
                expected_path = store._path(*key) if valid_key else None
            except (UnicodeError, ValueError, TypeError):
                expected_path = None
            if expected_path is None or path != expected_path:
                complete_scan = False
                blocked_execution_ids.update(owner_execution_ids)
                if valid_execution_id:
                    misplaced_execution_ids.add(execution_id)
                    blocked_execution_ids.add(execution_id)
                continue
            if not valid_execution_id and not _is_preclaim_without_execution(raw):
                # A missing identity is genuinely unknown on this very scan;
                # an explicit malformed identity is isolated per canonical key.
                if "execution_id" not in raw:
                    complete_scan = False
                try:
                    isolated = _isolate_invalid_canonical(
                        store, path, digest, raw=raw, kind=kind,
                    )
                except (UnicodeError, ValueError, AttributeError):
                    isolated = None
                if isolated is None:
                    complete_scan = False
                else:
                    isolated_path, fence_digest = isolated
                    inventory[-1] = (kind, isolated_path, digest)
                    inventory.append((kind, path, fence_digest))
                    scan.changed += 1
                continue
            validated = store.load(*key)
            if type(validated) is not dict or validated != raw:
                # Distinguish a concurrently changing inventory from a fully
                # inspected but semantically rejected checkpoint. The latter
                # fences every trusted identity it exposes without becoming an
                # unrelated-record denial primitive.
                try:
                    _current, current_digest = _read_journal(path, kind=kind)
                except (OSError, UnicodeError, *_JOURNAL_ERRORS):
                    complete_scan = False
                else:
                    if current_digest != digest:
                        complete_scan = False
                blocked_execution_ids.update(owner_execution_ids)
                if valid_execution_id:
                    blocked_execution_ids.add(execution_id)
                continue
            if valid_execution_id:
                canonical_execution_ids.add(execution_id)
        if not valid_execution_id:
            continue
        if not _delivery_identity_is_valid(raw, kind):
            # Every classifiable source identity participates in the fence.
            # Owner-bound identities are independent of a malformed or even
            # contradictory top-level UUID, so fence both rather than letting
            # either identity hide the other's unresolved attempt.
            blocked_execution_ids.add(execution_id)
            blocked_execution_ids.update(owner_execution_ids)
            if not archived:
                invalid_canonical_records.append((execution_id, store, raw, digest))
            continue
        execution_kinds.setdefault(execution_id, set()).add(kind)
        observation = raw.get("cleanup_observation")
        if observation is None and not _has_cleanup_delivery_state(raw):
            continue
        group = groups.setdefault(execution_id, {
            "kind": kind, "records": [], "attempts": {}, "attempt_sets": [],
            "contradiction": None, "resolved": [], "canonical_attempt_set": None,
            "canonical_candidate": None, "canonical_evidence_changed": False,
            "legacy_observation": False,
        })
        if "cleanup_confirmed" in raw and type(raw["cleanup_confirmed"]) is not bool:
            group["contradiction"] = "cleanup_confirmation_unreadable"
            continue
        if observation is None:
            group["contradiction"] = "cleanup_observation_missing"
            continue
        if raw.get("cleanup_delivery_blocked") is True:
            group["contradiction"] = "cleanup_source_delivery_blocked"
        if group["kind"] != kind:
            group["contradiction"] = "cleanup_execution_kind_conflict"
            continue
        try:
            validate_cleanup_observation(observation)
        except _JOURNAL_ERRORS:
            group["contradiction"] = "cleanup_observation_contradictory"
            continue
        if observation.get("version") != 2:
            # Legacy observations have no attempt IDs to compare with a v2 history.
            group["legacy_observation"] = True
            continue
        cached_payload = raw.get("cleanup_payload")
        if cached_payload is not None and _sha(cached_payload) != _sha(cleanup_payload(observation)):
            group["contradiction"] = "cleanup_event_body_conflict"
            continue
        if not _observation_owner_bound(raw, kind, observation):
            # This group contradiction fences the top-level execution through
            # attention. Separately fence every other trusted owner identity.
            blocked_execution_ids.update(owner_execution_ids - {execution_id})
            group["contradiction"] = "cleanup_attempt_owner_binding_mismatch"
            continue
        metadata = (
            raw.get("project_id"), raw.get("step_id") if kind == "execute" else None,
            raw.get("project_epoch"), raw.get("generation"), raw.get("lease_expires_at"),
            raw.get("knowledge_revision") if kind == "decide" else None,
            raw.get("planning_revision") if kind == "decide" else None,
            raw.get("event_seq") if kind == "decide" else None,
            raw.get("snapshot_sha256") if kind == "decide" else None,
        )
        if not (
            isinstance(metadata[0], str) and metadata[0]
            and (kind == "decide" or isinstance(metadata[1], str) and metadata[1])
            and type(metadata[2]) is int and metadata[2] >= 0
            and type(metadata[3]) is int and metadata[3] >= 1
            and isinstance(metadata[4], str) and metadata[4]
            and (
                kind == "execute"
                or all(type(metadata[index]) is int and metadata[index] >= 0 for index in (5, 6, 7))
                and isinstance(metadata[8], str) and len(metadata[8]) == 64
            )
        ):
            group["contradiction"] = "cleanup_execution_identity_unreadable"
            continue
        records = group["records"]
        assert isinstance(records, list)
        if records and records[0]["metadata"] != metadata:
            group["contradiction"] = "cleanup_execution_identity_conflict"
            continue
        records.append({
            "raw": raw,
            "metadata": metadata,
            "path": path,
            "store": store,
            "digest": digest,
        })
        attempt_sets = group["attempt_sets"]
        assert isinstance(attempt_sets, list)
        attempts_in_record = frozenset(item["attempt_id"] for item in observation["attempts"])
        attempt_sets.append(attempts_in_record)
        if raw.get("cleanup_confirmed") is True:
            group["resolved"].append((raw, attempts_in_record))
        if not archived:
            if group["canonical_attempt_set"] is not None:
                group["contradiction"] = "cleanup_execution_identity_conflict"
            group["canonical_attempt_set"] = attempts_in_record
        attempts = group["attempts"]
        assert isinstance(attempts, dict)
        for attempt in observation["attempts"]:
            attempt_id = attempt["attempt_id"]
            prior_execution = global_attempt_owner.get(attempt_id)
            if prior_execution is not None and prior_execution != execution_id:
                group["contradiction"] = "cleanup_attempt_reused"
                other = groups.get(prior_execution)
                if other is not None:
                    other["contradiction"] = "cleanup_attempt_reused"
                continue
            global_attempt_owner[attempt_id] = execution_id
            prior = attempts.get(attempt_id)
            if prior is None:
                attempts[attempt_id] = copy.deepcopy(attempt)
                continue
            if prior["owner_digest"] != attempt["owner_digest"] or prior["owner_parts"] != attempt["owner_parts"]:
                group["contradiction"] = "cleanup_attempt_owner_conflict"
            elif prior["state"] == "complete" and attempt["state"] == "complete" and prior != attempt:
                group["contradiction"] = "cleanup_attempt_evidence_conflict"
            elif attempt["state"] == "complete" or (prior["state"], attempt["state"]) == ("pending", "observed"):
                attempts[attempt_id] = copy.deepcopy(attempt)

    for execution_id, store, raw, digest in invalid_canonical_records:
        scan.canonical_conflicts.add(execution_id)
        if execution_id in active_execution_ids:
            continue
        blocked = dict(
            raw,
            status="needs_attention",
            reason="cleanup_execution_identity_unreadable",
            cleanup_delivery_blocked=True,
        )
        if blocked == raw:
            continue
        try:
            if store.save_if_digest(blocked, digest):
                scan.changed += 1
                complete_scan = False
        except (UnicodeError, KeyError, AttributeError, *_JOURNAL_ERRORS):
            # Semantic serialization failures fence this record but must not
            # hide a publication durability failure.
            pass

    # A visible rename is not publication authority until its containing
    # journal directory has crossed a successful durability barrier.
    for _kind, root in journal_roots:
        fsync_directory_if_supported(root)

    root_order = {root: index for index, (_kind, root) in enumerate(journal_roots)}
    inventory.sort(key=lambda item: (root_order[item[1].parent], item[1]))
    journal_inventory = tuple(inventory)
    deferred_execution_ids: set[str] = set()
    for execution_id in blocked_execution_ids - set(groups):
        # Malformed canonical bytes are preserved and fence their execution,
        # but never become content for an attention outbox.
        scan.canonical_conflicts.add(execution_id)
    for execution_id, group in groups.items():
        if execution_id in active_execution_ids:
            continue
        outbox, outbox_digest, authority_revision = \
            delivery_store.load_authority_state(
                execution_id, require_durable=True,
            )
        if authority_revision is None:
            if execution_id in canonical_execution_ids:
                scan.canonical_conflicts.add(execution_id)
            continue
        preserved_unserializable = (
            outbox is not None
            and outbox.get("reason") == "cleanup_proof_import_unserializable"
            and execution_id in canonical_execution_ids
        )
        if preserved_unserializable:
            # This disposition means the exact canonical bytes could not be
            # serialized. Never route them through any later conflict writer.
            scan.canonical_preserved.add(execution_id)
            scan.canonical_conflicts.add(execution_id)
            continue
        contradiction = group["contradiction"]
        if contradiction is None and len(execution_kinds.get(execution_id, ())) > 1:
            contradiction = "cleanup_execution_kind_conflict"
        if execution_id in blocked_execution_ids:
            if execution_id in canonical_execution_ids:
                scan.canonical_conflicts.add(execution_id)
            continue
        if contradiction is None and execution_id in misplaced_execution_ids:
            contradiction = "cleanup_canonical_path_mismatch"
        attempt_sets = group["attempt_sets"]
        ordered_sets = sorted(set(attempt_sets), key=lambda item: (len(item), sorted(item)))
        if contradiction is None and group["legacy_observation"] and ordered_sets:
            contradiction = "cleanup_legacy_attempt_history_conflict"
        if contradiction is None and any(not earlier <= later for earlier, later in zip(ordered_sets, ordered_sets[1:])):
            contradiction = "cleanup_attempt_history_incomparable"
        canonical_set = group["canonical_attempt_set"]
        if contradiction is None and canonical_set is not None and canonical_set != ordered_sets[-1]:
            contradiction = "cleanup_canonical_attempt_history_incomplete"
        resolved = group["resolved"]
        if contradiction is None and any(attempts != ordered_sets[-1] for _, attempts in resolved):
            contradiction = "cleanup_resolved_attempt_history_incomplete"
        if (contradiction is None and ordered_sets
                and execution_id in canonical_execution_ids):
            scan.canonical_arbitrated.add(execution_id)
            contradiction = _canonical_authority_conflict(
                group, outbox, linux_store,
            )
        if contradiction is not None:
            if not preserved_unserializable:
                scan.changed += int(_delivery_attention(
                    delivery_store, execution_id, str(contradiction),
                ))
            if execution_id in canonical_execution_ids:
                scan.canonical_conflicts.add(execution_id)
            continue
        candidate = group.get("canonical_candidate")
        canonical_record = None
        canonical_changed = False
        if candidate is not None:
            canonical_record = next(
                item for item in group["records"] if not _is_archive(item["path"])
            )
            if candidate != canonical_record["raw"]:
                try:
                    canonical_changed = bool(canonical_record["store"].save_if_digest(
                        candidate, canonical_record["digest"],
                    ))
                except (UnicodeError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
                    # Serialization failures (including escaped lone surrogates)
                    # fence only this execution. The original source bytes stay
                    # canonical and no later fallback importer may rewrite them.
                    scan.canonical_conflicts.add(execution_id)
                    scan.canonical_preserved.add(execution_id)
                    scan.changed += int(_delivery_attention(
                        delivery_store,
                        execution_id,
                        "cleanup_proof_import_unserializable",
                    ))
                    continue
                scan.changed += int(canonical_changed)
                if not canonical_changed:
                    continue
        if candidate is not None and canonical_record is not None:
            due_field = "retry_after" if group["kind"] == "execute" else "cleanup_retry_after"
            due_value = candidate.get(due_field)
            if (
                candidate.get("status") == "cleanup_event_pending"
                and (not isinstance(due_value, (int, float)) or not math.isfinite(due_value))
            ):
                blocked = dict(
                    candidate,
                    status="needs_attention",
                    reason="cleanup_retry_deadline_unreadable",
                    cleanup_delivery_blocked=True,
                )
                if canonical_record["store"].save_if_digest(
                    blocked, canonical_record["digest"],
                ):
                    scan.changed += 1
                scan.canonical_conflicts.add(execution_id)
                continue
        if (
            complete_scan
            and not canonical_changed
            and execution_id in canonical_execution_ids
            and candidate is not None
            and group.get("canonical_evidence_changed") is not True
            and candidate.get("status") == "cleanup_event_pending"
            and candidate.get("cleanup_confirmed") is not True
            and canonical_record is not None
            and (outbox is None or outbox.get("status") == "pending")
        ):
            canonical_path = canonical_record["path"]
            try:
                current, canonical_digest = _read_journal(
                    canonical_path, kind=str(group["kind"]),
                )
                if current != candidate:
                    raise ValueError("canonical checkpoint changed during scan")
                due_at = (
                    candidate.get("retry_after")
                    if group["kind"] == "execute"
                    else candidate.get("cleanup_retry_after")
                )
                if not isinstance(due_at, (int, float)) or not math.isfinite(due_at):
                    raise ValueError("invalid canonical cleanup deadline")
                outbox_path = delivery_store._path(execution_id)
                frozen = {
                    "execution_id": candidate.get("execution_id"),
                    "project_id": candidate.get("project_id"),
                    "step_id": candidate.get("step_id") if group["kind"] == "execute" else None,
                    "project_epoch": candidate.get("project_epoch"),
                    "generation": candidate.get("generation"),
                    "cleanup_event_key": candidate.get("cleanup_event_key"),
                    "cleanup_event": candidate.get("cleanup_event"),
                    "cleanup_confirmed": candidate.get("cleanup_confirmed"),
                }
                scan.canonical_authorized[execution_id] = CanonicalCleanupGrant(
                    execution_id=execution_id,
                    project_id=candidate["project_id"],
                    step_id=(candidate.get("step_id") if group["kind"] == "execute" else None),
                    kind=str(group["kind"]),
                    due_at=float(due_at),
                    canonical_path=canonical_path,
                    canonical_digest=canonical_digest,
                    frozen_sha256=_sha(frozen),
                    journal_roots=journal_roots,
                    journal_inventory=journal_inventory,
                    journal_stores=journal_stores,
                    outbox_path=outbox_path,
                    outbox_digest=outbox_digest,
                    outbox_status=(outbox.get("status") if outbox is not None else None),
                    authority_revision=authority_revision,
                    store=canonical_record["store"],
                    linux_store=linux_store,
                    delivery_store=delivery_store,
                )
            except (OSError, UnicodeError, *_JOURNAL_ERRORS):
                pass
        if not complete_scan or execution_id in canonical_execution_ids:
            continue
        records = group["records"]
        attempts_by_id = group["attempts"]
        if not records or not attempts_by_id:
            continue
        first = records[0]
        metadata = first["metadata"]
        kind = group["kind"]
        store = first["store"]
        canonical_path = store._path(metadata[0], metadata[1]) if kind == "execute" else store._path(metadata[0])
        if _canonical_path_occupied(canonical_path):
            continue
        attempts = [attempts_by_id[key] for key in sorted(attempts_by_id)]
        supervisors = {item["supervisor_id"] for item in attempts if item["state"] == "complete"}
        observation = {
            "version": 2,
            "attempts": attempts,
            "process_count": len(attempts),
            "confirmed_count": sum(item["state"] == "complete" for item in attempts),
            "confirmed_empty": all(
                item["state"] == "complete" and item["processes_remaining"] == 0
                and item["reaped"] is True for item in attempts
            ),
            "pipes_drained": all(item["pipes_drained"] is True for item in attempts),
            "supervisor_id": next(iter(supervisors)) if len(supervisors) == 1 else None,
        }
        try:
            validate_cleanup_observation(observation)
            reconcile_linux_cleanup_observation(observation, linux_store)
        except _JOURNAL_ERRORS:
            scan.changed += int(_delivery_attention(
                delivery_store, execution_id, "cleanup_merged_evidence_contradictory",
            ))
            continue
        payload = (
            cleanup_payload(observation)
            if _all_linux_complete_records_present(observation, linux_store)
            else None
        )
        if not is_linux_cleanup_payload(payload):
            continue
        raws = [item["raw"] for item in records]
        raw_keys = [raw["cleanup_event_key"] for raw in raws if "cleanup_event_key" in raw]
        if any(type(key) is not str or not key or len(key) > 128 for key in raw_keys) or len(set(raw_keys)) > 1:
            scan.changed += int(_delivery_attention(delivery_store, execution_id, "cleanup_event_key_conflict"))
            continue
        key = raw_keys[0] if raw_keys else None
        if kind == "execute":
            terminal = [raw for raw in raws if raw.get("runtime_terminal_recorded") is True]
            if (not terminal or not all(has_execute_terminal_predecessor(
                    raw, journal_seq=2 if raw.get("cleanup_confirmed") is True else 1,
                ) for raw in terminal)
                    or any(raw["runtime_event"] != terminal[0]["runtime_event"]
                           or raw["runtime_terminal_key"] != terminal[0]["runtime_terminal_key"]
                           for raw in terminal)):
                scan.changed += int(_delivery_attention(
                    delivery_store, execution_id, "cleanup_terminal_authority_conflict",
                ))
                continue
            runtime_seq = 2
        else:
            runtime_seq = 1
        event = {"runtime_seq": runtime_seq, "type": "cleanup_confirmed", "payload": payload}
        frozen_sources = [raw for raw in raws if "cleanup_event" in raw]
        if any(_sha(raw["cleanup_event"]) != _sha(event) or not raw.get("cleanup_event_key")
               for raw in frozen_sources):
            scan.changed += int(_delivery_attention(
                delivery_store, execution_id, "cleanup_event_body_conflict",
            ))
            continue
        if any(not _confirmed_archive_matches(raw, kind, event) for raw, _ in resolved):
            scan.changed += int(_delivery_attention(
                delivery_store, execution_id, "cleanup_resolved_receipt_conflict",
            ))
            continue
        existing = outbox
        if resolved and existing is None:
            continue
        attempt_ids = sorted(attempts_by_id)
        if existing is not None and existing.get("status") == "needs_attention":
            continue
        sources = tuple((item["path"], item["digest"]) for item in records)
        authority_sha256 = _sha([observation, terminal[0]["runtime_event"], terminal[0]["runtime_terminal_key"]]
                                if kind == "execute" else observation)
        sources_sha256 = _sha([(path.name, digest) for path, digest in sources])
        pending = {
            "version": 1,
            "execution_id": execution_id,
            "project_id": metadata[0],
            "kind": kind,
            "step_id": metadata[1],
            "project_epoch": metadata[2],
            "generation": metadata[3],
            "lease_expires_at": metadata[4],
            "knowledge_revision": metadata[5],
            "planning_revision": metadata[6],
            "event_seq": metadata[7],
            "snapshot_sha256": metadata[8],
            "status": "pending",
            "attempt_ids": attempt_ids,
            "authority_sha256": authority_sha256,
            "sources_sha256": sources_sha256,
            "cleanup_event_key": key or (existing["cleanup_event_key"] if existing else uuid.uuid4().hex),
            "cleanup_event": event,
            "retry_after": (
                existing["retry_after"]
                if existing and existing["status"] in {"pending", "suspended"}
                else 0
            ),
            "last_status_code": existing["last_status_code"] if existing else None,
            "suspension_reason": None,
        }
        if existing is not None:
            if any(existing[field] != pending[field] for field in _FROZEN_DELIVERY_FIELDS
                   if field != "sources_sha256"):
                scan.changed += int(_delivery_attention(delivery_store, execution_id, "cleanup_frozen_authority_changed"))
                continue
            if existing["status"] == "delivered":
                continue
            if resolved:
                if outbox_digest is not None:
                    scan.changed += int(delivery_store.save_if_digest(dict(
                        existing, status="delivered", retry_after=0, suspension_reason=None,
                    ), outbox_digest))
                continue
            if existing["sources_sha256"] != sources_sha256:
                continue
        if existing != pending:
            try:
                changed = (
                    delivery_store.save_if_absent(pending)
                    if existing is None
                    else outbox_digest is not None
                    and delivery_store.save_if_digest(pending, outbox_digest)
                )
            except (UnicodeError, ValueError):
                # A valid bounded journal can still describe enough attempts to
                # exceed the smaller outbox bound. Preserve the source bytes and
                # fence only this execution with the bounded attention shape.
                changed = _delivery_attention(
                    delivery_store, execution_id, "cleanup_delivery_oversized",
                )
            scan.changed += int(changed)
            deferred_execution_ids.add(execution_id)
            continue
        if outbox_digest is None:
            continue
        scan.authorized[execution_id] = ArchiveCleanupCapability(
            execution_id=execution_id,
            frozen_sha256=_sha({field: pending[field] for field in _FROZEN_DELIVERY_FIELDS}),
            journal_roots=journal_roots,
            journal_inventory=journal_inventory,
            journal_stores=journal_stores,
            canonical_path=canonical_path,
            outbox_path=delivery_store._path(execution_id),
            outbox_digest=outbox_digest,
            outbox_status="pending",
            authority_revision=authority_revision,
            observation=observation,
            linux_store=linux_store,
            delivery_store=delivery_store,
        )
    for record, outbox_digest in delivery_store.pending_with_digests():
        if (
            record["execution_id"] not in scan.authorized
            and record["execution_id"] not in canonical_execution_ids
            and record["execution_id"] not in deferred_execution_ids
        ):
            scan.changed += int(delivery_store.suspend(
                record,
                "cleanup_evidence_incomplete_or_changed",
                expected_sha256=outbox_digest,
            ))
