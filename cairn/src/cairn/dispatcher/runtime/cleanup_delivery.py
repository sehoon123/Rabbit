from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
import threading
import time
from typing import Any

from cairn.dispatcher.protocol.client import CairnClient, DecisionIdentity, ExecuteIdentity
from cairn.dispatcher.runtime.cleanup_recovery import ArchiveCleanupCapability
from cairn.dispatcher.runtime.fs import (
    fsync_directory_if_supported,
    load_unique_json,
    read_bounded_regular_file,
    RecoveryNamespaceLock,
    restrict_private_directory,
)


_MAX_DELIVERY_BYTES = 64 * 1024


def _read_delivery(path: Path) -> object:
    return load_unique_json(
        read_bounded_regular_file(path, minimum=2, maximum=_MAX_DELIVERY_BYTES),
    )


class CleanupDeliveryStore:
    """Atomic execution-scoped cleanup-only delivery records.

    These records contain no runnable worker, provider, SDK-finish, domain, commit,
    apply, or release payload. They are the sole mutable output of archive scanning.
    """

    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        restrict_private_directory(root)
        self._lock = threading.RLock()
        self._namespace_lock = RecoveryNamespaceLock(root)

    def _path(self, execution_id: str) -> Path:
        if not isinstance(execution_id, str) or not execution_id:
            raise ValueError("invalid cleanup delivery execution")
        encoded = execution_id.encode("utf-8", errors="strict")
        return self.root / (hashlib.sha256(encoded).hexdigest() + ".json")

    def _quarantine_path(self, execution_id: str, digest: str) -> Path:
        if not _is_hex(digest, 64):
            raise ValueError("invalid cleanup delivery digest")
        return self.root / f".cleanup-delivery-{self._path(execution_id).stem}-{digest}.frozen"

    def _suspension_path(self, execution_id: str, digest: str) -> Path:
        if not _is_hex(digest, 64):
            raise ValueError("invalid cleanup delivery digest")
        return self.root / f".cleanup-delivery-{self._path(execution_id).stem}-{digest}.suspended"

    def _authority_revision_path(self, execution_id: str) -> Path:
        return self.root / f".cleanup-delivery-{self._path(execution_id).stem}.authority"

    def _read_authority_revision_locked(self, execution_id: str) -> int:
        try:
            encoded = read_bounded_regular_file(
                self._authority_revision_path(execution_id), minimum=1, maximum=4096,
            )
        except FileNotFoundError:
            return 0
        if (
            not encoded.isdigit()
            or len(encoded) > 1 and encoded.startswith(b"0")
        ):
            raise ValueError("invalid cleanup delivery authority revision")
        return int(encoded)

    def authority_revision(self, execution_id: str) -> int | None:
        """Return durable monotonic send authority, or fail closed if unreadable."""
        with self._lock:
            try:
                return self._read_authority_revision_locked(execution_id)
            except (OSError, ValueError):
                return None

    def _advance_authority_revision_locked(self, execution_id: str) -> int:
        revision = self._read_authority_revision_locked(execution_id) + 1
        descriptor, temporary = tempfile.mkstemp(
            prefix=".cleanup-authority-", dir=self.root,
        )
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(str(revision).encode("ascii"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self._authority_revision_path(execution_id))
            fsync_directory_if_supported(self.root)
            return revision
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def _has_preserved_copy(self, path: Path, digest: str, *, label: str) -> bool:
        try:
            encoded = read_bounded_regular_file(
                path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
            )
        except FileNotFoundError:
            return False
        if hashlib.sha256(encoded).hexdigest() != digest:
            raise ValueError(f"cleanup delivery {label} digest mismatch")
        return True

    def _has_quarantine(self, execution_id: str, digest: str) -> bool:
        return self._has_preserved_copy(
            self._quarantine_path(execution_id, digest), digest,
            label="quarantine",
        )

    def _has_suspension(self, execution_id: str, digest: str) -> bool:
        return self._has_preserved_copy(
            self._suspension_path(execution_id, digest), digest,
            label="suspension",
        )

    @staticmethod
    def _unreadable(execution_id: str) -> dict[str, Any]:
        return {
            "version": 1, "execution_id": execution_id,
            "status": "needs_attention", "reason": "cleanup_delivery_unreadable",
        }

    def load(self, execution_id: str) -> dict[str, Any] | None:
        value, _digest = self.load_with_digest(execution_id)
        return value

    def load_with_digest(
        self,
        execution_id: str,
        *,
        require_durable: bool = False,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Load one bounded outbox and the digest of the exact decoded bytes."""
        path = self._path(execution_id)
        with self._lock:
            try:
                path.lstat()
            except FileNotFoundError:
                return None, None
            except OSError:
                return self._unreadable(execution_id), None
            try:
                encoded = read_bounded_regular_file(
                    path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
                )
                digest = hashlib.sha256(encoded).hexdigest()
                value = load_unique_json(encoded)
                self._validate(value, execution_id)
                if self._has_quarantine(execution_id, digest):
                    return {
                        "version": 1,
                        "execution_id": execution_id,
                        "status": "needs_attention",
                        "reason": "cleanup_delivery_quarantined",
                    }, None
                if self._has_suspension(execution_id, digest):
                    return dict(
                        value,
                        status="suspended",
                        suspension_reason="cleanup_evidence_incomplete_or_changed",
                    ), digest
            except (OSError, UnicodeError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
                return self._unreadable(execution_id), None
            if require_durable:
                fsync_directory_if_supported(self.root)
            return value, digest

    def load_authority_state(
        self,
        execution_id: str,
        *,
        require_durable: bool = False,
    ) -> tuple[dict[str, Any] | None, str | None, int | None]:
        """Load effective outbox state and its independent monotonic authority."""
        with self._lock:
            value, digest = self.load_with_digest(
                execution_id, require_durable=require_durable,
            )
            try:
                revision = self._read_authority_revision_locked(execution_id)
            except (OSError, ValueError):
                revision = None
            return value, digest, revision

    @staticmethod
    def _crosses_suspension_boundary(current_status: object, new_status: object) -> bool:
        return (current_status == "suspended") != (new_status == "suspended")

    def save(self, value: dict[str, Any]) -> bool:
        with self._lock, self._namespace_lock:
            current, _digest = self.load_with_digest(value.get("execution_id"))
            if self._crosses_suspension_boundary(
                current.get("status") if current is not None else None,
                value.get("status"),
            ):
                self._advance_authority_revision_locked(value["execution_id"])
            return self._save_locked(value)

    def save_if_absent(self, value: dict[str, Any]) -> bool:
        """Atomically publish an initial outbox without replacing any path."""
        persisted, encoded = self._encode(value)
        path = self._path(persisted["execution_id"])
        with self._lock, self._namespace_lock:
            descriptor, temporary = tempfile.mkstemp(
                prefix=".cleanup-delivery-", dir=self.root,
            )
            try:
                with os.fdopen(descriptor, "wb") as handle:
                    handle.write(encoded)
                    handle.flush()
                    os.fsync(handle.fileno())
                try:
                    os.link(temporary, path)
                except FileExistsError:
                    return False
                fsync_directory_if_supported(self.root)
                return True
            finally:
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass

    def save_if_digest(self, value: dict[str, Any], expected_sha256: str) -> bool:
        """Return success only when the exact outbox bytes are still current."""
        path = self._path(value.get("execution_id"))
        with self._lock, self._namespace_lock:
            try:
                encoded = read_bounded_regular_file(
                    path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
                )
                current = load_unique_json(encoded)
                self._validate(current, value["execution_id"])
            except (OSError, UnicodeError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
                return False
            if hashlib.sha256(encoded).hexdigest() != expected_sha256:
                return False
            if self._has_quarantine(value["execution_id"], expected_sha256):
                return False
            suspension = self._suspension_path(
                value["execution_id"], expected_sha256,
            )
            suspended = self._has_suspension(
                value["execution_id"], expected_sha256,
            )
            current_status = "suspended" if suspended else current.get("status")
            if self._crosses_suspension_boundary(current_status, value.get("status")):
                # Advance before either replacing suspended bytes or removing a
                # marker. A crash can conservatively invalidate grants, but an
                # old grant can never revive when resumable suspension clears.
                self._advance_authority_revision_locked(value["execution_id"])
            changed = self._save_locked(value)
            if suspended:
                suspension.unlink()
                fsync_directory_if_supported(self.root)
            return changed or suspended

    def _publish_preserved_copy_locked(
        self, execution_id: str, expected_sha256: str, preserved_path: Path,
    ) -> bool:
        path = self._path(execution_id)
        try:
            encoded = read_bounded_regular_file(
                path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
            )
        except (OSError, ValueError):
            return False
        if hashlib.sha256(encoded).hexdigest() != expected_sha256:
            return False
        created = False
        try:
            os.link(path, preserved_path)
            created = True
        except FileExistsError:
            pass
        preserved = read_bounded_regular_file(
            preserved_path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
        )
        if preserved != encoded:
            if created:
                preserved_path.unlink()
                fsync_directory_if_supported(self.root)
                return False
            raise ValueError("cleanup delivery preserved-copy digest collision")
        fsync_directory_if_supported(self.root)
        current = read_bounded_regular_file(
            path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
        )
        return hashlib.sha256(current).hexdigest() == expected_sha256

    def _publish_quarantine_locked(
        self, execution_id: str, expected_sha256: str,
    ) -> bool:
        return self._publish_preserved_copy_locked(
            execution_id, expected_sha256,
            self._quarantine_path(execution_id, expected_sha256),
        )

    def quarantine_if_digest(self, execution_id: str, expected_sha256: str) -> bool:
        """Publish a durable terminal fence while retaining exact canonical bytes."""
        with self._lock, self._namespace_lock:
            return self._publish_quarantine_locked(execution_id, expected_sha256)

    def suspend_if_digest(self, execution_id: str, expected_sha256: str) -> bool:
        """Publish a resumable digest-bound fence without terminal quarantine."""
        with self._lock, self._namespace_lock:
            suspension = self._suspension_path(execution_id, expected_sha256)
            if self._has_suspension(execution_id, expected_sha256):
                return self._publish_preserved_copy_locked(
                    execution_id, expected_sha256, suspension,
                )
            path = self._path(execution_id)
            try:
                encoded = read_bounded_regular_file(
                    path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
                )
            except (OSError, ValueError):
                return False
            if hashlib.sha256(encoded).hexdigest() != expected_sha256:
                return False
            # The revision is durable before the marker becomes visible, so a
            # retained pre-suspension capability is invalid immediately.
            self._advance_authority_revision_locked(execution_id)
            return self._publish_preserved_copy_locked(
                execution_id, expected_sha256, suspension,
            )

    def attention_if_digest(
        self, execution_id: str, reason: str, expected_sha256: str,
    ) -> bool:
        """Fence an outbox only after durably retaining its exact frozen bytes."""
        attention = {
            "version": 1,
            "execution_id": execution_id,
            "status": "needs_attention",
            "reason": reason,
        }
        self._encode(attention)
        with self._lock, self._namespace_lock:
            if not self._publish_quarantine_locked(execution_id, expected_sha256):
                return False
            # The quarantine is durable before the canonical full request is
            # replaced. A crash in this window remains visible to every loader.
            return self._save_locked(attention)

    def _load_preserved_bytes(
        self, path: Path, digest: str, *, label: str,
    ) -> bytes | None:
        try:
            encoded = read_bounded_regular_file(
                path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
            )
        except FileNotFoundError:
            return None
        if hashlib.sha256(encoded).hexdigest() != digest:
            raise ValueError(f"cleanup delivery {label} digest mismatch")
        return encoded

    def load_quarantined_bytes(
        self, execution_id: str, digest: str,
    ) -> bytes | None:
        """Return exact retained outbox bytes for operator recovery."""
        return self._load_preserved_bytes(
            self._quarantine_path(execution_id, digest), digest,
            label="quarantine",
        )

    def load_suspended_bytes(
        self, execution_id: str, digest: str,
    ) -> bytes | None:
        """Return exact resumably suspended bytes while their marker exists."""
        return self._load_preserved_bytes(
            self._suspension_path(execution_id, digest), digest,
            label="suspension",
        )

    def _encode(self, value: dict[str, Any]) -> tuple[dict[str, Any], bytes]:
        persisted = dict(value)
        persisted["version"] = 1
        self._validate(persisted, persisted["execution_id"])
        encoded = json.dumps(
            persisted, ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")
        if len(encoded) > _MAX_DELIVERY_BYTES:
            raise ValueError("cleanup delivery exceeds its bounded size")
        return persisted, encoded

    def _save_locked(self, value: dict[str, Any]) -> bool:
        persisted, encoded = self._encode(value)
        path = self._path(persisted["execution_id"])
        try:
            current = _read_delivery(path)
        except (OSError, UnicodeError, ValueError, RecursionError):
            current = None
        if current == persisted:
            fsync_directory_if_supported(self.root)
            return False
        descriptor, temporary = tempfile.mkstemp(prefix=".cleanup-delivery-", dir=self.root)
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
            fsync_directory_if_supported(self.root)
            return True
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def pending_with_digests(self) -> list[tuple[dict[str, Any], str]]:
        records: list[tuple[dict[str, Any], str]] = []
        for path in sorted(self.root.glob("*.json")):
            try:
                encoded = read_bounded_regular_file(
                    path, minimum=2, maximum=_MAX_DELIVERY_BYTES,
                )
                value = load_unique_json(encoded)
                execution_id = value.get("execution_id") if type(value) is dict else None
                self._validate(value, execution_id)
                digest = hashlib.sha256(encoded).hexdigest()
                if (
                    self._path(execution_id) == path
                    and value["status"] == "pending"
                    and not self._has_quarantine(execution_id, digest)
                    and not self._has_suspension(execution_id, digest)
                ):
                    records.append((value, digest))
            except (OSError, UnicodeError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
                continue
        records.sort(key=lambda item: (item[0]["retry_after"], item[0]["execution_id"]))
        return records

    def pending(self) -> list[dict[str, Any]]:
        return [record for record, _digest in self.pending_with_digests()]

    def suspend(self, record: dict, reason: str, *, expected_sha256: str | None = None) -> bool:
        suspended = dict(record, status="suspended", suspension_reason=reason)
        if expected_sha256 is not None:
            try:
                return self.save_if_digest(suspended, expected_sha256)
            except ValueError:
                # A legal maximum-size pending record has no room for another
                # field. Preserve its canonical bytes behind a distinct,
                # digest-bound marker that a complete later scan may clear.
                return self.suspend_if_digest(
                    record["execution_id"], expected_sha256,
                )
        return self.save(suspended)

    @staticmethod
    def _validate(value: object, expected_execution_id: object) -> None:
        if type(value) is not dict or value.get("version") != 1:
            raise ValueError("invalid cleanup delivery")
        if value.get("execution_id") != expected_execution_id or not isinstance(expected_execution_id, str) or not expected_execution_id:
            raise ValueError("invalid cleanup delivery execution")
        status = value.get("status")
        if status == "needs_attention" and set(value) == {
            "version", "execution_id", "status", "reason",
        }:
            if not isinstance(value.get("reason"), str) or not value["reason"]:
                raise ValueError("invalid cleanup attention record")
            return
        required = {
            "version", "execution_id", "project_id", "kind", "step_id",
            "project_epoch", "generation", "lease_expires_at", "status",
            "knowledge_revision", "planning_revision", "event_seq", "snapshot_sha256",
            "attempt_ids", "authority_sha256", "sources_sha256",
            "cleanup_event_key", "cleanup_event", "retry_after",
            "last_status_code", "suspension_reason",
        }
        full_attention = status == "needs_attention" and set(value) == required | {"reason"}
        if (set(value) != required and not full_attention) or status not in {
            "pending", "delivered", "suspended", "needs_attention",
        }:
            raise ValueError("invalid cleanup delivery fields")
        if full_attention and (
            not isinstance(value["reason"], str) or not value["reason"]
        ):
            raise ValueError("invalid cleanup attention record")
        if value["kind"] not in {"execute", "decide"}:
            raise ValueError("invalid cleanup delivery kind")
        if value["kind"] == "execute":
            if not isinstance(value["step_id"], str) or any(
                value[field] is not None for field in (
                    "knowledge_revision", "planning_revision", "event_seq", "snapshot_sha256",
                )
            ):
                raise ValueError("invalid Execute cleanup delivery identity")
        if value["kind"] == "decide":
            if value["step_id"] is not None or any(
                type(value[field]) is not int or value[field] < 0
                for field in ("knowledge_revision", "planning_revision", "event_seq")
            ) or not isinstance(value["snapshot_sha256"], str) or len(value["snapshot_sha256"]) != 64:
                raise ValueError("invalid Decision cleanup delivery identity")
        if not isinstance(value["project_id"], str) or not value["project_id"]:
            raise ValueError("invalid cleanup delivery project")
        if type(value["project_epoch"]) is not int or value["project_epoch"] < 0 or type(value["generation"]) is not int or value["generation"] < 1:
            raise ValueError("invalid cleanup delivery identity")
        if not isinstance(value["lease_expires_at"], str) or not value["lease_expires_at"]:
            raise ValueError("invalid cleanup delivery lease")
        ids = value["attempt_ids"]
        if (type(ids) is not list or not ids or any(not _is_hex(item, 32) for item in ids)
                or ids != sorted(set(ids))):
            raise ValueError("invalid cleanup delivery attempts")
        if any(not _is_hex(value[field], 64) for field in ("authority_sha256", "sources_sha256")):
            raise ValueError("invalid cleanup delivery proof")
        if not isinstance(value["cleanup_event_key"], str) or not value["cleanup_event_key"] or len(value["cleanup_event_key"]) > 128:
            raise ValueError("invalid cleanup delivery key")
        event = value["cleanup_event"]
        expected_seq = 1 if value["kind"] == "decide" else 2
        if (type(event) is not dict or set(event) != {"runtime_seq", "type", "payload"}
                or event["type"] != "cleanup_confirmed" or type(event["runtime_seq"]) is not int
                or event["runtime_seq"] != expected_seq or cleanup_payload_from_event(event) is None):
            raise ValueError("invalid cleanup delivery event")
        if not isinstance(value["retry_after"], (int, float)) or not math.isfinite(value["retry_after"]):
            raise ValueError("invalid cleanup retry")
        if value["last_status_code"] is not None and type(value["last_status_code"]) is not int:
            raise ValueError("invalid cleanup response status")
        if status == "suspended":
            if not isinstance(value["suspension_reason"], str) or not value["suspension_reason"]:
                raise ValueError("invalid cleanup suspension")
        elif value["suspension_reason"] is not None:
            raise ValueError("unexpected cleanup suspension")


def cleanup_payload_from_event(event: dict[str, Any]) -> dict[str, object] | None:
    payload = event.get("payload")
    if type(payload) is not dict or set(payload) != {
        "supervisor_id", "processes_remaining", "reaped", "pipes_drained", "note",
    }:
        return None
    if payload.get("supervisor_id") != "linux-subreaper-v1" or payload.get("processes_remaining") != 0 or type(payload.get("processes_remaining")) is not int or payload.get("reaped") is not True or type(payload.get("pipes_drained")) is not bool or not isinstance(payload.get("note"), str):
        return None
    return payload


def _is_hex(value: object, length: int) -> bool:
    return type(value) is str and len(value) == length and all(ch in "0123456789abcdef" for ch in value)


def deliver_cleanup_record(
    client: CairnClient, store: CleanupDeliveryStore, execution_id: str,
    *, capability: ArchiveCleanupCapability | None = None,
) -> str:
    # Invocation spends scan authority before consulting any mutable state.
    if capability is None:
        record, _loaded_digest = store.load_with_digest(execution_id)
        if record is None:
            return "ineligible"
        if record.get("status") in {"suspended", "delivered"}:
            return record["status"]
        if record.get("status") != "pending":
            return "needs_attention"
        return "ineligible"
    if not capability.reserve():
        return "suspended"
    try:
        record, _loaded_digest = store.load_with_digest(execution_id)
        if record is None:
            return "ineligible"
        if record.get("status") in {"suspended", "delivered"}:
            return record["status"]
        if record.get("status") != "pending":
            return "needs_attention"
        if record["retry_after"] > time.time():
            return "ineligible"

        def save_result(updated: dict[str, Any]) -> bool:
            try:
                if not capability.revalidate(record):
                    return False
                return store.save_if_digest(updated, capability.outbox_digest)
            except (OSError, UnicodeError, ValueError, TypeError, KeyError):
                return False
            finally:
                capability.release_send_boundary()

        try:
            headers = {
                "X-Rabbit-Execution-Id": record["execution_id"],
                "X-Rabbit-Project-Epoch": str(record["project_epoch"]),
                "X-Rabbit-Generation": str(record["generation"]),
                "X-Rabbit-Lease-Expires-At": record["lease_expires_at"],
            }
            if record["kind"] == "execute":
                identity = ExecuteIdentity.from_headers(headers)
            else:
                headers.update({
                    "X-Rabbit-Knowledge-Revision": str(record["knowledge_revision"]),
                    "X-Rabbit-Planning-Revision": str(record["planning_revision"]),
                    "X-Rabbit-Event-Seq": str(record["event_seq"]),
                    "X-Rabbit-Snapshot-SHA256": record["snapshot_sha256"],
                })
                identity = DecisionIdentity.from_headers(headers)
                if not capability.revalidate(record):
                    return "suspended"
                # Historical authority lookup is outside the final send boundary.
                # Revalidate again immediately before POST and hold that later
                # boundary through the response CAS.
                capability.release_send_boundary()
                state_result = client.get_decision_state(record["project_id"], identity)
                if not capability.revalidate(record):
                    return "suspended"
                state = state_result.data if state_result.ok and not state_result.uncertain else None
                detail = state_result.data.get("detail") if type(state_result.data) is dict else None
                code = detail.get("code") if type(detail) is dict else None
                definitive = (
                    not state_result.uncertain
                    and (
                        state_result.status_code == 403
                        or 300 <= state_result.status_code < 400
                        or state_result.status_code == 409
                        and code in {
                            "UNRESOLVED_DECISION_AUTHORITY",
                            "STALE_DECISION_FENCE",
                            "STALE_DECISION_IDENTITY",
                        }
                    )
                )
                if definitive:
                    updated = dict(
                        record,
                        status="needs_attention",
                        reason=f"cleanup_authority_rejected:{code or ('forbidden' if state_result.status_code == 403 else 'redirect')}",
                        retry_after=0,
                        last_status_code=state_result.status_code,
                    )
                    save_result(updated)
                    return "needs_attention"
                if (
                    state is None or state.current
                    or state.status not in {
                        "succeeded", "failed", "rejected", "cancelled", "expired", "uncertain",
                    }
                ):
                    updated = dict(
                        record,
                        retry_after=time.time() + 5,
                        last_status_code=state_result.status_code,
                    )
                    save_result(updated)
                    return "pending"
            if not capability.revalidate(record):
                return "suspended"
            event = record["cleanup_event"]
            result = client.record_runtime_event(
                record["project_id"], identity, event["runtime_seq"], event["type"],
                event["payload"], record["cleanup_event_key"], single_attempt=True,
            )
        except Exception:
            save_result(dict(record, retry_after=time.time() + 5))
            return "pending"
        if result.ok:
            save_result(dict(
                record,
                status="delivered", retry_after=0, last_status_code=result.status_code,
                suspension_reason=None,
            ))
            return "delivered"
        if (
            result.status_code == 0 or result.uncertain or result.status_code >= 500
            or result.status_code == 409
            and type(result.data) is dict
            and (
                result.data.get("detail") == "CLEANUP_EXECUTION_ACTIVE"
                or record["kind"] == "execute"
                and result.data.get("detail") == "Runtime lifecycle event conflict"
            )
        ):
            save_result(dict(
                record, retry_after=time.time() + 5, last_status_code=result.status_code,
            ))
            return "pending"
        save_result(dict(
            record,
            status="needs_attention", reason="cleanup_event_rejected", retry_after=0,
            last_status_code=result.status_code,
        ))
        return "needs_attention"
    finally:
        capability.release_send_boundary()
