from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from typing import TYPE_CHECKING, Literal
import stat
import sys
import tempfile
import uuid

from cairn.server.commands import (
    IdempotencyConflict, ReceiptJsonCodec, StoredReceipt, load_receipt, record_receipt, strict_json_loads,
)
from cairn.server import db as server_db
from cairn.server.db import get_conn
from cairn.server.services import utcnow

if TYPE_CHECKING:
    from cairn.dispatcher.config import DispatchConfig

CleanupAttestation = Literal["host_reboot_attestation", "process_absence_attestation"]
_PROCESS_ABSENCE_EVENT = "cleanup.process_absence_attested"
_PROCESS_ABSENCE_BASIS = "local_process_absence"
_PROCESS_ABSENCE_NOTE = (
    "The operator observed no matching live same-user process in the selected local runtime. "
    "This was a process-table observation, not a host reboot or separate verification of descendants."
)

_TERMINAL = {"succeeded", "failed", "rejected", "cancelled", "expired"}
_ATTESTATION = (
    "all local execution effects for this execution were confined to this host "
    "and predate this boot"
)


class CleanupRecoveryError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class HostBoot:
    boot_id: str
    booted_at: datetime


def current_linux_boot() -> HostBoot:
    if not sys.platform.startswith("linux"):
        raise CleanupRecoveryError("Linux host reboot evidence is unavailable on this platform")
    try:
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
        btime_line = next(
            line for line in Path("/proc/stat").read_text(encoding="ascii").splitlines()
            if line.startswith("btime ")
        )
        booted_at = datetime.fromtimestamp(int(btime_line.split()[1]), tz=timezone.utc)
    except (OSError, StopIteration, ValueError) as exc:
        raise CleanupRecoveryError("Linux boot boundary could not be verified") from exc
    try:
        valid_boot_id = str(uuid.UUID(boot_id)) == boot_id
    except (ValueError, AttributeError):
        valid_boot_id = False
    if not valid_boot_id:
        raise CleanupRecoveryError("Linux boot ID is invalid")
    return HostBoot(boot_id, booted_at)


_ATTESTATION_RECEIPT_CODEC = ReceiptJsonCodec(4096)
_MAX_ATTESTATION_EVENT_BYTES = 32 * 1024


def _attestation_request_hash(execution_id: str, project_id: str, boot_id: str, actor: str, note: str) -> str:
    request = {
        "version": 1,
        "execution_id": execution_id,
        "expected_project_id": project_id,
        "expected_boot_id": boot_id,
        "operator_id": actor,
        "note": note,
        "confirm_host_boundary": True,
    }
    return hashlib.sha256(
        json.dumps(request, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _attestation_text_column(name: str, maximum_bytes: int) -> str:
    # Empty bytes cannot be a valid identity, timestamp, key or JSON envelope.
    return (
        f"CASE WHEN typeof({name}) = 'text' AND length(CAST({name} AS BLOB)) <= {maximum_bytes} "
        f"THEN CAST({name} AS BLOB) ELSE x'' END AS {name}"
    )


# Historical timestamps may include fractional seconds or an offset. Any timestamp
# too large for the attestation event itself cannot belong to a verified receipt.
_FINISHED_AT_COLUMN = _attestation_text_column("finished_at", _MAX_ATTESTATION_EVENT_BYTES)


def _decode_attestation_text(raw: bytes) -> str | None:
    try:
        return raw.decode("utf-8") or None
    except UnicodeDecodeError:
        return None


def exact_cleanup_attestation(
    conn, project_id: str, execution_id: str, *, replay_receipt: StoredReceipt | None = None,
) -> bool:
    return cleanup_attestation_resolution(
        conn, project_id, execution_id, replay_receipt=replay_receipt,
    ) is not None


def cleanup_attestation_resolution(
    conn, project_id: str, execution_id: str, *, replay_receipt: StoredReceipt | None = None,
) -> CleanupAttestation | None:
    """Validate the historical execution and event against an exact committed receipt."""
    if not _canonical_uuid(execution_id):
        return None
    execution = conn.execute(
        f"SELECT {_attestation_text_column('status', 16)}, {_FINISHED_AT_COLUMN} "
        "FROM executions WHERE project_id = ? AND execution_id = ?",
        (project_id, execution_id),
    ).fetchone()
    if execution is None or _decode_attestation_text(execution["status"]) not in _TERMINAL:
        return None
    finished_at = _decode_attestation_text(execution["finished_at"])
    finished = _parse_utc(finished_at)
    if finished is None:
        return None
    scope = f"cleanup-recovery:{execution_id}"
    events = conn.execute(
        f"SELECT event_seq, type, {_attestation_text_column('actor_id', 4 * 256)}, "
        f"{_attestation_text_column('created_at', 20)}, {_attestation_text_column('payload_json', _MAX_ATTESTATION_EVENT_BYTES)} "
        "FROM events WHERE project_id = ? AND execution_id = ? AND typeof(event_seq) = 'integer' "
        "AND type IN ('cleanup.recovery_attested', ?) ORDER BY event_seq",
        (project_id, execution_id, _PROCESS_ABSENCE_EVENT),
    )
    common_fields = {
        "version", "basis", "execution_id", "execution_finished_at", "observed_at", "attestation", "note",
    }
    for event in events:
        try:
            actor = event["actor_id"].decode("utf-8")
            created_at = event["created_at"].decode("utf-8")
            payload = strict_json_loads(event["payload_json"].decode("utf-8"))
        except (TypeError, ValueError, RecursionError):
            continue
        if (
            type(payload) is not dict or not common_fields <= payload.keys()
            or type(payload["version"]) is not int or payload["version"] != 1
            or payload["execution_id"] != execution_id
            or payload["execution_finished_at"] != finished_at
            or not actor.strip() or len(actor) > 256
            or type(payload["note"]) is not str or not payload["note"].strip() or len(payload["note"]) > 4096
            or payload["observed_at"] != created_at
        ):
            continue
        observed = _parse_utc(created_at)
        if observed is None or observed.strftime("%Y-%m-%dT%H:%M:%SZ") != created_at:
            continue
        try:
            if event["type"] == _PROCESS_ABSENCE_EVENT:
                if (
                    set(payload) != common_fields | {"scan"}
                    or payload["basis"] != _PROCESS_ABSENCE_BASIS
                    or payload["attestation"] != _PROCESS_ABSENCE_NOTE
                    or finished > observed
                    or not _valid_process_absence_scan(payload["scan"])
                ):
                    continue
                scan = payload["scan"]
                request_hash = _process_absence_request_hash(
                    execution_id, project_id, scan["scope_sha256"], actor, payload["note"],
                )
                response_meta = _process_absence_receipt_meta(scan)
                resolution = "process_absence_attestation"
                path = _process_absence_path(execution_id)
            else:
                if (
                    set(payload) != common_fields | {"observed_boot_id", "booted_at"}
                    or payload["basis"] != "linux_host_reboot"
                    or payload["attestation"] != _ATTESTATION
                    or not _canonical_uuid(payload["observed_boot_id"])
                ):
                    continue
                booted = _parse_utc(payload["booted_at"])
                if (booted is None or not finished < booted <= observed
                        or booted.isoformat().replace("+00:00", "Z") != payload["booted_at"]):
                    continue
                request_hash = _attestation_request_hash(
                    execution_id, project_id, payload["observed_boot_id"], actor, payload["note"],
                )
                response_meta = {"basis": "linux_host_reboot", "booted_at": payload["booted_at"]}
                resolution = "host_reboot_attestation"
                path = f"offline://cleanup-recovery/{execution_id}"
        except UnicodeError:
            continue
        if replay_receipt is not None:
            receipts = [replay_receipt]
        else:
            receipts = []
            keys = conn.execute(
                f"SELECT {_attestation_text_column('submission_key', 4 * 128)} "
                "FROM receipts WHERE scope_key = ? AND project_id = ? "
                "AND actor_id = ? AND execution_id = ? AND request_hash = ?",
                (scope, project_id, actor, execution_id, request_hash),
            )
            for row in keys:
                try:
                    key = row["submission_key"].decode("utf-8")
                    if not key.strip() or len(key) > 128:
                        continue
                    receipt = load_receipt(
                        conn, scope_key=scope, actor_id=actor, submission_key=key,
                        request_hash=request_hash, strict_stored_json=True,
                        json_codec=_ATTESTATION_RECEIPT_CODEC,
                    )
                except (TypeError, ValueError, RecursionError):
                    continue
                if receipt is not None:
                    receipts.append(receipt)
        for receipt in receipts:
            body = receipt.response_body
            if (
                receipt.scope_key == scope and receipt.project_id == project_id
                and receipt.actor_id == actor and receipt.execution_id == execution_id
                and receipt.request_hash == request_hash and receipt.method == "POST"
                and receipt.path == path and receipt.created_at == payload["observed_at"]
                and receipt.status_code == 200
                and receipt.response_meta == response_meta
                and type(body) is dict and type(body.get("event_seq")) is int
                and body.get("cleanup_confirmed") is False
                and body == {
                    "execution_id": execution_id,
                    "project_id": project_id,
                    "event_seq": event["event_seq"],
                    "event_type": event["type"],
                    "cleanup_confirmed": False,
                    "cleanup_resolution": resolution,
                }
            ):
                return resolution
    return None


_MAX_SNAPSHOT_FILE_BYTES = 1024 * 1024 * 1024


def _bounded_file_digest(path: Path) -> tuple[int, int, int, str]:
    metadata = path.lstat()
    if not path.is_file() or path.is_symlink() or metadata.st_size > _MAX_SNAPSHOT_FILE_BYTES:
        raise CleanupRecoveryError(f"unsupported cleanup database file: {path.name}")
    digest = hashlib.sha256()
    total = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            total += len(chunk)
            if total > _MAX_SNAPSHOT_FILE_BYTES:
                raise CleanupRecoveryError(f"cleanup database file is too large: {path.name}")
            digest.update(chunk)
    if total != metadata.st_size:
        raise CleanupRecoveryError("cleanup database changed during capture")
    return metadata.st_size, metadata.st_mtime_ns, metadata.st_ino, digest.hexdigest()


def _source_image_state(path: Path) -> tuple[tuple[str, ...], dict[str, tuple[int, int, int, str]]]:
    try:
        names = tuple(sorted(entry.name for entry in os.scandir(path.parent)))
    except OSError as exc:
        raise CleanupRecoveryError(f"cannot inspect cleanup database directory: {exc}") from exc
    relevant = (path, Path(str(path) + "-wal"), Path(str(path) + "-shm"))
    unsupported = [
        name for name in names
        if name.startswith(path.name + "-")
        and name not in {path.name + "-wal", path.name + "-shm"}
    ]
    if unsupported:
        raise CleanupRecoveryError("unsupported SQLite recovery sidecar is present")
    state: dict[str, tuple[int, int, int, str]] = {}
    for candidate in relevant:
        if candidate.exists() or candidate.is_symlink():
            state[candidate.name] = _bounded_file_digest(candidate)
    if path.name not in state:
        raise CleanupRecoveryError("cleanup database does not exist")
    return names, state


def _copy_stable_source_image(source: Path, destination: Path) -> tuple[tuple[str, ...], dict[str, tuple[int, int, int, str]]]:
    before = _source_image_state(source)
    for suffix in ("", "-wal"):
        source_file = Path(str(source) + suffix)
        captured_state = before[1].get(source_file.name)
        if captured_state is None:
            continue
        target = Path(str(destination) + suffix)
        copied_digest = hashlib.sha256()
        with source_file.open("rb") as reader, target.open("xb") as writer:
            copied = 0
            while chunk := reader.read(1024 * 1024):
                copied += len(chunk)
                if copied > _MAX_SNAPSHOT_FILE_BYTES:
                    raise CleanupRecoveryError("cleanup database image exceeds its bound")
                copied_digest.update(chunk)
                writer.write(chunk)
            writer.flush()
            os.fsync(writer.fileno())
        if (copied, copied_digest.hexdigest()) != (captured_state[0], captured_state[3]):
            raise CleanupRecoveryError("cleanup database changed during private copy")
    after = _source_image_state(source)
    if before != after:
        raise CleanupRecoveryError("cleanup database changed during capture")
    return before


@dataclass(frozen=True, slots=True)
class _LinuxMount:
    mount_id: int
    device: tuple[int, int]
    root: Path
    mountpoint: Path


_MAX_MOUNTINFO_BYTES = 4 * 1024 * 1024
_MAX_FDINFO_BYTES = 64 * 1024
_MAX_PROC_DECIMAL_DIGITS = 20


def _read_bounded_bytes(path: Path, limit: int) -> bytes:
    with path.open("rb") as handle:
        value = handle.read(limit + 1)
    if len(value) > limit:
        raise ValueError("proc evidence exceeds its bound")
    return value


def _bounded_ascii_decimal(value: bytes, *, positive: bool) -> int:
    if (
        not value
        or len(value) > _MAX_PROC_DECIMAL_DIGITS
        or any(character < ord("0") or character > ord("9") for character in value)
    ):
        raise ValueError("invalid decimal field")
    number = 0
    for character in value:
        number = number * 10 + character - ord("0")
    if positive and number == 0:
        raise ValueError("decimal field must be positive")
    return number


def _unescape_mountinfo_path(value: bytes) -> Path:
    result = bytearray()
    index = 0
    escapes = {b"040": b" ", b"011": b"\t", b"012": b"\n", b"134": b"\\"}
    while index < len(value):
        if value[index] != ord("\\"):
            result.append(value[index])
            index += 1
            continue
        escaped = value[index + 1:index + 4]
        plain = escapes.get(escaped)
        if plain is None:
            raise ValueError("invalid mount path escape")
        result.extend(plain)
        index += 4
    if b"\0" in result:
        # procfs cannot name a Linux mount with the pathname terminator byte.
        raise ValueError("impossible mount path byte")
    return Path(os.fsdecode(bytes(result)))


def _option_prefix_is_access_mode(value: bytes) -> bool:
    return value.split(b",", 1)[0] in {b"ro", b"rw"}


def _linux_mounts() -> tuple[_LinuxMount, ...] | None:
    if not sys.platform.startswith("linux"):
        return None
    try:
        records = _read_bounded_bytes(
            Path("/proc/self/mountinfo"), _MAX_MOUNTINFO_BYTES,
        ).split(b"\n")
        if records and records[-1] == b"":
            records.pop()
        mounts: list[_LinuxMount] = []
        mount_ids: set[int] = set()
        for record in records:
            if not record:
                raise ValueError("empty mount entry")
            fields = record.split(b" ")
            if b"" in fields:
                raise ValueError("invalid mount entry fields")
            try:
                separator = fields.index(b"-", 6)
            except ValueError as exc:
                raise ValueError("mount separator is missing") from exc
            if len(fields) != separator + 4:
                raise ValueError("incomplete mount entry")
            mount_id = _bounded_ascii_decimal(fields[0], positive=True)
            _bounded_ascii_decimal(fields[1], positive=True)
            device_fields = fields[2].split(b":")
            if len(device_fields) != 2:
                raise ValueError("invalid mount device")
            major = _bounded_ascii_decimal(device_fields[0], positive=False)
            minor = _bounded_ascii_decimal(device_fields[1], positive=False)
            root = _unescape_mountinfo_path(fields[3])
            mountpoint = _unescape_mountinfo_path(fields[4])
            if (
                mount_id in mount_ids
                or not root.is_absolute()
                or not mountpoint.is_absolute()
                or not _option_prefix_is_access_mode(fields[5])
                or not _option_prefix_is_access_mode(fields[separator + 3])
            ):
                raise ValueError("invalid or duplicate mount entry")
            mount_ids.add(mount_id)
            mounts.append(_LinuxMount(mount_id, (major, minor), root, mountpoint))
    except (OSError, UnicodeError, ValueError):
        return None
    return tuple(mounts)


def _linux_descriptor_mount_id(descriptor: int, identity: tuple[int, int]) -> int | None:
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISDIR(before.st_mode) or (before.st_dev, before.st_ino) != identity:
            return None
        fdinfo = _read_bounded_bytes(
            Path(f"/proc/self/fdinfo/{descriptor}"), _MAX_FDINFO_BYTES,
        )
        after = os.fstat(descriptor)
        if not stat.S_ISDIR(after.st_mode) or (after.st_dev, after.st_ino) != identity:
            return None
        values: list[int] = []
        for line in fdinfo.split(b"\n"):
            if not line.startswith(b"mnt_id:"):
                continue
            match = re.fullmatch(rb"mnt_id:[ \t]+([0-9]{1,20})[ \t]*", line)
            if match is None:
                return None
            values.append(_bounded_ascii_decimal(match.group(1), positive=True))
    except (OSError, UnicodeError, ValueError):
        return None
    return values[0] if len(values) == 1 else None


def _linux_directory_mount_id(path: Path, identity: tuple[int, int]) -> int | None:
    """Return the mount ID for the directory actually opened at ``path``."""
    if not sys.platform.startswith("linux"):
        return None
    required_flags = ("O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    if not all(hasattr(os, name) for name in required_flags):
        return None
    flags = os.O_RDONLY
    for name in required_flags:
        flags |= getattr(os, name)
    try:
        descriptor = os.open(path, flags)
    except (OSError, TypeError, ValueError):
        return None
    try:
        return _linux_descriptor_mount_id(descriptor, identity)
    finally:
        try:
            os.close(descriptor)
        except OSError:
            pass


def _linux_descriptor_path(descriptor: int) -> Path:
    value = os.readlink(f"/proc/self/fd/{descriptor}")
    if value.endswith(" (deleted)"):
        raise OSError("descriptor path is no longer linked")
    path = Path(value)
    if not path.is_absolute():
        raise OSError("descriptor path is not absolute")
    return path


def _linux_backing_location(
    path: Path,
    identity: tuple[int, int],
    mounts: tuple[_LinuxMount, ...] | None,
    *,
    descriptor: int | None = None,
) -> tuple[tuple[int, int], Path] | None:
    if mounts is None:
        return None
    mount_id_reader = (
        (lambda: _linux_descriptor_mount_id(descriptor, identity))
        if descriptor is not None else
        (lambda: _linux_directory_mount_id(path, identity))
    )
    mount_id = mount_id_reader()
    current_mounts = _linux_mounts()
    if current_mounts is None or current_mounts != mounts:
        return None
    if mount_id_reader() != mount_id:
        return None
    matching = [mount for mount in current_mounts if mount.mount_id == mount_id]
    if len(matching) != 1:
        return None
    mount = matching[0]
    try:
        evidence_path = _linux_descriptor_path(descriptor) if descriptor is not None else path
    except (OSError, RuntimeError, TypeError, ValueError):
        return None
    if (
        not mount.root.is_absolute()
        or not mount.mountpoint.is_absolute()
        or not (
            evidence_path == mount.mountpoint
            or mount.mountpoint in evidence_path.parents
        )
    ):
        return None
    device = (os.major(identity[0]), os.minor(identity[0]))
    if mount.device != device:
        return None
    relative = evidence_path.relative_to(mount.mountpoint)
    return device, mount.root.joinpath(relative)


def _directory_identity(path: Path) -> tuple[int, int]:
    metadata = path.stat()
    if not stat.S_ISDIR(metadata.st_mode):
        raise OSError(f"scratch parent is not a directory: {path}")
    return metadata.st_dev, metadata.st_ino


def _ancestor_identities(path: Path) -> tuple[tuple[int, int], ...]:
    return tuple(_directory_identity(ancestor) for ancestor in (path, *path.parents))


def _linux_source_locations(
    source_parent: Path,
    source_identity: tuple[int, int],
    mounts: tuple[_LinuxMount, ...] | None,
) -> tuple[tuple[tuple[int, int], Path], ...] | None:
    source_location = _linux_backing_location(source_parent, source_identity, mounts)
    if source_location is None or mounts is None:
        return None
    locations = [source_location]
    for mount in mounts:
        if source_parent not in mount.mountpoint.parents:
            continue
        if not mount.root.is_absolute():
            return None
        location = (mount.device, mount.root)
        if location not in locations:
            locations.append(location)
    return tuple(locations)


def _scratch_parent_candidates(source: Path) -> tuple[Path, ...]:
    # Do not call tempfile.gettempdir() here: its first lookup probes candidates
    # by creating a file, which could itself change the source parent.
    raw_candidates: list[Path | str | bytes] = []
    if tempfile.tempdir is not None:
        raw_candidates.append(tempfile.tempdir)
    raw_candidates.extend(
        value for name in ("TMPDIR", "TEMP", "TMP")
        if (value := os.environ.get(name))
    )
    if os.name == "posix":
        raw_candidates.extend(("/tmp", "/var/tmp", "/usr/tmp"))
    raw_candidates.append(Path.cwd())
    raw_candidates.extend(source.parent.parents)

    candidates: list[Path] = []
    for raw_candidate in raw_candidates:
        try:
            candidate = Path(os.path.abspath(Path(raw_candidate).expanduser()))
            if not sys.platform.startswith("linux"):
                candidate = candidate.resolve(strict=True)
        except (OSError, RuntimeError, TypeError, ValueError):
            continue
        if candidate not in candidates:
            candidates.append(candidate)
    return tuple(candidates)


@dataclass(frozen=True, slots=True)
class _OpenedLinuxDirectory:
    path: Path
    descriptor: int
    identity: tuple[int, int]
    mount_id: int
    ancestor_identities: tuple[tuple[int, int], ...]
    ancestry_protected: bool = False
    backing_location: tuple[tuple[int, int], Path] | None = None


def _linux_entry_boundary_is_protected(
    parent_mode: int,
    parent_owner: int,
    entry_owner: int,
    *,
    effective_uid: int,
) -> bool:
    """Apply the Linux same-UID trust policy to one rename boundary.

    Root and this process's effective UID are trusted. Other owners are not:
    an owner-writable directory would let such an owner replace an entry even
    when group/other write bits are clear. Sticky shared directories are safe
    only for entries owned by a trusted UID.
    """
    trusted_owners = {0, effective_uid}
    if parent_owner not in trusted_owners:
        return False
    shared_writable = parent_mode & (stat.S_IWGRP | stat.S_IWOTH)
    if not shared_writable:
        return True
    return bool(parent_mode & stat.S_ISVTX) and entry_owner in trusted_owners


def _linux_parent_protects_new_scratch(metadata: os.stat_result) -> bool:
    effective_uid = os.geteuid()
    return _linux_entry_boundary_is_protected(
        metadata.st_mode,
        metadata.st_uid,
        effective_uid,
        effective_uid=effective_uid,
    )


def _open_linux_directory_components(path: Path) -> _OpenedLinuxDirectory:
    """Open and classify every component without following symlinks."""
    if not path.is_absolute():
        raise OSError("Linux scratch candidate must be absolute")
    flags = os.O_RDONLY | os.O_CLOEXEC | os.O_DIRECTORY | os.O_NOFOLLOW
    descriptor = os.open(os.sep, flags)
    identities: list[tuple[int, int]] = []
    ancestry_protected = True
    effective_uid = os.geteuid()
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISDIR(metadata.st_mode):
            raise OSError("Linux root descriptor is not a directory")
        identities.append((metadata.st_dev, metadata.st_ino))
        for component in path.parts[1:]:
            if component in {"", ".", ".."}:
                raise OSError("invalid Linux scratch path component")
            child = os.open(component, flags, dir_fd=descriptor)
            try:
                child_metadata = os.fstat(child)
                if not stat.S_ISDIR(child_metadata.st_mode):
                    raise OSError("Linux scratch component is not a directory")
                ancestry_protected = ancestry_protected and _linux_entry_boundary_is_protected(
                    metadata.st_mode,
                    metadata.st_uid,
                    child_metadata.st_uid,
                    effective_uid=effective_uid,
                )
                identities.append((child_metadata.st_dev, child_metadata.st_ino))
            except BaseException:
                os.close(child)
                raise
            os.close(descriptor)
            descriptor = child
            metadata = child_metadata
        final_metadata = os.fstat(descriptor)
        identity = (final_metadata.st_dev, final_metadata.st_ino)
        mount_id = _linux_descriptor_mount_id(descriptor, identity)
        mounts = _linux_mounts()
        backing_location = _linux_backing_location(
            path, identity, mounts, descriptor=descriptor,
        )
        if (
            not stat.S_ISDIR(final_metadata.st_mode)
            or identity != identities[-1]
            or mount_id is None
            or backing_location is None
            or not ancestry_protected
            or not _linux_parent_protects_new_scratch(final_metadata)
        ):
            raise OSError("Linux scratch ancestry is not protected")
        return _OpenedLinuxDirectory(
            path, descriptor, identity, mount_id, tuple(identities),
            ancestry_protected, backing_location,
        )
    except BaseException:
        os.close(descriptor)
        raise


def _linux_revalidate_scratch_parent(
    source: Path, opened: _OpenedLinuxDirectory,
) -> bool:
    try:
        source_parent = source.parent
        source_identity = _directory_identity(source_parent)
        mounts = _linux_mounts()
        source_locations = _linux_source_locations(source_parent, source_identity, mounts)
        if (
            not opened.ancestry_protected
            or opened.backing_location is None
            or _linux_descriptor_mount_id(opened.descriptor, opened.identity) != opened.mount_id
            or source_identity in opened.ancestor_identities
            or opened.path == source_parent
            or source_parent in opened.path.parents
        ):
            return False
        parent_location = _linux_backing_location(
            opened.path, opened.identity, mounts, descriptor=opened.descriptor,
        )
        if (
            source_locations is None
            or parent_location is None
            or parent_location != opened.backing_location
        ):
            return False
        parent_device, parent_backing = parent_location
        if any(
            parent_device == source_device
            and (parent_backing == source_backing or source_backing in parent_backing.parents)
            for source_device, source_backing in source_locations
        ):
            return False
        after = os.fstat(opened.descriptor)
        return (
            stat.S_ISDIR(after.st_mode)
            and (after.st_dev, after.st_ino) == opened.identity
            and _linux_descriptor_mount_id(
                opened.descriptor, opened.identity,
            ) == opened.mount_id
        )
    except (OSError, RuntimeError, TypeError, ValueError):
        return False


def _entry_identity(
    name: str, directory_descriptor: int,
) -> tuple[int, int, int, int] | None:
    try:
        metadata = os.stat(name, dir_fd=directory_descriptor, follow_symlinks=False)
    except OSError:
        return None
    return metadata.st_dev, metadata.st_ino, metadata.st_mode, metadata.st_nlink


def _remove_empty_original_directory(
    parent_descriptor: int,
    name: str,
    identity: tuple[int, int],
    mount_id: int,
    *,
    parent_entries_protected: bool,
) -> None:
    """Remove only an empty name behind an accepted rename boundary.

    Linux provides no descriptor-conditional ``rmdir``. This therefore relies
    on the same-UID trust policy used during ancestry classification; if that
    policy cannot be re-established, the empty directory is deliberately left.
    """
    if not parent_entries_protected:
        return
    flags = os.O_RDONLY | os.O_CLOEXEC | os.O_DIRECTORY | os.O_NOFOLLOW
    verification_descriptor: int | None = None
    try:
        parent_metadata = os.fstat(parent_descriptor)
        if not _linux_parent_protects_new_scratch(parent_metadata):
            return
        entry = _entry_identity(name, parent_descriptor)
        if entry is None or entry[:2] != identity or not stat.S_ISDIR(entry[2]):
            return
        verification_descriptor = os.open(name, flags, dir_fd=parent_descriptor)
        metadata = os.fstat(verification_descriptor)
        if (
            (metadata.st_dev, metadata.st_ino) != identity
            or not _linux_entry_boundary_is_protected(
                parent_metadata.st_mode,
                parent_metadata.st_uid,
                metadata.st_uid,
                effective_uid=os.geteuid(),
            )
            or _linux_descriptor_mount_id(verification_descriptor, identity) != mount_id
            or os.listdir(verification_descriptor)
            or _entry_identity(name, parent_descriptor) != entry
        ):
            return
        os.rmdir(name, dir_fd=parent_descriptor)
    except OSError:
        return
    finally:
        if verification_descriptor is not None:
            os.close(verification_descriptor)


def _cleanup_descriptor_snapshot_directory(
    parent_descriptor: int,
    name: str,
    descriptor: int,
    identity: tuple[int, int],
    mount_id: int,
    source_name: str,
    *,
    parent_entries_protected: bool,
) -> None:
    """Unlink only verified scanner file names through the retained directory FD."""
    allowed = {
        source_name,
        source_name + "-wal",
        source_name + "-shm",
        source_name + "-journal",
    }
    try:
        metadata = os.fstat(descriptor)
        if (
            not stat.S_ISDIR(metadata.st_mode)
            or (metadata.st_dev, metadata.st_ino) != identity
            or _linux_descriptor_mount_id(descriptor, identity) != mount_id
        ):
            return
        names = os.listdir(descriptor)
        if len(names) != len(set(names)) or any(item not in allowed for item in names):
            return
        entries: dict[str, tuple[int, int, int, int]] = {}
        for item in names:
            entry = _entry_identity(item, descriptor)
            if entry is None or not stat.S_ISREG(entry[2]) or entry[3] != 1:
                return
            entries[item] = entry
        if set(os.listdir(descriptor)) != set(entries):
            return
        for item, entry in entries.items():
            if _entry_identity(item, descriptor) != entry:
                return
            os.unlink(item, dir_fd=descriptor)
        if os.listdir(descriptor):
            return
        _remove_empty_original_directory(
            parent_descriptor,
            name,
            identity,
            mount_id,
            parent_entries_protected=parent_entries_protected,
        )
    except OSError:
        # Cleanup uncertainty must leak the private entry, never redirect deletion.
        return


def _descriptor_directory_path(
    descriptor: int, identity: tuple[int, int],
) -> Path:
    for candidate in (Path(f"/proc/self/fd/{descriptor}"), Path(f"/dev/fd/{descriptor}")):
        try:
            metadata = candidate.stat()
        except OSError:
            continue
        if stat.S_ISDIR(metadata.st_mode) and (metadata.st_dev, metadata.st_ino) == identity:
            return candidate
    raise OSError("descriptor path is unavailable")


def _create_descriptor_snapshot_directory(
    parent_descriptor: int,
    *,
    expected_parent_identity: tuple[int, int] | None = None,
    expected_parent_mount_id: int | None = None,
    parent_entries_protected: bool = False,
    parent_location_validator=None,
) -> tuple[str, int, Path, tuple[int, int], int]:
    flags = os.O_RDONLY | os.O_CLOEXEC | os.O_DIRECTORY | os.O_NOFOLLOW
    parent_metadata = os.fstat(parent_descriptor)
    parent_identity = (parent_metadata.st_dev, parent_metadata.st_ino)
    parent_mount_id = _linux_descriptor_mount_id(parent_descriptor, parent_identity)
    if (
        parent_mount_id is None
        or not parent_entries_protected
        or not _linux_parent_protects_new_scratch(parent_metadata)
        or expected_parent_identity not in {None, parent_identity}
        or expected_parent_mount_id not in {None, parent_mount_id}
    ):
        raise OSError("scratch parent identity or protection changed before allocation")
    for _attempt in range(100):
        name = f"rabbit-cleanup-snapshot-{secrets.token_hex(16)}"
        try:
            if parent_location_validator is not None and not parent_location_validator():
                raise OSError("scratch parent moved before allocation")
            os.mkdir(name, mode=0o700, dir_fd=parent_descriptor)
            if parent_location_validator is not None and not parent_location_validator():
                # Do not inspect or remove an entry whose parent location was rejected.
                raise OSError("scratch parent moved during allocation")
        except FileExistsError:
            continue
        created_entry = _entry_identity(name, parent_descriptor)
        if created_entry is None or not stat.S_ISDIR(created_entry[2]):
            raise OSError("created scratch entry could not be identified")
        identity = created_entry[:2]
        descriptor: int | None = None
        mount_id: int | None = None
        try:
            descriptor = os.open(name, flags, dir_fd=parent_descriptor)
            metadata = os.fstat(descriptor)
            mount_id = _linux_descriptor_mount_id(descriptor, identity)
            parent_after = os.fstat(parent_descriptor)
            if (
                not stat.S_ISDIR(metadata.st_mode)
                or (metadata.st_dev, metadata.st_ino) != identity
                or _entry_identity(name, parent_descriptor) != created_entry
                or mount_id != parent_mount_id
                or _linux_descriptor_mount_id(
                    parent_descriptor, parent_identity,
                ) != parent_mount_id
                or (parent_after.st_dev, parent_after.st_ino) != parent_identity
                or os.listdir(descriptor)
            ):
                raise OSError("scratch entry changed before use")
            descriptor_root = _descriptor_directory_path(descriptor, identity)
        except BaseException:
            if descriptor is not None:
                os.close(descriptor)
            # An identity from a failed validation never authorizes name-based
            # cleanup. Uncertainty leaks the private entry rather than deleting
            # a replacement.
            raise
        return name, descriptor, descriptor_root, identity, mount_id
    raise FileExistsError("could not allocate a unique scratch directory")


def _linux_revalidate_snapshot_directory(
    source: Path,
    opened: _OpenedLinuxDirectory,
    name: str,
    descriptor: int,
    identity: tuple[int, int],
    mount_id: int,
) -> bool:
    if not _linux_revalidate_scratch_parent(source, opened):
        return False
    try:
        entry = _entry_identity(name, opened.descriptor)
        metadata = os.fstat(descriptor)
        mounts = _linux_mounts()
        location = _linux_backing_location(
            Path(name), identity, mounts, descriptor=descriptor,
        )
        expected_location = (
            opened.backing_location[0], opened.backing_location[1] / name,
        ) if opened.backing_location is not None else None
        return (
            entry is not None
            and entry[:2] == identity
            and stat.S_ISDIR(entry[2])
            and stat.S_ISDIR(metadata.st_mode)
            and (metadata.st_dev, metadata.st_ino) == identity
            and metadata.st_uid == os.geteuid()
            and stat.S_IMODE(metadata.st_mode) == 0o700
            and _linux_descriptor_mount_id(descriptor, identity) == mount_id
            and mount_id == opened.mount_id
            and location is not None
            and location == expected_location
        )
    except (OSError, RuntimeError, TypeError, ValueError):
        return False


@dataclass(slots=True)
class _PrivateSnapshotDirectory:
    path: Path
    location_validator: Callable[[], bool] | None = None
    location_rejected: bool = False

    def require_safe_location(self) -> None:
        if self.location_validator is not None and not self.location_validator():
            self.location_rejected = True
            raise CleanupRecoveryError("scratch directory moved from its protected location")

    def safe_for_cleanup(self) -> bool:
        return (
            not self.location_rejected
            and (self.location_validator is None or self.location_validator())
        )


@contextmanager
def _private_snapshot_directory(source: Path):
    for parent in _scratch_parent_candidates(source):
        if sys.platform.startswith("linux"):
            required = ("O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
            if not all(hasattr(os, name) for name in required):
                continue
            try:
                opened = _open_linux_directory_components(parent)
            except (OSError, TypeError, ValueError):
                continue
            try:
                if not _linux_revalidate_scratch_parent(source, opened):
                    continue
                parent_validator = lambda: _linux_revalidate_scratch_parent(source, opened)
                try:
                    name, descriptor, directory, identity, mount_id = (
                        _create_descriptor_snapshot_directory(
                            opened.descriptor,
                            expected_parent_identity=opened.identity,
                            expected_parent_mount_id=opened.mount_id,
                            parent_entries_protected=opened.ancestry_protected,
                            parent_location_validator=parent_validator,
                        )
                    )
                except OSError as exc:
                    if not parent_validator():
                        raise CleanupRecoveryError(
                            "scratch parent moved from its protected location"
                        ) from exc
                    continue
                snapshot_validator = lambda: _linux_revalidate_snapshot_directory(
                    source, opened, name, descriptor, identity, mount_id,
                )
                snapshot = _PrivateSnapshotDirectory(directory, snapshot_validator)
                try:
                    snapshot.require_safe_location()
                    yield snapshot
                finally:
                    if snapshot.safe_for_cleanup():
                        _cleanup_descriptor_snapshot_directory(
                            opened.descriptor,
                            name,
                            descriptor,
                            identity,
                            mount_id,
                            source.name,
                            parent_entries_protected=opened.ancestry_protected,
                        )
                    os.close(descriptor)
                return
            finally:
                os.close(opened.descriptor)
        else:
            source_parent = source.parent
            try:
                candidate = parent.resolve(strict=True)
                candidate_identity = _directory_identity(candidate)
                source_identity = _directory_identity(source_parent)
                if (
                    os.path.samefile(candidate, source_parent)
                    or source_identity in _ancestor_identities(candidate)
                    or candidate == source_parent
                    or source_parent in candidate.parents
                ):
                    continue
            except (OSError, RuntimeError, TypeError, ValueError):
                continue
            try:
                temporary = tempfile.TemporaryDirectory(
                    prefix="rabbit-cleanup-snapshot-", dir=str(candidate),
                )
            except OSError:
                continue
            with temporary as directory:
                yield _PrivateSnapshotDirectory(Path(directory))
            return
    raise CleanupRecoveryError("no safe writable scratch directory is available")


def scan_cleanup_candidates(db_path: Path | None = None) -> list[dict[str, object]]:
    """Inventory a stopped deployment through a stable private SQLite image."""
    selected = db_path if db_path is not None else server_db._db_path
    if selected is None:
        raise CleanupRecoveryError("database is not configured")
    source = Path(selected).expanduser().resolve()
    try:
        source_before_scratch = _source_image_state(source)
        with _private_snapshot_directory(source) as snapshot:
            snapshot.require_safe_location()
            if _source_image_state(source) != source_before_scratch:
                raise CleanupRecoveryError("cleanup database changed during capture")
            snapshot.require_safe_location()
            private = snapshot.path / source.name
            captured = _copy_stable_source_image(source, private)
            if captured != source_before_scratch:
                raise CleanupRecoveryError("cleanup database changed during capture")
            snapshot.require_safe_location()
            conn = sqlite3.connect(str(private))
            try:
                conn.row_factory = sqlite3.Row
                server_db._verify_migration_prefix(
                    server_db._migration_rows(conn), require_latest=True,
                )
                rows = conn.execute(
                    "SELECT e.execution_id, e.project_id, e.kind, e.step_id, e.status, "
                    f"{_FINISHED_AT_COLUMN}, e.project_epoch, e.generation, p.status AS project_status "
                    "FROM executions e JOIN projects p ON p.id = e.project_id "
                    "WHERE e.status NOT IN ('claimed','running') AND e.cleanup_confirmed = 0 "
                    "ORDER BY e.project_id, e.finished_at, e.execution_id"
                ).fetchall()
                result = [
                    dict(row) | {"finished_at": _decode_attestation_text(row["finished_at"])}
                    for row in rows if not exact_cleanup_attestation(conn, row["project_id"], row["execution_id"])
                ]
            finally:
                conn.close()
            if _source_image_state(source) != captured:
                raise CleanupRecoveryError("cleanup database changed during scan")
            return result
    except sqlite3.Error as exc:
        raise CleanupRecoveryError(f"cannot scan cleanup database snapshot: {exc}") from exc


@contextmanager
def _attestation_connection(db_path: Path | None):
    if db_path is None:
        with get_conn() as conn:
            yield conn
        return
    selected = Path(db_path).expanduser().resolve()
    if not selected.is_file():
        raise CleanupRecoveryError("attestation database does not exist")
    try:
        conn = sqlite3.connect(str(selected))
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        server_db._verify_migration_prefix(
            server_db._migration_rows(conn), require_latest=True,
        )
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    except sqlite3.Error as exc:
        raise CleanupRecoveryError(f"cannot open attestation database: {exc}") from exc


def attest_host_reboot(
    *,
    db_path: Path | None = None,
    execution_id: str,
    expected_project_id: str,
    expected_boot_id: str,
    operator_id: str,
    idempotency_key: str,
    note: str,
    confirm_host_boundary: bool,
) -> dict[str, object]:
    if not all(isinstance(value, str) and value.strip() for value in (
        execution_id, expected_project_id, expected_boot_id, operator_id,
        idempotency_key, note,
    )):
        raise CleanupRecoveryError("all attestation identity fields and note are required")
    if not _canonical_uuid(execution_id) or not _canonical_uuid(expected_boot_id):
        raise CleanupRecoveryError("execution ID and boot ID must be canonical UUIDs")
    if confirm_host_boundary is not True:
        raise CleanupRecoveryError("explicit host-boundary acknowledgement is required")
    if len(note) > 4096 or len(operator_id) > 256 or len(idempotency_key) > 128:
        raise CleanupRecoveryError("attestation input exceeds its bounded size")
    observed_at = utcnow()
    request_hash = _attestation_request_hash(
        execution_id, expected_project_id, expected_boot_id, operator_id, note,
    )
    scope = f"cleanup-recovery:{execution_id}"
    path = f"offline://cleanup-recovery/{execution_id}"
    with _attestation_connection(db_path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            receipt = load_receipt(
                conn,
                scope_key=scope,
                actor_id=operator_id,
                submission_key=idempotency_key,
                request_hash=request_hash,
                strict_stored_json=True,
                json_codec=_ATTESTATION_RECEIPT_CODEC,
            )
        except IdempotencyConflict as exc:
            raise CleanupRecoveryError(str(exc)) from exc
        except (TypeError, ValueError, RecursionError) as exc:
            raise CleanupRecoveryError("stored cleanup recovery receipt is invalid") from exc
        if receipt is not None:
            if not exact_cleanup_attestation(
                conn, expected_project_id, execution_id, replay_receipt=receipt,
            ):
                raise CleanupRecoveryError("stored cleanup recovery receipt is invalid")
            return receipt.response_body
        boot = current_linux_boot()
        if boot.boot_id != expected_boot_id:
            raise CleanupRecoveryError("observed boot ID does not match --expected-boot-id")
        execution = conn.execute(
            "SELECT e.*, p.status AS project_status FROM executions e "
            "JOIN projects p ON p.id = e.project_id WHERE e.execution_id = ?",
            (execution_id,),
        ).fetchone()
        if execution is None or execution["project_id"] != expected_project_id:
            raise CleanupRecoveryError("selected execution does not match the expected project")
        if execution["project_status"] not in {"stopped", "completed"}:
            raise CleanupRecoveryError("project must be stopped or completed")
        if execution["status"] not in _TERMINAL or execution["status"] == "uncertain":
            raise CleanupRecoveryError("execution must be terminal and non-uncertain")
        if execution["cleanup_confirmed"] != 0:
            raise CleanupRecoveryError("execution cleanup is already supervisor-confirmed")
        if exact_cleanup_attestation(conn, expected_project_id, execution_id):
            raise CleanupRecoveryError("execution already has a host-reboot attestation")
        active = conn.execute(
            "SELECT 1 FROM executions WHERE project_id = ? "
            "AND status IN ('claimed','running') LIMIT 1",
            (expected_project_id,),
        ).fetchone()
        if active is not None:
            raise CleanupRecoveryError("project has an active execution")
        finished_at = _parse_utc(execution["finished_at"])
        observed_time = _parse_utc(observed_at)
        if finished_at is None or observed_time is None or not finished_at < boot.booted_at <= observed_time:
            raise CleanupRecoveryError("execution does not strictly predate the current boot")
        # Host-reboot attestation is a distinct lifecycle resolution basis. It must
        # never impersonate supervisor proof by mutating executions.cleanup_confirmed.
        conn.execute(
            "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ? AND status = ?",
            (expected_project_id, execution["project_status"]),
        )
        project = conn.execute(
            "SELECT event_seq FROM projects WHERE id = ?", (expected_project_id,),
        ).fetchone()
        if project is None:
            raise CleanupRecoveryError("project disappeared during attestation")
        payload = {
            "version": 1,
            "basis": "linux_host_reboot",
            "execution_id": execution_id,
            "execution_finished_at": execution["finished_at"],
            "observed_boot_id": boot.boot_id,
            "booted_at": boot.booted_at.isoformat().replace("+00:00", "Z"),
            "observed_at": observed_at,
            "attestation": _ATTESTATION,
            "note": note,
        }
        conn.execute(
            "INSERT INTO events "
            "(project_id,event_seq,type,execution_id,actor_id,created_at,payload_json) "
            "VALUES (?,?,?,?,?,?,?)",
            (
                expected_project_id, project["event_seq"], "cleanup.recovery_attested",
                execution_id, operator_id, observed_at,
                json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            ),
        )
        response: dict[str, object] = {
            "execution_id": execution_id,
            "project_id": expected_project_id,
            "event_seq": project["event_seq"],
            "event_type": "cleanup.recovery_attested",
            "cleanup_confirmed": False,
            "cleanup_resolution": "host_reboot_attestation",
        }
        record_receipt(
            conn,
            scope_key=scope,
            project_id=expected_project_id,
            actor_id=operator_id,
            submission_key=idempotency_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=execution_id,
            status_code=200,
            response_body=response,
            response_meta={"basis": "linux_host_reboot", "booted_at": payload["booted_at"]},
            created_at=observed_at,
        )
        return response


def _process_absence_path(execution_id: str) -> str:
    return f"offline://cleanup-recovery/process-absence/{execution_id}"


def _process_absence_request_hash(
    execution_id: str, project_id: str, scope: str, actor: str, note: str,
) -> str:
    request = {
        "version": 1, "basis": _PROCESS_ABSENCE_BASIS, "execution_id": execution_id,
        "expected_project_id": project_id, "scope_sha256": scope, "operator_id": actor,
        "note": note, "confirm_process_absence": True,
    }
    return hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _valid_process_absence_scan(scan: object) -> bool:
    from cairn.dispatcher.runtime.local_process_absence import PROCESS_ABSENCE_SCAN_METHOD

    return (
        type(scan) is dict and set(scan) == {
            "method", "scope_sha256", "process_table_sha256", "uid", "inspected_count", "matching_pids",
        }
        and scan["method"] == PROCESS_ABSENCE_SCAN_METHOD
        and all(type(scan[field]) is str and re.fullmatch(r"[0-9a-f]{64}", scan[field])
                for field in ("scope_sha256", "process_table_sha256"))
        and type(scan["uid"]) is int and scan["uid"] >= 0
        and type(scan["inspected_count"]) is int and scan["inspected_count"] >= 0
        and scan["matching_pids"] == []
    )


def _process_absence_receipt_meta(scan: dict) -> dict[str, str]:
    encoded = json.dumps(scan, sort_keys=True, separators=(",", ":")).encode()
    return {"basis": _PROCESS_ABSENCE_BASIS, "scan_sha256": hashlib.sha256(encoded).hexdigest()}


def _process_absence_execution(conn: sqlite3.Connection, project_id: str, execution_id: str) -> sqlite3.Row:
    execution = conn.execute(
        "SELECT e.execution_id, e.project_id, e.kind, e.step_id, e.worker, e.owner_actor, "
        "e.project_epoch, e.generation, e.status, e.finished_at, e.cleanup_confirmed, "
        "p.status AS project_status, p.project_epoch AS current_project_epoch "
        "FROM executions e JOIN projects p ON p.id = e.project_id "
        "WHERE e.execution_id = ? AND e.project_id = ?", (execution_id, project_id),
    ).fetchone()
    if execution is None:
        raise CleanupRecoveryError("selected execution does not match the expected project")
    if execution["project_status"] not in {"stopped", "completed"}:
        raise CleanupRecoveryError("project must be stopped or completed")
    if execution["status"] not in _TERMINAL or execution["cleanup_confirmed"] != 0:
        raise CleanupRecoveryError("execution must be terminal, non-uncertain and unconfirmed")
    if exact_cleanup_attestation(conn, project_id, execution_id):
        raise CleanupRecoveryError("execution already has a cleanup attestation")
    if conn.execute(
        "SELECT 1 FROM executions WHERE project_id = ? AND status IN ('claimed','running') LIMIT 1",
        (project_id,),
    ).fetchone():
        raise CleanupRecoveryError("project has an active execution")
    return execution


def attest_process_absence(
    *, db_path: Path, config: DispatchConfig, runtime_root: Path, execution_id: str,
    expected_project_id: str, operator_id: str, idempotency_key: str, note: str,
    confirm_process_absence: bool,
) -> dict[str, object]:
    from cairn.dispatcher.runtime.fs import local_dispatcher_lock
    from cairn.dispatcher.runtime.local_process_absence import (
        local_process_absence_scope,
        observe_local_process_absence,
    )

    if not _canonical_uuid(execution_id) or not all(
        isinstance(value, str) and value.strip() and len(value) <= limit
        for value, limit in ((expected_project_id, 256), (operator_id, 256),
                             (idempotency_key, 128), (note, 4096))
    ):
        raise CleanupRecoveryError("valid execution, project, operator, idempotency key and note are required")
    if confirm_process_absence is not True:
        raise CleanupRecoveryError("explicit local process-absence acknowledgement is required")
    try:
        scan_scope = local_process_absence_scope(config, runtime_root, expected_project_id)
        scope = f"cleanup-recovery:{execution_id}"
        path = _process_absence_path(execution_id)
        request_hash = _process_absence_request_hash(
            execution_id, expected_project_id, scan_scope.signature, operator_id, note,
        )
        with local_dispatcher_lock(scan_scope.runtime_root), _attestation_connection(db_path) as conn:
            def replay_receipt() -> StoredReceipt | None:
                receipt = load_receipt(
                    conn, scope_key=scope, actor_id=operator_id, submission_key=idempotency_key,
                    request_hash=request_hash, strict_stored_json=True, json_codec=_ATTESTATION_RECEIPT_CODEC,
                )
                if receipt is not None and cleanup_attestation_resolution(
                    conn, expected_project_id, execution_id, replay_receipt=receipt,
                ) != "process_absence_attestation":
                    raise CleanupRecoveryError("stored process-absence receipt is invalid")
                return receipt

            conn.execute("BEGIN")
            if (receipt := replay_receipt()) is not None:
                return receipt.response_body
            execution = _process_absence_execution(conn, expected_project_id, execution_id)
            conn.commit()  # Keep the dispatcher lock, not a database transaction, during host inspection.
            scan = observe_local_process_absence(scan_scope)
            observed_at = utcnow()
            finished, observed = _parse_utc(execution["finished_at"]), _parse_utc(observed_at)
            if (not _valid_process_absence_scan(scan) or scan["scope_sha256"] != scan_scope.signature
                    or scan["uid"] != scan_scope.uid or finished is None or observed is None or finished > observed):
                raise CleanupRecoveryError("process-absence evidence could not be verified")
            payload = {
                "version": 1, "basis": _PROCESS_ABSENCE_BASIS, "execution_id": execution_id,
                "execution_finished_at": execution["finished_at"], "observed_at": observed_at,
                "attestation": _PROCESS_ABSENCE_NOTE, "note": note, "scan": scan,
            }
            conn.execute("BEGIN IMMEDIATE")
            if (receipt := replay_receipt()) is not None:
                return receipt.response_body
            if _process_absence_execution(conn, expected_project_id, execution_id) != execution:
                raise CleanupRecoveryError("execution or project changed during process inspection")
            project_event_seq = conn.execute(
                "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ? RETURNING event_seq",
                (expected_project_id,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO events "
                "(project_id,event_seq,type,execution_id,actor_id,created_at,payload_json) "
                "VALUES (?,?,?,?,?,?,?)",
                (expected_project_id, project_event_seq, _PROCESS_ABSENCE_EVENT, execution_id, operator_id,
                 observed_at, json.dumps(payload, ensure_ascii=False, separators=(",", ":"))),
            )
            response = {
                "execution_id": execution_id, "project_id": expected_project_id, "event_seq": project_event_seq,
                "event_type": _PROCESS_ABSENCE_EVENT, "cleanup_confirmed": False,
                "cleanup_resolution": "process_absence_attestation",
            }
            metadata = _process_absence_receipt_meta(scan)
            stored = record_receipt(
                conn, scope_key=scope, project_id=expected_project_id, actor_id=operator_id,
                submission_key=idempotency_key, request_hash=request_hash, method="POST", path=path,
                execution_id=execution_id, status_code=200, response_body=response,
                response_meta=metadata, created_at=observed_at, json_codec=_ATTESTATION_RECEIPT_CODEC,
            )
            if (
                stored.response_body != response or stored.response_meta != metadata or stored.created_at != observed_at
                or cleanup_attestation_resolution(
                    conn, expected_project_id, execution_id, replay_receipt=stored,
                ) != "process_absence_attestation"
                or conn.execute(
                    "SELECT 1 FROM executions e JOIN projects p ON p.id=e.project_id "
                    "WHERE e.execution_id=? AND e.project_id=? AND e.cleanup_confirmed=0 AND p.event_seq=?",
                    (execution_id, expected_project_id, project_event_seq),
                ).fetchone() is None
            ):
                raise CleanupRecoveryError("process-absence attestation was not recorded exactly")
            return response
    except CleanupRecoveryError:
        raise
    except (IdempotencyConflict, OSError, RuntimeError, ValueError, TypeError) as exc:
        raise CleanupRecoveryError(str(exc)) from exc


def _canonical_uuid(value: object) -> bool:
    try:
        return type(value) is str and str(uuid.UUID(value)) == value
    except (ValueError, AttributeError):
        return False


def _parse_utc(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None
